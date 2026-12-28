//! Isolated handling for Go's `queue.KindCancel` timeout jobs.
//!
//! The caller owns queue acknowledgement/requeue and the live worker is not
//! wired to this module yet. A due timeout is recorded as the same durable
//! consumed cancel pause used by `cancelOn`; the existing cancellation owner
//! can then wake the run's native queue item and finalize it.

use native_step_state::{
    queue_consumer::RunInfo,
    queue_item::{Item, KIND_CANCEL},
    queue_store::QueueKeys,
    schedule::{PreparedScheduleV1, ScheduleSourceV1},
};
use redis::aio::ConnectionLike;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, SqlitePool};
use std::fmt;
use ulid::Ulid;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct CancellationPayload {
    pub id: String,
    pub account_id: String,
    #[serde(rename = "environment_id")]
    pub workspace_id: String,
    pub app_id: String,
    #[serde(rename = "function_internal_id")]
    pub function_id: String,
    #[serde(rename = "function_id")]
    pub function_slug: String,
    pub kind: String,
    pub cause: String,
    pub target_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DirectCancelOutcome {
    /// Go found that the run was already gone, started before its start
    /// deadline, or no longer had a matching timeout configuration.
    Ignored,
    /// Go requeues an early cancellation job when the deadline was extended.
    RequeueAt { at_ms: i64 },
    /// The matching timeout is due and its durable cancellation pause exists.
    Requested {
        inserted: bool,
        reason: &'static str,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectCancelError {
    Invalid(&'static str),
    Store(String),
}

/// Outcome of an authenticated direct GraphQL cancellation request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum GraphqlCancelOutcome {
    Requested {
        function_id: String,
        account_id: String,
    },
    AlreadyCancelled {
        function_id: String,
    },
    Ended {
        function_id: String,
    },
}

type TimeoutRow = (String, String, Option<i64>);

impl fmt::Display for DirectCancelError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
            Self::Store(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for DirectCancelError {}

/// Validates the retained direct schedule authority and records a durable
/// cancellation pause for GraphQL `cancelRun`. The caller wakes the native
/// queue only after this transaction commits.
pub(crate) async fn request_graphql_cancellation(
    pool: &SqlitePool,
    run_id: &str,
    expected_account_id: &str,
    expected_workspace_id: &str,
    now_ms: i64,
) -> Result<GraphqlCancelOutcome, DirectCancelError> {
    let run = Ulid::from_string(run_id)
        .map_err(|_| DirectCancelError::Invalid("cancel target run ID is invalid"))?;
    if run.to_string() != run_id {
        return Err(DirectCancelError::Invalid(
            "cancel target run ID is not canonical",
        ));
    }

    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| store_error("open GraphQL cancel transaction", error))?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| store_error("begin GraphQL cancel transaction", error))?;

    let source_rows = sqlx::query(
        "SELECT id, account_id, workspace_id, payload, prepared_payload, prepared_sha256
         FROM native_outbox
         WHERE kind = 'schedule_run' AND dedupe_key = ?
         ORDER BY id LIMIT 2",
    )
    .bind(format!("schedule:{run_id}"))
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| store_error("load GraphQL cancel source", error))?;
    if source_rows.len() != 1 {
        return Err(DirectCancelError::Invalid(
            "cancel target has no unique retained direct schedule source",
        ));
    }
    let row = &source_rows[0];
    let outbox_id: i64 = row
        .try_get("id")
        .map_err(|error| store_error("read GraphQL cancel source outbox ID", error))?;
    let owners: Vec<(String, String)> = sqlx::query_as(
        "SELECT run_id, owner FROM native_run_owners WHERE outbox_id = ? ORDER BY run_id LIMIT 2",
    )
    .bind(outbox_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| store_error("load GraphQL cancel owner", error))?;
    let [(owner_run_id, owner_kind)] = owners.as_slice() else {
        return Err(DirectCancelError::Invalid(
            "cancel target has no unique durable schedule owner",
        ));
    };
    if owner_run_id != run_id || owner_kind != "direct" {
        return Err(DirectCancelError::Invalid(
            "cancel target is not owned by the direct worker",
        ));
    }

    let payload: String = row
        .try_get("payload")
        .map_err(|error| store_error("read GraphQL cancel source", error))?;
    let source = ScheduleSourceV1::from_bytes(payload.as_bytes())
        .map_err(|_| DirectCancelError::Invalid("retained cancel source is invalid"))?;
    let canonical = source
        .to_bytes()
        .map_err(|_| DirectCancelError::Invalid("retained cancel source is invalid"))?;
    let prepared_payload: Option<String> = row
        .try_get("prepared_payload")
        .map_err(|error| store_error("read GraphQL cancel witness", error))?;
    let prepared_sha256: Option<String> = row
        .try_get("prepared_sha256")
        .map_err(|error| store_error("read GraphQL cancel witness hash", error))?;
    let witness_source_digest = match (prepared_payload, prepared_sha256) {
        (Some(payload), Some(digest)) => {
            let prepared =
                PreparedScheduleV1::from_bytes(payload.as_bytes(), &digest).map_err(|_| {
                    DirectCancelError::Invalid("retained cancel source witness is invalid")
                })?;
            Some(prepared.source_digest().to_owned())
        }
        (None, None) => None,
        _ => {
            return Err(DirectCancelError::Invalid(
                "retained cancel source witness is incomplete",
            ));
        }
    };
    let account_id: String = row
        .try_get("account_id")
        .map_err(|error| store_error("read GraphQL cancel account", error))?;
    let workspace_id: String = row
        .try_get("workspace_id")
        .map_err(|error| store_error("read GraphQL cancel workspace", error))?;
    let source_digest = format!("{:x}", Sha256::digest(&canonical));
    if canonical.as_slice() != payload.as_bytes()
        || witness_source_digest
            .as_deref()
            .is_some_and(|witness_digest| witness_digest != source_digest)
        || source.identity.run_id != run_id
        || source.identity.account_id != account_id
        || source.identity.env_id != workspace_id
        || source.identity.account_id != expected_account_id
        || source.identity.env_id != expected_workspace_id
        || source.identity.function_id.is_empty()
    {
        return Err(DirectCancelError::Invalid(
            "cancel target does not match retained direct schedule identity",
        ));
    }

    let run_row = sqlx::query(
        "SELECT n.status, f.workspace_id,
                EXISTS(SELECT 1 FROM function_finishes z WHERE z.run_id = n.run_id) AS finished
         FROM native_run_status n
         JOIN function_runs f ON f.run_id = n.run_id AND f.function_id = n.function_id
         WHERE n.run_id = ? AND n.function_id = ?",
    )
    .bind(run.to_bytes().as_slice())
    .bind(&source.identity.function_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error("load GraphQL cancel run status", error))?;
    let Some(run_row) = run_row else {
        return Err(DirectCancelError::Invalid(
            "cancel target has no matching direct run status",
        ));
    };
    let status: String = run_row
        .try_get("status")
        .map_err(|error| store_error("read GraphQL cancel run status", error))?;
    let run_workspace: String = run_row
        .try_get("workspace_id")
        .map_err(|error| store_error("read GraphQL cancel run workspace", error))?;
    let finished: i64 = run_row
        .try_get("finished")
        .map_err(|error| store_error("read GraphQL cancel finished flag", error))?;
    if run_workspace != source.identity.env_id {
        return Err(DirectCancelError::Invalid(
            "cancel target workspace does not match retained source",
        ));
    }
    if status == "cancelled" {
        transaction
            .commit()
            .await
            .map_err(|error| store_error("commit already-cancelled GraphQL run", error))?;
        return Ok(GraphqlCancelOutcome::AlreadyCancelled {
            function_id: source.identity.function_id,
        });
    }
    if finished != 0 || !matches!(status.as_str(), "queued" | "running") {
        return Ok(GraphqlCancelOutcome::Ended {
            function_id: source.identity.function_id,
        });
    }

    const REASON: &str = "cancel:graphql";
    let existing: Option<(String, String, i64, String)> = sqlx::query_as(
        "SELECT function_id, account_id, cancel, state FROM native_pauses
         WHERE run_id = ? AND step_id = ?",
    )
    .bind(run_id)
    .bind(REASON)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error("check existing GraphQL cancel pause", error))?;
    if let Some((existing_function, existing_account, cancel, state)) = existing {
        if existing_function != source.identity.function_id
            || existing_account != source.identity.account_id
            || cancel != 1
            || state != "consumed"
        {
            return Err(DirectCancelError::Invalid(
                "existing GraphQL cancel pause does not match retained source",
            ));
        }
    } else {
        crate::timeouts::request_cancellation(
            &mut transaction,
            run_id,
            &source.identity.function_id,
            &source.identity.account_id,
            REASON,
            now_ms,
        )
        .await
        .map_err(|error| store_error("record GraphQL cancellation", error))?;
    }

    transaction
        .commit()
        .await
        .map_err(|error| store_error("commit GraphQL cancellation", error))?;
    Ok(GraphqlCancelOutcome::Requested {
        function_id: source.identity.function_id,
        account_id: source.identity.account_id,
    })
}

/// Decodes and validates the Go `cqrs.Cancellation` payload from one
/// `queue.KindCancel` item. Tenant and target authority are checked against
/// the retained, witnessed schedule source before any SQL mutation.
pub async fn handle(
    pool: &SqlitePool,
    item: &Item,
    now_ms: i64,
) -> Result<DirectCancelOutcome, DirectCancelError> {
    let cancellation = decode_item(item)?;
    let run = Ulid::from_string(&cancellation.target_id)
        .map_err(|_| DirectCancelError::Invalid("cancel target run ID is invalid"))?;

    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| store_error("open cancel transaction", error))?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| store_error("begin cancel transaction", error))?;

    let source_row = sqlx::query(
        "SELECT id, account_id, workspace_id, payload, prepared_payload, prepared_sha256
         FROM native_outbox
         WHERE kind = 'schedule_run' AND dedupe_key = ?
         ORDER BY id LIMIT 2",
    )
    .bind(format!("schedule:{}", cancellation.target_id))
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| store_error("load retained cancel source", error))?;
    if source_row.is_empty() {
        return Ok(DirectCancelOutcome::Ignored);
    }
    if source_row.len() != 1 {
        return Err(DirectCancelError::Invalid(
            "cancel target has no unique retained schedule source",
        ));
    }
    let row = &source_row[0];
    let outbox_id: i64 = row
        .try_get("id")
        .map_err(|error| store_error("read cancel source outbox ID", error))?;
    let owner: Option<(String, String)> =
        sqlx::query_as("SELECT run_id, owner FROM native_run_owners WHERE outbox_id = ?")
            .bind(outbox_id)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(|error| store_error("load cancel target owner", error))?;
    let Some((owner_run_id, owner_kind)) = owner else {
        return Err(DirectCancelError::Invalid(
            "cancel target has no durable schedule owner",
        ));
    };
    if owner_run_id != cancellation.target_id {
        return Err(DirectCancelError::Invalid(
            "cancel target does not match its durable schedule owner",
        ));
    }
    if owner_kind != "direct" {
        return Ok(DirectCancelOutcome::Ignored);
    }
    let payload: String = row
        .try_get("payload")
        .map_err(|error| store_error("read retained cancel source", error))?;
    let source = ScheduleSourceV1::from_bytes(payload.as_bytes())
        .map_err(|_| DirectCancelError::Invalid("retained cancel source is invalid"))?;
    let canonical = source
        .to_bytes()
        .map_err(|_| DirectCancelError::Invalid("retained cancel source is invalid"))?;
    let prepared_payload: Option<String> = row
        .try_get("prepared_payload")
        .map_err(|error| store_error("read cancel source witness", error))?;
    let prepared_sha256: Option<String> = row
        .try_get("prepared_sha256")
        .map_err(|error| store_error("read cancel source witness hash", error))?;
    let Some(prepared_payload) = prepared_payload else {
        return Err(DirectCancelError::Invalid(
            "retained cancel source witness is missing",
        ));
    };
    let Some(prepared_sha256) = prepared_sha256 else {
        return Err(DirectCancelError::Invalid(
            "retained cancel source witness hash is missing",
        ));
    };
    let witness = PreparedScheduleV1::from_bytes(prepared_payload.as_bytes(), &prepared_sha256)
        .map_err(|_| DirectCancelError::Invalid("retained cancel source witness is invalid"))?;
    let source_digest = format!("{:x}", Sha256::digest(&canonical));
    if canonical.as_slice() != payload.as_bytes()
        || witness.source_digest() != source_digest
        || source.identity.run_id != cancellation.target_id
        || source.identity.account_id != cancellation.account_id
        || source.identity.env_id != cancellation.workspace_id
        || source.identity.app_id != cancellation.app_id
        || source.identity.function_id != cancellation.function_id
        || row
            .try_get::<String, _>("account_id")
            .map_err(|error| store_error("read cancel source account", error))?
            != source.identity.account_id
        || row
            .try_get::<String, _>("workspace_id")
            .map_err(|error| store_error("read cancel source workspace", error))?
            != source.identity.env_id
    {
        return Err(DirectCancelError::Invalid(
            "cancel item does not match retained run source",
        ));
    }

    let run_bytes = run.to_bytes();
    let run_row = sqlx::query(
        "SELECT n.status, n.blocked_reason, f.workspace_id
         FROM native_run_status n
         JOIN function_runs f ON f.run_id = n.run_id AND f.function_id = n.function_id
         WHERE n.run_id = ? AND n.function_id = ?",
    )
    .bind(run_bytes.as_slice())
    .bind(&source.identity.function_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error("load cancel target status", error))?;
    let Some(run_row) = run_row else {
        return Ok(DirectCancelOutcome::Ignored);
    };
    let status: String = run_row
        .try_get("status")
        .map_err(|error| store_error("read cancel target status", error))?;
    let blocked_reason: Option<String> = run_row
        .try_get("blocked_reason")
        .map_err(|error| store_error("read cancel target block", error))?;
    let workspace_id: String = run_row
        .try_get("workspace_id")
        .map_err(|error| store_error("read cancel target workspace", error))?;
    if workspace_id != source.identity.env_id {
        return Err(DirectCancelError::Invalid(
            "cancel target workspace does not match retained source",
        ));
    }
    if blocked_reason.is_some() || !matches!(status.as_str(), "queued" | "running") {
        return Ok(DirectCancelOutcome::Ignored);
    }

    let timeout: Option<TimeoutRow> = sqlx::query_as(
        "SELECT function_id, account_id, started_at_ms
         FROM native_run_timeouts WHERE run_id = ?",
    )
    .bind(&cancellation.target_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error("load cancel timeout", error))?;
    let Some((function_id, account_id, started_at)) = timeout else {
        return Ok(DirectCancelOutcome::Ignored);
    };
    if function_id != source.identity.function_id || account_id != source.identity.account_id {
        return Err(DirectCancelError::Invalid(
            "cancel timeout does not match retained source",
        ));
    }

    let current_timeout = current_function_timeout_ms(
        &mut transaction,
        &source.identity.function_id,
        &cancellation.kind,
    )
    .await?;
    let Some(current_timeout) = current_timeout else {
        return Ok(DirectCancelOutcome::Ignored);
    };
    let (reason, deadline) = match cancellation.kind.as_str() {
        "start_timeout" => {
            if started_at.is_some() {
                return Ok(DirectCancelOutcome::Ignored);
            }
            let run_start_ms = i64::try_from(run.timestamp_ms())
                .map_err(|_| DirectCancelError::Invalid("cancel target run time is invalid"))?;
            let deadline = run_start_ms.saturating_add(current_timeout);
            ("timeout:start", deadline)
        }
        "finish_timeout" => {
            let Some(started_at) = started_at else {
                return Ok(DirectCancelOutcome::Ignored);
            };
            ("timeout:finish", started_at.saturating_add(current_timeout))
        }
        _ => {
            return Err(DirectCancelError::Invalid(
                "unsupported cancel timeout kind",
            ));
        }
    };
    if now_ms <= deadline {
        return Ok(DirectCancelOutcome::RequeueAt { at_ms: deadline });
    }

    let existing: Option<(String, String, i64, String)> = sqlx::query_as(
        "SELECT function_id, account_id, cancel, state FROM native_pauses
         WHERE run_id = ? AND step_id = ?",
    )
    .bind(&cancellation.target_id)
    .bind(reason)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error("check existing cancel pause", error))?;
    if let Some((existing_function, existing_account, cancel, state)) = existing {
        if existing_function != source.identity.function_id
            || existing_account != source.identity.account_id
            || cancel != 1
            || state != "consumed"
        {
            return Err(DirectCancelError::Invalid(
                "existing cancel pause does not match timeout authority",
            ));
        }
        transaction
            .commit()
            .await
            .map_err(|error| store_error("commit duplicate cancel", error))?;
        return Ok(DirectCancelOutcome::Requested {
            inserted: false,
            reason,
        });
    }

    let inserted = crate::timeouts::request_cancellation(
        &mut transaction,
        &cancellation.target_id,
        &source.identity.function_id,
        &source.identity.account_id,
        reason,
        now_ms,
    )
    .await
    .map_err(|error| store_error("record timeout cancellation", error))?;
    transaction
        .commit()
        .await
        .map_err(|error| store_error("commit timeout cancellation", error))?;
    Ok(DirectCancelOutcome::Requested { inserted, reason })
}

/// Writes the durable native cancel marker and makes unleased future queue
/// items due. The queue item bytes remain untouched so their owner witness is
/// still valid. Already leased future items observe this marker in the
/// consumer's bounded cancel-aware wait.
pub async fn wake_native_cancel<C: ConnectionLike>(
    connection: &mut C,
    keys: &QueueKeys,
    function_id: &str,
    account_id: &str,
    run_id: &str,
) -> Result<i64, DirectCancelError> {
    let result: i64 = redis::Script::new(include_str!("../native_cancel_wake.lua"))
        .key(keys.queue_item())
        .key(keys.ready_queue(function_id))
        .key(keys.run_index(run_id))
        .key(keys.status("in-progress", function_id))
        .key(keys.global_partition_index())
        .key(keys.account_partition_index(account_id))
        .key(keys.global_account_index())
        .key(keys.status("start", function_id))
        .key(keys.run_cancel_wake(run_id))
        .arg(function_id)
        .arg(account_id)
        .invoke_async(connection)
        .await
        .map_err(|error| store_error("wake native cancelled run", error))?;
    Ok(result)
}

/// Go handleEagerCancel* reloads the function's latest configuration before
/// checking a delayed cancellation. A removed timeout is a no-op; an extended
/// timeout moves the deadline even if the run's initial timeout snapshot is
/// older.
async fn current_function_timeout_ms(
    transaction: &mut sqlx::SqliteConnection,
    function_id: &str,
    kind: &str,
) -> Result<Option<i64>, DirectCancelError> {
    let config: Option<String> =
        sqlx::query_scalar("SELECT config FROM functions WHERE id = ? AND archived_at IS NULL")
            .bind(function_id)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(|error| store_error("load current cancel function config", error))?;
    let config = config.ok_or_else(|| {
        DirectCancelError::Store("current cancel function config is unavailable".into())
    })?;
    let config: Value = serde_json::from_str(&config)
        .map_err(|error| store_error("parse current cancel function config", error))?;
    let timeout_key = match kind {
        "start_timeout" => "start",
        "finish_timeout" => "finish",
        _ => {
            return Err(DirectCancelError::Invalid(
                "unsupported cancel timeout kind",
            ));
        }
    };
    let Some(timeout) = config
        .get("timeouts")
        .and_then(|timeouts| timeouts.get(timeout_key))
        .and_then(Value::as_str)
    else {
        return Ok(None);
    };
    let Some(nanos) = sdk_transport::sleep::parse_duration_ns(timeout) else {
        return Ok(None);
    };
    if nanos <= 0 {
        return Ok(None);
    }
    let millis = nanos / 1_000_000;
    if millis <= 0 {
        return Ok(None);
    }
    Ok(Some(i64::try_from(millis).unwrap_or(i64::MAX)))
}

/// Completes a native queue claim when its run has a durable timeout
/// cancellation pause. The consumed pause is the cancellation authority; the
/// terminal receipt then fences finalization against this item's live lease.
/// Returning `None` leaves an unrelated or not-yet-cancelled claim to its
/// ordinary handler.
pub async fn finalize_claimed<C>(
    pool: &SqlitePool,
    finalizer: &crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalFinalizer<
        C,
    >,
    info: &RunInfo,
    item: &Item,
) -> Result<
    Option<crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalResult>,
    DirectCancelError,
>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    if !matches!(
        item.kind.as_str(),
        "start" | "edge" | "edge-error" | "sleep" | "pause"
    ) {
        return Err(DirectCancelError::Invalid(
            "queue item kind cannot be finalized by the cancel owner",
        ));
    }
    let run_bytes = Ulid::from_string(&item.identifier.run_id)
        .map_err(|_| DirectCancelError::Invalid("claimed run ID is invalid"))?
        .to_bytes();
    let rows = sqlx::query(
        "SELECT p.step_id, p.function_id, p.account_id, p.cancel, p.state, f.workspace_id
         FROM native_pauses p
         LEFT JOIN function_runs f ON f.run_id = ? AND f.function_id = p.function_id
         WHERE p.run_id = ? AND p.cancel = 1 AND p.state = 'consumed'
           AND (p.step_id IN ('singleton', 'timeout:start', 'timeout:finish')
                OR p.step_id GLOB 'cancel:*')",
    )
    .bind(run_bytes.as_slice())
    .bind(&item.identifier.run_id)
    .fetch_all(pool)
    .await
    .map_err(|error| store_error("load claimed run cancellation", error))?;
    if rows.is_empty() {
        return Ok(None);
    }

    for row in &rows {
        let function_id: String = row
            .try_get("function_id")
            .map_err(|error| store_error("read cancellation function", error))?;
        let account_id: String = row
            .try_get("account_id")
            .map_err(|error| store_error("read cancellation account", error))?;
        let cancel: i64 = row
            .try_get("cancel")
            .map_err(|error| store_error("read cancellation marker", error))?;
        let state: String = row
            .try_get("state")
            .map_err(|error| store_error("read cancellation state", error))?;
        let workspace_id: Option<String> = row
            .try_get("workspace_id")
            .map_err(|error| store_error("read cancellation workspace", error))?;
        let step_id: String = row
            .try_get("step_id")
            .map_err(|error| store_error("read cancellation step", error))?;
        if !matches!(
            step_id.as_str(),
            "singleton" | "timeout:start" | "timeout:finish"
        ) && !valid_cancel_step(&step_id)
        {
            return Err(DirectCancelError::Invalid(
                "claimed run cancellation has an invalid source step ID",
            ));
        }
        if function_id != item.identifier.function_id
            || account_id != item.identifier.account_id
            || workspace_id.as_deref() != Some(item.env_id.as_str())
            || cancel != 1
            || state != "consumed"
        {
            return Err(DirectCancelError::Invalid(
                "claimed run cancellation does not match its consumed pause",
            ));
        }
    }

    finalizer
        .finish_claimed(
            info,
            item,
            crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalEnd::Cancelled,
        )
        .await
        .map(Some)
        .map_err(|error| store_error("finalize cancelled queue claim", error))
}

fn valid_cancel_step(step_id: &str) -> bool {
    step_id.strip_prefix("cancel:").is_some_and(|index| {
        index == "graphql" || (!index.is_empty() && index.bytes().all(|byte| byte.is_ascii_digit()))
    })
}

pub fn decode_item(item: &Item) -> Result<CancellationPayload, DirectCancelError> {
    if item.kind != KIND_CANCEL || item.queue_name.as_deref() != Some(KIND_CANCEL) {
        return Err(DirectCancelError::Invalid(
            "queue item is not a cancel system job",
        ));
    }
    let payload = item
        .payload
        .as_ref()
        .ok_or(DirectCancelError::Invalid("cancel item payload is missing"))?;
    let cancellation: CancellationPayload = serde_json::from_str(payload.get())
        .map_err(|_| DirectCancelError::Invalid("cancel item payload is invalid"))?;
    if cancellation.cause != "Event"
        || Ulid::from_string(&cancellation.id).is_err()
        || Ulid::from_string(&cancellation.target_id).is_err()
        || cancellation.account_id != item.identifier.account_id
        || cancellation.workspace_id != item.env_id
        || cancellation.workspace_id != item.identifier.env_id
        || cancellation.app_id != item.identifier.app_id
        || cancellation.function_id != item.identifier.function_id
    {
        return Err(DirectCancelError::Invalid(
            "cancel item identity does not match payload",
        ));
    }
    Ok(cancellation)
}

fn store_error(context: &str, error: impl fmt::Display) -> DirectCancelError {
    DirectCancelError::Store(format!("{context}: {error}"))
}
