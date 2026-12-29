//! Durable direct-owner delivery of accepted SQL event rows.
//!
//! Receipts refer to existing `events` rows and retain row identity, received
//! time, tenant, a digest, and the bounded `meta.sessions` field that the
//! shared Go events table does not store. The large event data/user payload
//! stays in `events`. A mutable row locator is repaired by matching the
//! immutable digest if VACUUM or row deletion/reuse changes `rowid`.

use crate::executor::Executor;
use native_step_state::pause_store::PauseStoreError;
use redis::aio::ConnectionLike;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{Connection, QueryBuilder, Row, Sqlite, SqliteConnection, SqlitePool};
use std::{collections::HashMap, time::Duration};
use ulid::Ulid;
use uuid::Uuid;

#[cfg(test)]
#[path = "direct_delivery_test_support.rs"]
pub(crate) mod test_support;

const CLAIM_WINDOW_MS: i64 = 30_000;
const SQL_DEADLINE: Duration = Duration::from_secs(2);
const RUN_QUERY_BATCH: usize = 400;

#[derive(Debug)]
pub(crate) enum DirectEventDeliveryError {
    Sql(sqlx::Error),
    Invalid(&'static str),
    EventMissing,
    EventChanged,
    LeaseLost,
    Pause(PauseStoreError),
    Resume(String),
    SqlDeadline,
}
impl std::fmt::Display for DirectEventDeliveryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sql(error) => write!(formatter, "direct event delivery SQL failed: {error}"),
            Self::Invalid(message) => formatter.write_str(message),
            Self::EventMissing => formatter.write_str("direct event row is missing"),
            Self::EventChanged => {
                formatter.write_str("direct event row no longer matches its receipt")
            }
            Self::LeaseLost => formatter.write_str("direct event delivery claim was lost"),
            Self::Pause(error) => write!(formatter, "direct event pause lookup failed: {error}"),
            Self::Resume(error) => write!(formatter, "direct event resume failed: {error}"),
            Self::SqlDeadline => formatter.write_str("direct event delivery SQL deadline exceeded"),
        }
    }
}
impl std::error::Error for DirectEventDeliveryError {}
impl From<sqlx::Error> for DirectEventDeliveryError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DirectEventDeliveryClaim {
    id: i64,
    event_rowid: i64,
    event_internal_id: Vec<u8>,
    account_id: String,
    workspace_id: String,
    received_at_ms: i64,
    event_meta: Option<String>,
    event_sha256: String,
    claim_token: String,
    claim_until_ms: i64,
}

#[derive(Debug)]
pub(crate) struct DirectEvent {
    pub event: Value,
    pub internal_id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub received_at_ms: i64,
}

#[derive(Clone)]
pub(crate) struct DirectEventDeliveryStore {
    pool: SqlitePool,
}

impl DirectEventDeliveryStore {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Claims one pending receipt under SQLite's writer lock. No Valkey call is
    /// made while this transaction is held.
    pub async fn claim_next(
        &self,
        now_ms: i64,
    ) -> Result<Option<DirectEventDeliveryClaim>, DirectEventDeliveryError> {
        validate_time(now_ms)?;
        let token = Uuid::new_v4().to_string();
        let until = now_ms.saturating_add(CLAIM_WINDOW_MS);
        let operation = async {
            let mut connection = self.pool.acquire().await?;
            let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
            let row = sqlx::query(
                "UPDATE native_direct_event_deliveries
                 SET claim_token = ?, claim_until_ms = ?, attempts = attempts + 1
                 WHERE id = (
                     SELECT id FROM native_direct_event_deliveries
                     WHERE claim_until_ms IS NULL OR claim_until_ms <= ?
                     ORDER BY id LIMIT 1
                 )
                   AND (claim_until_ms IS NULL OR claim_until_ms <= ?)
                 RETURNING id, event_rowid, event_internal_id, workspace_id,
                           account_id, received_at_ms, event_meta, event_sha256",
            )
            .bind(&token)
            .bind(until)
            .bind(now_ms)
            .bind(now_ms)
            .fetch_optional(&mut *transaction)
            .await?;
            transaction.commit().await?;
            row.map(|row| {
                Ok(DirectEventDeliveryClaim {
                    id: row.try_get("id")?,
                    event_rowid: row.try_get("event_rowid")?,
                    event_internal_id: row.try_get("event_internal_id")?,
                    account_id: row.try_get("account_id")?,
                    workspace_id: row.try_get("workspace_id")?,
                    received_at_ms: row.try_get("received_at_ms")?,
                    event_meta: row.try_get("event_meta")?,
                    event_sha256: row.try_get("event_sha256")?,
                    claim_token: token,
                    claim_until_ms: until,
                })
            })
            .transpose()
        };
        tokio::time::timeout(SQL_DEADLINE, operation)
            .await
            .map_err(|_| DirectEventDeliveryError::SqlDeadline)?
            .map_err(DirectEventDeliveryError::Sql)
    }

    /// Loads the exact event contents. If its rowid moved or was reused, the
    /// fallback uses the repeated internal ID plus immutable content digest;
    /// a merely reused rowid can never cause a different event to be delivered.
    pub async fn load_event(
        &self,
        claim: &DirectEventDeliveryClaim,
    ) -> Result<DirectEvent, DirectEventDeliveryError> {
        let located = load_row(&self.pool, claim.event_rowid).await?;
        let row = match located {
            Some(row)
                if row.internal_id.as_deref() == Some(claim.event_internal_id.as_slice())
                    && row_matches_tenant(&row, &claim.account_id, &claim.workspace_id)
                    && event_digest(&row, claim.event_meta.as_deref()) == claim.event_sha256 =>
            {
                row
            }
            Some(_) | None => {
                let mut candidates = sqlx::query(
                    "SELECT rowid, internal_id, received_at, event_id, event_name,
                            account_id, workspace_id, source, source_id,
                            event_data, event_user, event_v, event_ts
                     FROM events WHERE internal_id = ? ORDER BY rowid",
                )
                .bind(&claim.event_internal_id)
                .fetch_all(&self.pool)
                .await?;
                let mut matching = None;
                for candidate in candidates.drain(..) {
                    let candidate = EventRow::try_from(candidate)?;
                    if row_matches_tenant(&candidate, &claim.account_id, &claim.workspace_id)
                        && event_digest(&candidate, claim.event_meta.as_deref())
                            == claim.event_sha256
                    {
                        matching = Some(candidate);
                        break;
                    }
                }
                let row = matching.ok_or(DirectEventDeliveryError::EventChanged)?;
                let updated = sqlx::query(
                    "UPDATE native_direct_event_deliveries SET event_rowid = ?
                     WHERE id = ? AND claim_token = ? AND claim_until_ms = ?
                       AND event_sha256 = ?",
                )
                .bind(row.rowid)
                .bind(claim.id)
                .bind(&claim.claim_token)
                .bind(claim.claim_until_ms)
                .bind(&claim.event_sha256)
                .execute(&self.pool)
                .await?
                .rows_affected();
                if updated != 1 {
                    return Err(DirectEventDeliveryError::LeaseLost);
                }
                row
            }
        };
        Ok(DirectEvent {
            event: row.event_map(claim.event_meta.as_deref())?,
            internal_id: Ulid::from_bytes(
                claim
                    .event_internal_id
                    .as_slice()
                    .try_into()
                    .map_err(|_| DirectEventDeliveryError::Invalid("event ID is not 16 bytes"))?,
            )
            .to_string(),
            account_id: claim.account_id.clone(),
            workspace_id: claim.workspace_id.clone(),
            received_at_ms: claim.received_at_ms,
        })
    }

    /// Delete only under the exact unexpired SQL claim. SaveStep and queue
    /// keys are durable before acknowledgement; a lost reply leaves the row
    /// replayable and those effects dedupe.
    pub async fn complete(
        &self,
        claim: &DirectEventDeliveryClaim,
        now_ms: i64,
    ) -> Result<(), DirectEventDeliveryError> {
        let updated = sqlx::query(
            "DELETE FROM native_direct_event_deliveries
             WHERE id = ? AND claim_token = ? AND claim_until_ms = ? AND claim_until_ms > ?",
        )
        .bind(claim.id)
        .bind(&claim.claim_token)
        .bind(claim.claim_until_ms)
        .bind(now_ms)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if updated == 1 {
            Ok(())
        } else {
            Err(DirectEventDeliveryError::LeaseLost)
        }
    }

    /// Processes one receipt for direct-owned waits only. SQL-owned pauses stay
    /// on the legacy matcher; this consumer cannot resume them or query another
    /// tenant's wait.
    pub async fn deliver_next<C: ConnectionLike + Clone + Send + Sync>(
        &self,
        executor: &Executor<C>,
        now_ms: i64,
    ) -> Result<Option<usize>, DirectEventDeliveryError> {
        let Some(claim) = self.claim_next(now_ms).await? else {
            return Ok(None);
        };
        let resumed = self.deliver_claimed(executor, &claim, now_ms).await?;
        self.complete(&claim, now_ms).await?;
        Ok(Some(resumed))
    }

    /// Applies a claimed event receipt's native state and queue effects without
    /// acknowledging its SQL row. The supervisor uses this immediately before
    /// `complete`; keeping the boundary explicit lets replay tests model a
    /// lost reply after Valkey committed but before SQLite acknowledgement.
    pub(crate) async fn deliver_claimed<C: ConnectionLike + Clone + Send + Sync>(
        &self,
        executor: &Executor<C>,
        claim: &DirectEventDeliveryClaim,
        now_ms: i64,
    ) -> Result<usize, DirectEventDeliveryError> {
        let event = self.load_event(claim).await?;
        let event_name = event.event.get("name").and_then(Value::as_str).ok_or(
            DirectEventDeliveryError::Invalid("stored event has no name"),
        )?;
        let pauses = executor
            .pauses
            .by_event(&event.workspace_id, event_name)
            .await
            .map_err(DirectEventDeliveryError::Pause)?;
        let mut candidates = HashMap::new();
        let mut conflicting_bindings = std::collections::HashSet::new();
        for pause in pauses {
            if pause.workspace_id != event.workspace_id {
                continue;
            }
            let run_id = pause.identifier.run_id;
            let binding = (pause.identifier.account_id, pause.identifier.function_id);
            if let Some(existing) = candidates.get(&run_id) {
                if existing != &binding {
                    conflicting_bindings.insert(run_id);
                }
            } else {
                candidates.insert(run_id, binding);
            }
        }
        // Invoke pauses are indexed by correlation ID in PauseStore, not in
        // the event-name HVALS index. A function.finished receipt therefore
        // needs this exact lookup before the same owner fence below can admit
        // its parent run for completion handling.
        if event_name == crate::executor::invoke_direct::FUNCTION_FINISHED
            && let Some(correlation_id) = event
                .event
                .pointer("/data/correlation_id")
                .and_then(Value::as_str)
            && let Some(pause) = executor
                .pauses
                .by_invoke_correlation_id(&event.workspace_id, correlation_id)
                .await
                .map_err(DirectEventDeliveryError::Pause)?
            && pause.workspace_id == event.workspace_id
            && pause.event.as_deref() == Some(crate::executor::invoke_direct::FUNCTION_FINISHED)
            && pause.opcode.as_deref() == Some("InvokeFunction")
            && pause.invoke_correlation_id.as_deref() == Some(correlation_id)
            && !pause.cancel
            && !pause.on_timeout
            && pause.signal_id.is_none()
        {
            let run_id = pause.identifier.run_id;
            let binding = (pause.identifier.account_id, pause.identifier.function_id);
            if let Some(existing) = candidates.get(&run_id) {
                if existing != &binding {
                    conflicting_bindings.insert(run_id);
                }
            } else {
                candidates.insert(run_id, binding);
            }
        }
        for run_id in conflicting_bindings {
            candidates.remove(&run_id);
        }
        let direct_runs = self
            .direct_owned_runs(&event.account_id, &event.workspace_id, &candidates)
            .await?;

        // function.finished can resume an InvokeFunction pause as well as
        // ordinary event waits. Save/enqueue first, then commit the invoke
        // span before deleting the pause or acknowledging this receipt.
        let invoke_resume = if event_name == crate::executor::invoke_direct::FUNCTION_FINISHED {
            let correlation_id = event
                .event
                .pointer("/data/correlation_id")
                .and_then(Value::as_str);
            if let Some((run_id, _step_id)) = correlation_id.and_then(|id| id.split_once('.')) {
                if let Some((account_id, function_id)) = direct_runs.get(run_id) {
                    let completion = crate::executor::invoke_direct::InvokeCompletion {
                        event: event.event.clone(),
                        internal_id: event.internal_id.clone(),
                        received_at_ms: event.received_at_ms,
                    };
                    executor
                        .handle_direct_invoke_completion(
                            run_id,
                            function_id,
                            account_id,
                            &event.workspace_id,
                            &completion,
                            now_ms,
                        )
                        .await
                        .map_err(|error| DirectEventDeliveryError::Resume(format!("{error:?}")))?
                        .map(|(pause, output)| (pause, completion, output))
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        crate::pause::match_direct_cancellations(
            &self.pool,
            &event.account_id,
            &event.workspace_id,
            &event.event,
            &event.internal_id,
            event.received_at_ms,
            now_ms,
        )
        .await
        .map_err(DirectEventDeliveryError::Sql)?;
        let resumed = executor
            .handle_event_for_owned_runs(
                &event.workspace_id,
                &event.event,
                &event.internal_id,
                event.received_at_ms,
                now_ms,
                &direct_runs,
            )
            .await
            .map_err(|error| DirectEventDeliveryError::Resume(format!("{error:?}")))?;
        if !resumed.is_empty() || invoke_resume.is_some() {
            // Keep each matched pause until its Waiting span is projected.
            // If SQLite fails here, the event receipt and exact pause are both
            // still retryable, while SaveStep/enqueue are idempotent.
            let output = event.event.to_string();
            let mut connection = self.pool.acquire().await?;
            let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
            for pause in &resumed {
                crate::run_trace::finish_wait_for_pause_in(
                    &mut transaction,
                    &pause.identifier.run_id,
                    &pause.data_key,
                    now_ms,
                    &event.internal_id,
                    &output,
                )
                .await?;
            }
            if let Some((pause, completion, invoke_output)) = &invoke_resume {
                let returned_run_id = completion
                    .event
                    .pointer("/data/run_id")
                    .and_then(Value::as_str)
                    .and_then(|run_id| Ulid::from_string(run_id).ok().map(|id| id.to_string()));
                let failed = completion.event.pointer("/data/error").is_some();
                crate::run_trace::finish_invoke_step_in(
                    &mut transaction,
                    &pause.identifier.run_id,
                    &pause.data_key,
                    pause.invoke_correlation_id.as_deref().ok_or(
                        DirectEventDeliveryError::Invalid("invoke pause has no correlation ID"),
                    )?,
                    now_ms,
                    Some(&completion.internal_id),
                    returned_run_id.as_deref(),
                    false,
                    failed,
                    invoke_output,
                )
                .await?;
            }
            transaction.commit().await?;

            for pause in &resumed {
                match executor.pauses.delete(pause).await {
                    Ok(()) | Err(PauseStoreError::NotInBuffer) => {}
                    Err(error) => return Err(DirectEventDeliveryError::Pause(error)),
                }
            }
            if let Some((pause, _, _)) = &invoke_resume {
                match executor.pauses.delete(pause).await {
                    Ok(()) | Err(PauseStoreError::NotInBuffer) => {}
                    Err(error) => return Err(DirectEventDeliveryError::Pause(error)),
                }
            }
        }
        Ok(resumed.len() + if invoke_resume.is_some() { 1 } else { 0 })
    }

    async fn direct_owned_runs(
        &self,
        account_id: &str,
        workspace_id: &str,
        candidates: &HashMap<String, (String, String)>,
    ) -> Result<HashMap<String, (String, String)>, DirectEventDeliveryError> {
        let mut direct = HashMap::new();
        let ids: Vec<(String, Vec<u8>, String, String)> = candidates
            .iter()
            .filter(|(_, (pause_account_id, _))| pause_account_id == account_id)
            .filter_map(|(run_id, (pause_account_id, function_id))| {
                crate::run_status::ulid_bytes(run_id).map(|run_bytes| {
                    (
                        run_id.clone(),
                        run_bytes.to_vec(),
                        pause_account_id.clone(),
                        function_id.clone(),
                    )
                })
            })
            .collect();
        for batch in ids.chunks(RUN_QUERY_BATCH / 4) {
            let mut query = QueryBuilder::<Sqlite>::new(
                "WITH candidates(run_id, run_bytes, account_id, function_id) AS (",
            );
            query.push_values(batch, |mut row, candidate| {
                row.push_bind(&candidate.0)
                    .push_bind(&candidate.1)
                    .push_bind(&candidate.2)
                    .push_bind(&candidate.3);
            });
            query.push(
                ")
                 SELECT c.run_id, c.account_id, c.function_id
                 FROM candidates c
                 JOIN native_run_owners ro ON ro.run_id = c.run_id
                 JOIN native_outbox o ON o.id = ro.outbox_id
                 JOIN native_run_status n
                   ON n.run_id = c.run_bytes AND n.function_id = c.function_id
                 JOIN function_runs fr
                   ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                 JOIN functions f ON f.id = n.function_id
                 WHERE ro.owner = 'direct' AND o.kind = 'schedule_run'
                   AND o.dedupe_key = 'schedule:' || ro.run_id
                   AND o.account_id = c.account_id AND o.account_id = ",
            );
            query
                .push_bind(account_id)
                .push(" AND o.workspace_id = ")
                .push_bind(workspace_id)
                .push(" AND fr.workspace_id = ")
                .push_bind(workspace_id)
                .push(
                    " AND n.status IN ('queued', 'running') AND n.blocked_reason IS NULL
                      AND n.event_internal_id = fr.event_id
                      AND json_valid(o.payload)
                      AND CASE WHEN json_valid(o.payload)
                               THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.runId') WHEN 2 THEN json_extract(o.payload, '$.identity.runId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.runId') END END = ro.run_id
                      AND CASE WHEN json_valid(o.payload)
                               THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.functionId') WHEN 2 THEN json_extract(o.payload, '$.identity.functionId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.functionId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.functionId') END END = n.function_id
                      AND CASE WHEN json_valid(o.payload)
                               THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.accountId') WHEN 2 THEN json_extract(o.payload, '$.identity.accountId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.accountId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.accountId') END END = o.account_id
                      AND CASE WHEN json_valid(o.payload)
                               THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.envId') WHEN 2 THEN json_extract(o.payload, '$.identity.envId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.envId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.envId') END END = o.workspace_id
                      AND CASE WHEN json_valid(o.payload)
                               THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.appId') WHEN 2 THEN json_extract(o.payload, '$.identity.appId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.appId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.appId') END END = f.app_id
                      AND NOT EXISTS (
                          SELECT 1 FROM native_finalizations t WHERE t.run_id = n.run_id
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM function_finishes ff WHERE ff.run_id = n.run_id
                      )",
                );
            let rows: Vec<(String, String, String)> =
                query.build_query_as().fetch_all(&self.pool).await?;
            for (run_id, bound_account_id, function_id) in rows {
                direct.insert(run_id, (bound_account_id, function_id));
            }
        }
        Ok(direct)
    }
}

/// Adds a small receipt in the same SQLite transaction as an event insert,
/// but only after an explicitly direct-owned run exists in the same account
/// and workspace. Legacy events keep their current route and payload storage.
pub(crate) async fn enqueue_if_direct_owner_in(
    transaction: &mut SqliteConnection,
    event_rowid: i64,
    event_internal_id: &[u8],
    account_id: &str,
    workspace_id: &str,
    received_at_ms: i64,
    event_meta: Option<&str>,
) -> Result<(), DirectEventDeliveryError> {
    let direct: i64 = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM native_run_owners ro
             JOIN native_outbox o ON o.id = ro.outbox_id
             WHERE ro.owner = 'direct' AND o.kind = 'schedule_run'
               AND o.dedupe_key = 'schedule:' || ro.run_id
               AND o.account_id = ? AND o.workspace_id = ?
         )",
    )
    .bind(account_id)
    .bind(workspace_id)
    .fetch_one(&mut *transaction)
    .await?;
    if direct == 0 {
        return Ok(());
    }
    let row = load_row_in(transaction, event_rowid)
        .await?
        .ok_or(DirectEventDeliveryError::EventMissing)?;
    if row.internal_id.as_deref() != Some(event_internal_id)
        || !row_matches_tenant(&row, account_id, workspace_id)
    {
        return Err(DirectEventDeliveryError::EventChanged);
    }
    sqlx::query(
        "INSERT INTO native_direct_event_deliveries
         (event_rowid, event_internal_id, account_id, workspace_id, received_at_ms,
          event_meta, event_sha256)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(event_rowid)
    .bind(event_internal_id)
    .bind(account_id)
    .bind(workspace_id)
    .bind(received_at_ms)
    .bind(event_meta)
    .bind(event_digest(&row, event_meta))
    .execute(&mut *transaction)
    .await?;
    Ok(())
}

#[derive(Debug)]
struct EventRow {
    rowid: i64,
    internal_id: Option<Vec<u8>>,
    account_id: Option<String>,
    workspace_id: Option<String>,
    source: Option<String>,
    source_id: Option<String>,
    received_at: String,
    event_id: String,
    event_name: String,
    event_data: String,
    event_user: String,
    event_v: Option<String>,
    event_ts: String,
}
impl TryFrom<sqlx::sqlite::SqliteRow> for EventRow {
    type Error = DirectEventDeliveryError;
    fn try_from(row: sqlx::sqlite::SqliteRow) -> Result<Self, Self::Error> {
        Ok(Self {
            rowid: row.try_get("rowid")?,
            internal_id: row.try_get("internal_id")?,
            account_id: row.try_get("account_id")?,
            workspace_id: row.try_get("workspace_id")?,
            source: row.try_get("source")?,
            source_id: row.try_get("source_id")?,
            received_at: row.try_get("received_at")?,
            event_id: row.try_get("event_id")?,
            event_name: row.try_get("event_name")?,
            event_data: row.try_get("event_data")?,
            event_user: row.try_get("event_user")?,
            event_v: row.try_get("event_v")?,
            event_ts: row.try_get("event_ts")?,
        })
    }
}
impl EventRow {
    fn event_map(&self, event_meta: Option<&str>) -> Result<Value, DirectEventDeliveryError> {
        let timestamp =
            chrono::NaiveDateTime::parse_from_str(&self.event_ts, "%Y-%m-%d %H:%M:%S%.f")
                .map_err(|_| {
                    DirectEventDeliveryError::Invalid("stored event timestamp is invalid")
                })?
                .and_utc()
                .timestamp_millis();
        let data = serde_json::from_str(&self.event_data)
            .map_err(|_| DirectEventDeliveryError::Invalid("stored event data is invalid"))?;
        let user = serde_json::from_str(&self.event_user)
            .map_err(|_| DirectEventDeliveryError::Invalid("stored event user is invalid"))?;
        let mut event = Map::new();
        event.insert("name".into(), Value::String(self.event_name.clone()));
        event.insert("data".into(), data);
        event.insert("user".into(), user);
        event.insert("id".into(), Value::String(self.event_id.clone()));
        event.insert("ts".into(), Value::Number(timestamp.into()));
        if let Some(version) = &self.event_v {
            event.insert("v".into(), Value::String(version.clone()));
        }
        if let Some(meta) = event_meta {
            event.insert(
                "meta".into(),
                serde_json::from_str(meta).map_err(|_| {
                    DirectEventDeliveryError::Invalid("stored event metadata is invalid")
                })?,
            );
        }
        Ok(Value::Object(event))
    }
}

async fn load_row(
    pool: &SqlitePool,
    rowid: i64,
) -> Result<Option<EventRow>, DirectEventDeliveryError> {
    let row = sqlx::query(
        "SELECT rowid, internal_id, account_id, workspace_id, source, source_id,
                received_at, event_id, event_name, event_data, event_user,
                event_v, event_ts
         FROM events WHERE rowid = ?",
    )
    .bind(rowid)
    .fetch_optional(pool)
    .await?;
    row.map(EventRow::try_from).transpose()
}

async fn load_row_in(
    transaction: &mut SqliteConnection,
    rowid: i64,
) -> Result<Option<EventRow>, DirectEventDeliveryError> {
    let row = sqlx::query(
        "SELECT rowid, internal_id, account_id, workspace_id, source, source_id,
                received_at, event_id, event_name, event_data, event_user,
                event_v, event_ts
         FROM events WHERE rowid = ?",
    )
    .bind(rowid)
    .fetch_optional(&mut *transaction)
    .await?;
    row.map(EventRow::try_from).transpose()
}

fn event_digest(row: &EventRow, event_meta: Option<&str>) -> String {
    let mut digest = Sha256::new();
    for field in [
        row.internal_id.as_deref(),
        row.account_id.as_deref().map(str::as_bytes),
        row.workspace_id.as_deref().map(str::as_bytes),
        row.source.as_deref().map(str::as_bytes),
        row.source_id.as_deref().map(str::as_bytes),
        Some(row.received_at.as_bytes()),
        Some(row.event_id.as_bytes()),
        Some(row.event_name.as_bytes()),
        Some(row.event_data.as_bytes()),
        Some(row.event_user.as_bytes()),
        row.event_v.as_deref().map(str::as_bytes),
        Some(row.event_ts.as_bytes()),
        event_meta.map(str::as_bytes),
    ] {
        match field {
            None => digest.update([0]),
            Some(bytes) => {
                digest.update([1]);
                digest.update((bytes.len() as u64).to_be_bytes());
                digest.update(bytes);
            }
        }
    }
    format!("{:x}", digest.finalize())
}

fn row_matches_tenant(row: &EventRow, account_id: &str, workspace_id: &str) -> bool {
    row.account_id
        .as_deref()
        .is_none_or(|stored| stored == account_id)
        && row
            .workspace_id
            .as_deref()
            .is_none_or(|stored| stored == workspace_id)
}

fn validate_time(now_ms: i64) -> Result<(), DirectEventDeliveryError> {
    if !(0..=253_402_300_799_999 - CLAIM_WINDOW_MS).contains(&now_ms) {
        return Err(DirectEventDeliveryError::Invalid(
            "direct event delivery time is invalid",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{DirectEventDeliveryStore, test_support, test_support::Fixture};
    use serde_json::Value;

    #[tokio::test]
    async fn native_resume_before_lost_ack_replays_without_duplicate_queue_item() {
        let fixture = Fixture::new().await;
        let event_name = "direct/test.resume";
        fixture.add_event_pause("event-pause", event_name).await;
        let large = "x".repeat(70_000);
        let event_data = serde_json::json!({"matched":true,"large":large});
        fixture.insert_event_receipt(event_name, &event_data).await;

        let delivery = DirectEventDeliveryStore::new(fixture.pool.clone());
        let first = delivery.claim_next(fixture.now_ms).await.unwrap().unwrap();
        assert!(
            fixture
                .run_state
                .load_steps(super::test_support::FUNCTION_ID, &fixture.run_id)
                .await
                .unwrap()
                .is_empty(),
            "claiming alone must not write native step state"
        );
        let first_until = first.claim_until_ms;
        assert_eq!(
            delivery
                .deliver_claimed(&fixture.executor, &first, fixture.now_ms)
                .await
                .unwrap(),
            1
        );

        let steps = fixture
            .run_state
            .load_steps(super::test_support::FUNCTION_ID, &fixture.run_id)
            .await
            .unwrap();
        let saved: Value = serde_json::from_slice(&steps["wait"]).unwrap();
        assert_eq!(saved["name"], event_name);
        assert_eq!(saved["data"]["matched"], true);
        assert!(steps["wait"].len() > 65_000);
        assert_eq!(
            fixture
                .queue
                .run_jobs(&fixture.run_id, super::test_support::WORKSPACE_ID)
                .await
                .unwrap()
                .len(),
            1
        );

        // The Valkey SaveStep/enqueue committed, but the worker's late ack was
        // lost after the SQL lease expired. The receipt must remain replayable.
        assert!(delivery.complete(&first, first_until).await.is_err());
        let replay = delivery.claim_next(first_until).await.unwrap().unwrap();
        assert_eq!(
            delivery
                .deliver_claimed(&fixture.executor, &replay, first_until)
                .await
                .unwrap(),
            0
        );
        delivery.complete(&replay, first_until).await.unwrap();
        assert!(delivery.claim_next(first_until).await.unwrap().is_none());
        assert_eq!(
            fixture
                .queue
                .run_jobs(&fixture.run_id, super::test_support::WORKSPACE_ID)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn saved_event_receipt_replay_after_terminal_does_not_enqueue_again() {
        use ulid::Ulid;

        let fixture = Fixture::new().await;
        let event_name = "direct/test.terminal-replay";
        fixture.add_event_pause("terminal-replay", event_name).await;
        fixture
            .insert_event_receipt(event_name, &serde_json::json!({"value":1}))
            .await;
        let delivery = DirectEventDeliveryStore::new(fixture.pool.clone());
        let first = delivery.claim_next(fixture.now_ms).await.unwrap().unwrap();
        let first_until = first.claim_until_ms;
        assert_eq!(
            delivery
                .deliver_claimed(&fixture.executor, &first, fixture.now_ms)
                .await
                .unwrap(),
            1
        );
        let queued_before_terminal = fixture
            .queue
            .run_jobs(&fixture.run_id, super::test_support::WORKSPACE_ID)
            .await
            .unwrap()
            .len();
        let run_bytes = Ulid::from_string(&fixture.run_id).unwrap().to_bytes();
        sqlx::query("UPDATE native_run_status SET status = 'completed' WHERE run_id = ?")
            .bind(run_bytes.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();

        assert!(delivery.complete(&first, first_until).await.is_err());
        let replay = delivery.claim_next(first_until).await.unwrap().unwrap();
        assert_eq!(
            delivery
                .deliver_claimed(&fixture.executor, &replay, first_until)
                .await
                .unwrap(),
            0
        );
        delivery.complete(&replay, first_until).await.unwrap();
        assert_eq!(
            fixture
                .queue
                .run_jobs(&fixture.run_id, super::test_support::WORKSPACE_ID)
                .await
                .unwrap()
                .len(),
            queued_before_terminal
        );
    }

    #[tokio::test]
    async fn acknowledged_zero_match_event_is_not_replayed_to_later_wait() {
        let fixture = Fixture::new().await;
        let event_name = "direct/test.send-before-wait";
        fixture
            .insert_event_receipt(event_name, &serde_json::json!({"value":1}))
            .await;
        let delivery = DirectEventDeliveryStore::new(fixture.pool.clone());

        assert_eq!(
            delivery
                .deliver_next(&fixture.executor, fixture.now_ms)
                .await
                .unwrap(),
            Some(0)
        );
        fixture
            .add_event_pause_at("late-pause", event_name, fixture.now_ms + 1000)
            .await;
        assert!(
            delivery
                .claim_next(fixture.now_ms + 1000)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .run_state
                .load_steps(super::test_support::FUNCTION_ID, &fixture.run_id)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn event_receipt_does_not_resume_a_terminal_direct_wait() {
        use ulid::Ulid;

        let fixture = Fixture::new().await;
        let event_name = "direct/test.terminal-wait";
        fixture.add_event_pause("terminal-wait", event_name).await;
        fixture
            .insert_event_receipt(event_name, &serde_json::json!({"value":1}))
            .await;
        let run_bytes = Ulid::from_string(&fixture.run_id).unwrap().to_bytes();
        sqlx::query("UPDATE native_run_status SET status = 'completed' WHERE run_id = ?")
            .bind(run_bytes.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();

        let delivery = DirectEventDeliveryStore::new(fixture.pool.clone());
        assert_eq!(
            delivery
                .deliver_next(&fixture.executor, fixture.now_ms)
                .await
                .unwrap(),
            Some(0)
        );
        assert!(
            fixture
                .run_state
                .load_steps(super::test_support::FUNCTION_ID, &fixture.run_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            fixture
                .queue
                .run_jobs(&fixture.run_id, super::test_support::WORKSPACE_ID)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn malformed_pause_function_binding_is_not_authorized_by_run_id_alone() {
        let fixture = Fixture::new().await;
        let event_name = "direct/test.malformed-pause-binding";
        let valid = fixture.add_event_pause("valid-pause", event_name).await;
        fixture.executor.pauses.delete(&valid).await.unwrap();
        let mut malformed = valid;
        malformed.id = "malformed-function-pause".into();
        malformed.identifier.function_id = "10000000-0000-4000-8000-000000000099".into();
        fixture.executor.pauses.save(malformed).await.unwrap();
        fixture
            .insert_event_receipt(event_name, &serde_json::json!({"value":1}))
            .await;

        let delivery = DirectEventDeliveryStore::new(fixture.pool.clone());
        assert_eq!(
            delivery
                .deliver_next(&fixture.executor, fixture.now_ms)
                .await
                .unwrap(),
            Some(0)
        );
        assert!(
            fixture
                .run_state
                .load_steps(super::test_support::FUNCTION_ID, &fixture.run_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            fixture
                .queue
                .run_jobs(&fixture.run_id, super::test_support::WORKSPACE_ID)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn event_does_not_consume_cancel_pause_for_terminal_direct_run() {
        use ulid::Ulid;

        let fixture = Fixture::new().await;
        let event_name = "direct/test.terminal-cancel";
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, expression,
              trigger_event, created_at_ms, expires_at_ms, state, cancel)
             VALUES (?, 'cancel:0', ?, ?, ?, NULL, '{}', ?, ?, 'pending', 1)",
        )
        .bind(&fixture.run_id)
        .bind(super::test_support::FUNCTION_ID)
        .bind(super::test_support::ACCOUNT_ID)
        .bind(event_name)
        .bind(fixture.now_ms - 1000)
        .bind(fixture.now_ms + 60_000)
        .execute(&fixture.pool)
        .await
        .unwrap();
        fixture
            .insert_event_receipt(event_name, &serde_json::json!({"value":1}))
            .await;
        let run_bytes = Ulid::from_string(&fixture.run_id).unwrap().to_bytes();
        sqlx::query("UPDATE native_run_status SET status = 'completed' WHERE run_id = ?")
            .bind(run_bytes.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();

        let delivery = DirectEventDeliveryStore::new(fixture.pool.clone());
        assert_eq!(
            delivery
                .deliver_next(&fixture.executor, fixture.now_ms)
                .await
                .unwrap(),
            Some(0)
        );
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_pauses WHERE run_id = ? AND step_id = 'cancel:0'",
        )
        .bind(&fixture.run_id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(state, "pending");
    }

    #[tokio::test]
    async fn event_consumes_cancel_pause_for_active_direct_run() {
        let fixture = Fixture::new_rerun_v3().await;
        let event_name = "direct/test.active-cancel";
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, expression,
              trigger_event, created_at_ms, expires_at_ms, state, cancel)
             VALUES (?, 'cancel:0', ?, ?, ?, NULL, '{}', ?, ?, 'pending', 1)",
        )
        .bind(&fixture.run_id)
        .bind(super::test_support::FUNCTION_ID)
        .bind(super::test_support::ACCOUNT_ID)
        .bind(event_name)
        .bind(fixture.now_ms - 1000)
        .bind(fixture.now_ms + 60_000)
        .execute(&fixture.pool)
        .await
        .unwrap();
        fixture
            .insert_event_receipt(event_name, &serde_json::json!({"value":1}))
            .await;

        let delivery = DirectEventDeliveryStore::new(fixture.pool.clone());
        assert_eq!(
            delivery
                .deliver_next(&fixture.executor, fixture.now_ms)
                .await
                .unwrap(),
            Some(0)
        );
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_pauses WHERE run_id = ? AND step_id = 'cancel:0'",
        )
        .bind(&fixture.run_id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(state, "consumed");
    }

    #[tokio::test]
    async fn direct_resumer_does_not_wake_consumed_cancel_for_terminal_run() {
        use native_step_state::schedule::ScheduleStoreConfig;
        use ulid::Ulid;

        let fixture = Fixture::new().await;
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, expression,
              trigger_event, created_at_ms, expires_at_ms, state, cancel)
             VALUES (?, 'cancel:0', ?, ?, 'direct/test.cancel', NULL, '{}', ?, ?, 'consumed', 1)",
        )
        .bind(&fixture.run_id)
        .bind(super::test_support::FUNCTION_ID)
        .bind(super::test_support::ACCOUNT_ID)
        .bind(fixture.now_ms - 1000)
        .bind(fixture.now_ms + 60_000)
        .execute(&fixture.pool)
        .await
        .unwrap();
        let run_bytes = Ulid::from_string(&fixture.run_id).unwrap().to_bytes();
        sqlx::query("UPDATE native_run_status SET status = 'completed' WHERE run_id = ?")
            .bind(run_bytes.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();

        let config = ScheduleStoreConfig {
            address: "127.0.0.1:1".parse().unwrap(),
            username: None,
            password: String::new(),
            uri: None,
        };
        let direct_prefix = fixture.queue.keys().prefix.strip_suffix(":queue").unwrap();
        let mut resumer = crate::pause::Resumer::new_direct(
            fixture.pool.clone(),
            config,
            native_step_state::run_state::RunStateKeys {
                prefix: format!("{direct_prefix}:estate"),
                sharded: true,
            },
            native_step_state::pause_store::PauseKeys::new(format!("{direct_prefix}:state")),
            fixture.queue.keys().clone(),
        );
        resumer.settle_due().await.unwrap();
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_pauses WHERE run_id = ? AND step_id = 'cancel:0'",
        )
        .bind(&fixture.run_id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(state, "consumed");
    }

    #[tokio::test]
    async fn legacy_owned_event_does_not_create_a_direct_delivery_receipt() {
        use sqlx::sqlite::SqlitePoolOptions;
        use ulid::Ulid;

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        let now_ms = crate::pause::now_ms();
        let run_id = Ulid::new().to_string();
        sqlx::query(
            "INSERT INTO native_outbox
             (account_id, workspace_id, dedupe_key, kind, payload)
             VALUES (?, ?, ?, 'schedule_run', '{}')",
        )
        .bind(test_support::ACCOUNT_ID)
        .bind(test_support::WORKSPACE_ID)
        .bind(format!("schedule:{run_id}"))
        .execute(&pool)
        .await
        .unwrap();
        let event_internal_id = Ulid::new().to_bytes();
        let event_ts = crate::intake::sqlite_timestamp(now_ms);
        let mut connection = pool.acquire().await.unwrap();
        let event_rowid = sqlx::query(
            "INSERT INTO events
             (internal_id, received_at, event_id, event_name, event_data, event_user, event_ts)
             VALUES (?, ?, 'legacy-event', 'direct/test.legacy-owner', '{}', '{}', ?)",
        )
        .bind(event_internal_id.as_slice())
        .bind(&event_ts)
        .bind(&event_ts)
        .execute(&mut *connection)
        .await
        .unwrap()
        .last_insert_rowid();
        super::enqueue_if_direct_owner_in(
            &mut connection,
            event_rowid,
            &event_internal_id,
            test_support::ACCOUNT_ID,
            test_support::WORKSPACE_ID,
            now_ms,
            None,
        )
        .await
        .unwrap();
        drop(connection);

        let delivery = DirectEventDeliveryStore::new(pool);
        assert!(delivery.claim_next(now_ms).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn event_from_another_account_cannot_consume_same_workspace_cancel_pause() {
        use ulid::Ulid;

        let fixture = Fixture::new().await;
        let event_name = "direct/test.tenant-cancel";
        let other_account = "10000000-0000-4000-b000-000000000005";
        let other_run = Ulid::from_parts((fixture.now_ms + 2_000) as u64, 0).to_string();
        let other_outbox = sqlx::query(
            "INSERT INTO native_outbox
             (account_id, workspace_id, dedupe_key, kind, payload)
             VALUES (?, ?, ?, 'schedule_run', '{}')",
        )
        .bind(other_account)
        .bind(test_support::WORKSPACE_ID)
        .bind(format!("schedule:{other_run}"))
        .execute(&fixture.pool)
        .await
        .unwrap()
        .last_insert_rowid();
        sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = ?")
            .bind(other_outbox)
            .execute(&fixture.pool)
            .await
            .unwrap();

        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, expression,
              trigger_event, created_at_ms, expires_at_ms, state, cancel)
             VALUES (?, 'cancel:0', ?, ?, ?, NULL, '{}', ?, ?, 'pending', 1)",
        )
        .bind(&fixture.run_id)
        .bind(test_support::FUNCTION_ID)
        .bind(test_support::ACCOUNT_ID)
        .bind(event_name)
        .bind(fixture.now_ms - 1_000)
        .bind(fixture.now_ms + 60_000)
        .execute(&fixture.pool)
        .await
        .unwrap();

        let event_internal_id = Ulid::from_parts((fixture.now_ms + 1_000) as u64, 0);
        let event_internal_id_bytes = event_internal_id.to_bytes();
        let event_ts = chrono::DateTime::from_timestamp_millis(fixture.now_ms)
            .unwrap()
            .naive_utc()
            .format("%Y-%m-%d %H:%M:%S%.3f")
            .to_string();
        let mut connection = fixture.pool.acquire().await.unwrap();
        let inserted = sqlx::query(
            "INSERT INTO events
             (internal_id, account_id, workspace_id, received_at, event_id, event_name,
              event_data, event_user, event_ts)
             VALUES (?, ?, ?, ?, 'external-tenant-event', ?, '{}', '{}', ?)",
        )
        .bind(event_internal_id_bytes.as_slice())
        .bind(other_account)
        .bind(test_support::WORKSPACE_ID)
        .bind(&event_ts)
        .bind(event_name)
        .bind(&event_ts)
        .execute(&mut *connection)
        .await
        .unwrap();
        super::enqueue_if_direct_owner_in(
            &mut connection,
            inserted.last_insert_rowid(),
            &event_internal_id_bytes,
            other_account,
            test_support::WORKSPACE_ID,
            fixture.now_ms,
            None,
        )
        .await
        .unwrap();
        drop(connection);

        let delivery = DirectEventDeliveryStore::new(fixture.pool.clone());
        assert_eq!(
            delivery
                .deliver_next(&fixture.executor, fixture.now_ms)
                .await
                .unwrap(),
            Some(0)
        );
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_pauses WHERE run_id = ? AND step_id = 'cancel:0'",
        )
        .bind(&fixture.run_id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(state, "pending");
    }
}
