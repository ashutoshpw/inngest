//! Durable request receipts for direct-owner `WaitForSignal` resumes.
//!
//! The live `/v1/signals` route remains SQL-owned. A direct session may call
//! this adapter explicitly: it stores one bounded pause snapshot and one
//! wrapped output before saving the Valkey step or enqueuing `KIND_PAUSE`.

use crate::executor::Executor;
use native_step_state::pause_store::{Pause, PauseStoreError};
use redis::aio::ConnectionLike;
use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, SqlitePool};
use std::time::Duration;
use ulid::Ulid;
use uuid::Uuid;

const CLAIM_WINDOW_MS: i64 = 30_000;
const SQL_DEADLINE: Duration = Duration::from_secs(2);
const MAX_RESUME_OUTPUT_SIZE: usize = 4 * 1024 * 1024;
const MAX_PAUSE_SNAPSHOT_SIZE: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DirectSignalOutcome {
    Resumed { run_id: String },
    NotFound,
    NotDirectOwner,
    InFlight,
}

#[derive(Debug)]
pub(crate) enum DirectSignalError {
    Sql(sqlx::Error),
    Invalid(&'static str),
    TooLarge,
    Conflict,
    LeaseLost,
    Pause(PauseStoreError),
    Resume(String),
    SqlDeadline,
}

impl std::fmt::Display for DirectSignalError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sql(error) => write!(formatter, "direct signal receipt SQL failed: {error}"),
            Self::Invalid(message) => formatter.write_str(message),
            Self::TooLarge => {
                formatter.write_str("signal output exceeds the step output size limit")
            }
            Self::Conflict => formatter.write_str("signal receipt input changed during retry"),
            Self::LeaseLost => formatter.write_str("direct signal receipt claim was lost"),
            Self::Pause(error) => write!(formatter, "direct signal pause lookup failed: {error}"),
            Self::Resume(error) => write!(formatter, "direct signal resume failed: {error}"),
            Self::SqlDeadline => formatter.write_str("direct signal receipt SQL deadline exceeded"),
        }
    }
}
impl std::error::Error for DirectSignalError {}
impl From<sqlx::Error> for DirectSignalError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

#[derive(Clone)]
pub(crate) struct DirectSignalDelivery {
    pool: SqlitePool,
}

impl DirectSignalDelivery {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Finds or creates the immutable receipt, takes its SQL lease, and
    /// applies the saved output through the direct executor. `NotDirectOwner`
    /// lets an outer mode-aware endpoint preserve the legacy SQL signal path.
    pub async fn receive<C: ConnectionLike + Clone + Send + Sync>(
        &self,
        executor: &Executor<C>,
        workspace_id: &str,
        signal_id: &str,
        data: Option<&serde_json::value::RawValue>,
        now_ms: i64,
    ) -> Result<DirectSignalOutcome, DirectSignalError> {
        validate_request(workspace_id, signal_id, now_ms)?;
        let output = signal_output(signal_id, data)?;
        if output.len() > MAX_RESUME_OUTPUT_SIZE {
            return Err(DirectSignalError::TooLarge);
        }
        let output = String::from_utf8(output)
            .map_err(|_| DirectSignalError::Invalid("direct signal output is not UTF-8"))?;

        if let Some(pending) = self.find_pending(workspace_id, signal_id).await? {
            if pending.resume_output != output {
                return Err(DirectSignalError::Conflict);
            }
            return self.claim_and_resume(executor, pending, now_ms).await;
        }

        let Some(pause) = executor
            .pauses
            .by_signal_id(workspace_id, signal_id)
            .await
            .map_err(DirectSignalError::Pause)?
        else {
            return Ok(DirectSignalOutcome::NotFound);
        };
        if !valid_signal_pause(&pause, workspace_id, signal_id) {
            return Ok(DirectSignalOutcome::NotFound);
        }
        if !self
            .is_direct_owner(
                &pause.identifier.run_id,
                &pause.identifier.account_id,
                workspace_id,
            )
            .await?
        {
            return Ok(DirectSignalOutcome::NotDirectOwner);
        }
        if !self
            .is_active_direct_run(
                &pause.identifier.run_id,
                &pause.identifier.function_id,
                &pause.identifier.account_id,
                workspace_id,
            )
            .await?
        {
            return Ok(DirectSignalOutcome::NotFound);
        }
        if pause.expires_ms < now_ms {
            return Ok(DirectSignalOutcome::NotFound);
        }

        let pause_json = serde_json::to_string(&pause)
            .map_err(|_| DirectSignalError::Invalid("could not encode direct signal pause"))?;
        if pause_json.len() > MAX_PAUSE_SNAPSHOT_SIZE {
            return Err(DirectSignalError::TooLarge);
        }
        let request_id = request_id(workspace_id, signal_id, &pause);
        let pending = self
            .persist_and_claim(SignalReceiptInput {
                request_id: &request_id,
                workspace_id,
                signal_id,
                pause: &pause,
                pause_json: &pause_json,
                resume_output: &output,
                now_ms,
            })
            .await?;
        match pending {
            ClaimResult::Terminal(outcome) => Ok(outcome),
            ClaimResult::InFlight => Ok(DirectSignalOutcome::InFlight),
            ClaimResult::Claimed(claim) => self.resume_claim(executor, *claim, now_ms).await,
            ClaimResult::Conflict => Err(DirectSignalError::Conflict),
        }
    }

    /// Replays one pending durable signal receipt from the direct supervisor.
    /// This recovers a request whose caller disappeared after its SQL receipt
    /// committed but before the Valkey step and queue write completed.
    pub async fn deliver_next<C: ConnectionLike + Clone + Send + Sync>(
        &self,
        executor: &Executor<C>,
        now_ms: i64,
    ) -> Result<Option<DirectSignalOutcome>, DirectSignalError> {
        validate_time(now_ms)?;
        let token = Uuid::new_v4().to_string();
        let until = now_ms.saturating_add(CLAIM_WINDOW_MS);
        let operation = async {
            let mut connection = self.pool.acquire().await?;
            let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
            let row = sqlx::query(
                "UPDATE native_direct_signal_receipts
                 SET claim_token = ?, claim_until_ms = ?, attempts = attempts + 1
                 WHERE request_id = (
                     SELECT request_id FROM native_direct_signal_receipts
                     WHERE state = 'pending'
                       AND (claim_until_ms IS NULL OR claim_until_ms <= ?)
                     ORDER BY created_at_ms, request_id LIMIT 1
                 )
                   AND state = 'pending'
                   AND (claim_until_ms IS NULL OR claim_until_ms <= ?)
                 RETURNING request_id, workspace_id, signal_id, run_id, step_id,
                           pause_json, resume_output, state, result_run_id,
                           claim_token, claim_until_ms",
            )
            .bind(&token)
            .bind(until)
            .bind(now_ms)
            .bind(now_ms)
            .fetch_optional(&mut *transaction)
            .await?;
            transaction.commit().await?;
            row.map(SignalClaim::from_row).transpose()
        };
        let claim = match tokio::time::timeout(SQL_DEADLINE, operation).await {
            Err(_) => return Err(DirectSignalError::SqlDeadline),
            Ok(Err(error)) => return Err(error),
            Ok(Ok(None)) => return Ok(None),
            Ok(Ok(Some(claim))) => claim,
        };
        self.resume_claim(executor, claim, now_ms).await.map(Some)
    }

    async fn find_pending(
        &self,
        workspace_id: &str,
        signal_id: &str,
    ) -> Result<Option<SignalClaim>, DirectSignalError> {
        let row = sqlx::query(
            "SELECT request_id, workspace_id, signal_id, run_id, step_id,
                    pause_json, resume_output, state, result_run_id,
                    claim_token, claim_until_ms
             FROM native_direct_signal_receipts
             WHERE workspace_id = ? AND signal_id = ? AND state = 'pending'
             ORDER BY created_at_ms, request_id LIMIT 1",
        )
        .bind(workspace_id)
        .bind(signal_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(SignalClaim::from_row).transpose()
    }

    async fn is_direct_owner(
        &self,
        run_id: &str,
        account_id: &str,
        workspace_id: &str,
    ) -> Result<bool, DirectSignalError> {
        let direct: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1 FROM native_run_owners ro
                 JOIN native_outbox o ON o.id = ro.outbox_id
                 WHERE ro.run_id = ? AND ro.owner = 'direct'
                   AND o.kind = 'schedule_run' AND o.dedupe_key = 'schedule:' || ro.run_id
                   AND o.account_id = ? AND o.workspace_id = ?
             )",
        )
        .bind(run_id)
        .bind(account_id)
        .bind(workspace_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(direct == 1)
    }

    async fn is_active_direct_run(
        &self,
        run_id: &str,
        function_id: &str,
        account_id: &str,
        workspace_id: &str,
    ) -> Result<bool, DirectSignalError> {
        let Some(run_bytes) = crate::run_status::ulid_bytes(run_id) else {
            return Ok(false);
        };
        let active: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1
                 FROM native_run_owners ro
                 JOIN native_outbox o ON o.id = ro.outbox_id
                 JOIN native_run_status n ON n.run_id = ?
                 JOIN function_runs fr ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                 JOIN functions f ON f.id = n.function_id
                 WHERE ro.run_id = ? AND ro.owner = 'direct'
                   AND o.kind = 'schedule_run' AND o.account_id = ? AND o.workspace_id = ?
                   AND o.dedupe_key = 'schedule:' || ro.run_id
                   AND n.function_id = ? AND n.status IN ('queued', 'running')
                   AND n.blocked_reason IS NULL AND fr.workspace_id = ?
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
                   AND NOT EXISTS (SELECT 1 FROM native_finalizations t WHERE t.run_id = n.run_id)
                   AND NOT EXISTS (SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id)
             )",
        )
        .bind(run_bytes.as_slice())
        .bind(run_id)
        .bind(account_id)
        .bind(workspace_id)
        .bind(function_id)
        .bind(workspace_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(active == 1)
    }

    async fn persist_and_claim(
        &self,
        input: SignalReceiptInput<'_>,
    ) -> Result<ClaimResult, DirectSignalError> {
        let SignalReceiptInput {
            request_id,
            workspace_id,
            signal_id,
            pause,
            pause_json,
            resume_output,
            now_ms,
        } = input;
        let run_id = &pause.identifier.run_id;
        let step_id = &pause.data_key;
        let token = Uuid::new_v4().to_string();
        let until = now_ms.saturating_add(CLAIM_WINDOW_MS);
        let operation = async {
            let operation: Result<ClaimResult, DirectSignalError> = async {
                let mut connection = self.pool.acquire().await?;
                let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
                sqlx::query(
                    "INSERT INTO native_direct_signal_receipts
                 (request_id, workspace_id, signal_id, run_id, step_id,
                  pause_json, resume_output, created_at_ms)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT(request_id) DO NOTHING",
                )
                .bind(request_id)
                .bind(workspace_id)
                .bind(signal_id)
                .bind(run_id)
                .bind(step_id)
                .bind(pause_json)
                .bind(resume_output)
                .bind(now_ms)
                .execute(&mut *transaction)
                .await?;

                let row = sqlx::query(
                    "SELECT request_id, workspace_id, signal_id, run_id, step_id,
                        pause_json, resume_output, state, result_run_id,
                        claim_token, claim_until_ms
                 FROM native_direct_signal_receipts WHERE request_id = ?",
                )
                .bind(request_id)
                .fetch_one(&mut *transaction)
                .await?;
                let existing = SignalClaim::from_row(row)?;
                if existing.workspace_id != workspace_id
                    || existing.signal_id != signal_id
                    || existing.run_id != *run_id
                    || existing.step_id != *step_id
                    || existing.pause_json != pause_json
                    || existing.resume_output != resume_output
                {
                    transaction.rollback().await?;
                    return Ok(ClaimResult::Conflict);
                }
                if existing.state != "pending" {
                    transaction.commit().await?;
                    return Ok(ClaimResult::Terminal(existing.terminal_outcome()?));
                }
                let claimed = sqlx::query(
                    "UPDATE native_direct_signal_receipts
                 SET claim_token = ?, claim_until_ms = ?, attempts = attempts + 1
                 WHERE request_id = ? AND state = 'pending'
                   AND (claim_until_ms IS NULL OR claim_until_ms <= ?)
                 RETURNING request_id, workspace_id, signal_id, run_id, step_id,
                           pause_json, resume_output, state, result_run_id,
                           claim_token, claim_until_ms",
                )
                .bind(&token)
                .bind(until)
                .bind(request_id)
                .bind(now_ms)
                .fetch_optional(&mut *transaction)
                .await?;
                transaction.commit().await?;
                Ok(match claimed {
                    Some(row) => ClaimResult::Claimed(Box::new(SignalClaim::from_row(row)?)),
                    None => ClaimResult::InFlight,
                })
            }
            .await;
            operation
        };
        match tokio::time::timeout(SQL_DEADLINE, operation).await {
            Err(_) => Err(DirectSignalError::SqlDeadline),
            Ok(Err(error)) => Err(error),
            Ok(Ok(result)) => Ok(result),
        }
    }

    async fn claim_and_resume<C: ConnectionLike + Clone + Send + Sync>(
        &self,
        executor: &Executor<C>,
        pending: SignalClaim,
        now_ms: i64,
    ) -> Result<DirectSignalOutcome, DirectSignalError> {
        let pause: Pause = serde_json::from_str(&pending.pause_json)
            .map_err(|_| DirectSignalError::Invalid("stored direct signal pause is invalid"))?;
        if !valid_signal_pause(&pause, &pending.workspace_id, &pending.signal_id)
            || pause.identifier.run_id != pending.run_id
            || pause.data_key != pending.step_id
            || request_id(&pending.workspace_id, &pending.signal_id, &pause) != pending.request_id
        {
            return Err(DirectSignalError::Invalid(
                "direct signal receipt does not match its saved pause",
            ));
        }
        if !self
            .is_direct_owner(
                &pending.run_id,
                &pause.identifier.account_id,
                &pending.workspace_id,
            )
            .await?
        {
            return Err(DirectSignalError::Invalid(
                "pending signal receipt has no direct run owner",
            ));
        }
        let token = Uuid::new_v4().to_string();
        let until = now_ms.saturating_add(CLAIM_WINDOW_MS);
        let operation = async {
            let operation: Result<Option<SignalClaim>, DirectSignalError> = async {
                let mut connection = self.pool.acquire().await?;
                let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
                let claimed = sqlx::query(
                    "UPDATE native_direct_signal_receipts
                 SET claim_token = ?, claim_until_ms = ?, attempts = attempts + 1
                 WHERE request_id = ? AND state = 'pending'
                   AND (claim_until_ms IS NULL OR claim_until_ms <= ?)
                 RETURNING request_id, workspace_id, signal_id, run_id, step_id,
                           pause_json, resume_output, state, result_run_id,
                           claim_token, claim_until_ms",
                )
                .bind(&token)
                .bind(until)
                .bind(&pending.request_id)
                .bind(now_ms)
                .fetch_optional(&mut *transaction)
                .await?;
                let Some(row) = claimed else {
                    transaction.commit().await?;
                    return Ok(None);
                };
                let claim = SignalClaim::from_row(row)?;
                transaction.commit().await?;
                Ok(Some(claim))
            }
            .await;
            operation
        };
        let claim = match tokio::time::timeout(SQL_DEADLINE, operation).await {
            Err(_) => return Err(DirectSignalError::SqlDeadline),
            Ok(Err(error)) => return Err(error),
            Ok(Ok(None)) => return Ok(DirectSignalOutcome::InFlight),
            Ok(Ok(Some(claim))) => claim,
        };
        self.resume_claim(executor, claim, now_ms).await
    }

    async fn resume_claim<C: ConnectionLike + Clone + Send + Sync>(
        &self,
        executor: &Executor<C>,
        claim: SignalClaim,
        now_ms: i64,
    ) -> Result<DirectSignalOutcome, DirectSignalError> {
        let pause: Pause = serde_json::from_str(&claim.pause_json)
            .map_err(|_| DirectSignalError::Invalid("stored direct signal pause is invalid"))?;
        if !valid_signal_pause(&pause, &claim.workspace_id, &claim.signal_id)
            || pause.identifier.run_id != claim.run_id
            || pause.data_key != claim.step_id
            || request_id(&claim.workspace_id, &claim.signal_id, &pause) != claim.request_id
        {
            return Err(DirectSignalError::Invalid(
                "direct signal receipt does not match its saved pause",
            ));
        }
        if !self
            .is_direct_owner(
                &claim.run_id,
                &pause.identifier.account_id,
                &claim.workspace_id,
            )
            .await?
        {
            return Err(DirectSignalError::Invalid(
                "direct signal receipt has no matching run owner",
            ));
        }
        if !self
            .is_active_direct_run(
                &claim.run_id,
                &pause.identifier.function_id,
                &pause.identifier.account_id,
                &claim.workspace_id,
            )
            .await?
        {
            self.complete(&claim, "not_found", None, now_ms).await?;
            return Ok(DirectSignalOutcome::NotFound);
        }
        let run_id = claim.run_id.clone();
        let outcome = executor
            .handle_signal_pause_output(
                &claim.workspace_id,
                &pause,
                &claim.signal_id,
                claim.resume_output.as_bytes(),
                now_ms,
            )
            .await
            .map_err(|error| DirectSignalError::Resume(format!("{error:?}")))?;
        if outcome.as_deref().is_some_and(|resumed| resumed != run_id) {
            return Err(DirectSignalError::Invalid(
                "signal pause resumed a different run",
            ));
        }
        if outcome.is_some() {
            let mut connection = self.pool.acquire().await?;
            let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
            crate::run_trace::finish_wait_for_signal_in(
                &mut transaction,
                &claim.run_id,
                &claim.step_id,
                now_ms,
                &claim.resume_output,
            )
            .await?;
            transaction.commit().await?;
        }
        let state = if outcome.is_some() {
            "resumed"
        } else {
            "not_found"
        };
        self.complete(&claim, state, outcome.as_deref(), now_ms)
            .await?;
        Ok(match outcome {
            Some(run_id) => DirectSignalOutcome::Resumed { run_id },
            None => DirectSignalOutcome::NotFound,
        })
    }

    async fn complete(
        &self,
        claim: &SignalClaim,
        state: &str,
        result_run_id: Option<&str>,
        now_ms: i64,
    ) -> Result<(), DirectSignalError> {
        let updated = sqlx::query(
            "UPDATE native_direct_signal_receipts
             SET state = ?, result_run_id = ?, completed_at_ms = ?,
                 claim_token = NULL, claim_until_ms = NULL, last_error = NULL
             WHERE request_id = ? AND state = 'pending' AND claim_token = ?
               AND claim_until_ms = ? AND claim_until_ms > ?",
        )
        .bind(state)
        .bind(result_run_id)
        .bind(now_ms)
        .bind(&claim.request_id)
        .bind(
            claim
                .claim_token
                .as_deref()
                .ok_or(DirectSignalError::LeaseLost)?,
        )
        .bind(claim.claim_until_ms.ok_or(DirectSignalError::LeaseLost)?)
        .bind(now_ms)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if updated == 1 {
            Ok(())
        } else {
            Err(DirectSignalError::LeaseLost)
        }
    }
}

enum ClaimResult {
    Claimed(Box<SignalClaim>),
    Terminal(DirectSignalOutcome),
    InFlight,
    Conflict,
}

struct SignalReceiptInput<'a> {
    request_id: &'a str,
    workspace_id: &'a str,
    signal_id: &'a str,
    pause: &'a Pause,
    pause_json: &'a str,
    resume_output: &'a str,
    now_ms: i64,
}

#[derive(Clone)]
struct SignalClaim {
    request_id: String,
    workspace_id: String,
    signal_id: String,
    run_id: String,
    step_id: String,
    pause_json: String,
    resume_output: String,
    state: String,
    result_run_id: Option<String>,
    claim_token: Option<String>,
    claim_until_ms: Option<i64>,
}

impl SignalClaim {
    fn from_row(row: sqlx::sqlite::SqliteRow) -> Result<Self, DirectSignalError> {
        Ok(Self {
            request_id: row.try_get("request_id")?,
            workspace_id: row.try_get("workspace_id")?,
            signal_id: row.try_get("signal_id")?,
            run_id: row.try_get("run_id")?,
            step_id: row.try_get("step_id")?,
            pause_json: row.try_get("pause_json")?,
            resume_output: row.try_get("resume_output")?,
            state: row.try_get("state")?,
            result_run_id: row.try_get("result_run_id")?,
            claim_token: row.try_get("claim_token")?,
            claim_until_ms: row.try_get("claim_until_ms")?,
        })
    }

    fn terminal_outcome(&self) -> Result<DirectSignalOutcome, DirectSignalError> {
        match self.state.as_str() {
            "resumed" if self.result_run_id.as_deref() == Some(self.run_id.as_str()) => {
                Ok(DirectSignalOutcome::Resumed {
                    run_id: self.run_id.clone(),
                })
            }
            "not_found" if self.result_run_id.is_none() => Ok(DirectSignalOutcome::NotFound),
            _ => Err(DirectSignalError::Invalid(
                "direct signal terminal receipt is malformed",
            )),
        }
    }
}

fn valid_signal_pause(pause: &Pause, workspace_id: &str, signal_id: &str) -> bool {
    pause.workspace_id == workspace_id
        && !pause.identifier.account_id.is_empty()
        && pause.signal_id.as_deref() == Some(signal_id)
        && pause.opcode.as_deref() == Some("WaitForSignal")
        && !pause.cancel
        && !pause.on_timeout
        && pause.event.is_none()
        && pause.invoke_correlation_id.is_none()
}

fn signal_output(
    signal_id: &str,
    data: Option<&serde_json::value::RawValue>,
) -> Result<Vec<u8>, DirectSignalError> {
    #[derive(serde::Serialize)]
    struct SignalStepReturn<'a> {
        signal: &'a str,
        data: &'a serde_json::value::RawValue,
    }
    #[derive(serde::Serialize)]
    struct Resumed<'a> {
        data: SignalStepReturn<'a>,
    }
    let null = serde_json::value::RawValue::from_string("null".into()).expect("null is valid JSON");
    serde_json::to_vec(&Resumed {
        data: SignalStepReturn {
            signal: signal_id,
            data: data.unwrap_or(&null),
        },
    })
    .map_err(|_| DirectSignalError::Invalid("could not encode direct signal output"))
}

fn request_id(workspace_id: &str, signal_id: &str, pause: &Pause) -> String {
    let mut digest = Sha256::new();
    for part in [
        workspace_id.as_bytes(),
        signal_id.as_bytes(),
        pause.identifier.run_id.as_bytes(),
        pause.id.as_bytes(),
    ] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    let hash = digest.finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash[..16]);
    Ulid::from_bytes(bytes).to_string()
}

fn validate_request(
    workspace_id: &str,
    signal_id: &str,
    now_ms: i64,
) -> Result<(), DirectSignalError> {
    if workspace_id.is_empty() || signal_id.is_empty() {
        return Err(DirectSignalError::Invalid(
            "workspace and signal IDs must be nonempty",
        ));
    }
    validate_time(now_ms)
}

fn validate_time(now_ms: i64) -> Result<(), DirectSignalError> {
    if !(0..=253_402_300_799_999 - CLAIM_WINDOW_MS).contains(&now_ms) {
        return Err(DirectSignalError::Invalid("signal time is invalid"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        ClaimResult, DirectSignalDelivery, DirectSignalError, DirectSignalOutcome,
        SignalReceiptInput, request_id, signal_output,
    };
    use crate::event_delivery::test_support;
    use serde_json::value::RawValue;
    use ulid::Ulid;

    #[tokio::test]
    async fn native_signal_resume_before_lost_ack_replays_saved_receipt_once() {
        let fixture = test_support::Fixture::new_rerun_v3().await;
        let signal_id = "direct/test.signal";
        let pause = fixture.add_signal_pause("signal-pause", signal_id).await;
        let large = "x".repeat(70_000);
        let data =
            RawValue::from_string(serde_json::json!({"approved":true,"large":large}).to_string())
                .unwrap();
        let output = String::from_utf8(signal_output(signal_id, Some(&data)).unwrap()).unwrap();
        let pause_json = serde_json::to_string(&pause).unwrap();
        let receipt_id = request_id(test_support::WORKSPACE_ID, signal_id, &pause);
        let delivery = DirectSignalDelivery::new(fixture.pool.clone());

        let first = delivery
            .persist_and_claim(super::SignalReceiptInput {
                request_id: &receipt_id,
                workspace_id: test_support::WORKSPACE_ID,
                signal_id,
                pause: &pause,
                pause_json: &pause_json,
                resume_output: &output,
                now_ms: fixture.now_ms,
            })
            .await
            .unwrap();
        let first = match first {
            ClaimResult::Claimed(claim) => *claim,
            _ => panic!("expected a first signal receipt claim"),
        };
        assert!(
            fixture
                .run_state
                .load_steps(test_support::FUNCTION_ID, &fixture.run_id)
                .await
                .unwrap()
                .is_empty(),
            "persisting and claiming alone must not write native step state"
        );
        let first_until = first.claim_until_ms.unwrap();

        // Simulate process loss after Valkey saved the output and enqueued its
        // continuation, but before SQLite accepted the receipt acknowledgement.
        assert!(matches!(
            delivery
                .resume_claim(&fixture.executor, first, first_until)
                .await,
            Err(DirectSignalError::LeaseLost)
        ));

        let replayed = delivery
            .deliver_next(&fixture.executor, first_until)
            .await
            .unwrap();
        assert_eq!(
            replayed,
            Some(DirectSignalOutcome::Resumed {
                run_id: fixture.run_id.clone()
            })
        );
        assert!(
            delivery
                .deliver_next(&fixture.executor, first_until + 30_000)
                .await
                .unwrap()
                .is_none()
        );

        let steps = fixture
            .run_state
            .load_steps(test_support::FUNCTION_ID, &fixture.run_id)
            .await
            .unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&steps["wait"]).unwrap();
        assert_eq!(saved["data"]["signal"], signal_id);
        assert_eq!(saved["data"]["data"]["approved"], true);
        assert!(steps["wait"].len() > 65_000);
        assert_eq!(
            fixture
                .queue
                .run_jobs(&fixture.run_id, test_support::WORKSPACE_ID)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            fixture
                .executor
                .pauses
                .by_id(&pause.id)
                .await
                .unwrap()
                .is_none()
        );
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_direct_signal_receipts WHERE request_id = ?",
        )
        .bind(receipt_id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(state, "resumed");
    }

    #[tokio::test]
    async fn pending_signal_replay_after_terminal_does_not_enqueue_again() {
        let fixture = test_support::Fixture::new().await;
        let signal_id = "direct/test.signal-terminal-replay";
        let pause = fixture
            .add_signal_pause("signal-terminal-replay", signal_id)
            .await;
        let output = signal_output(signal_id, None).unwrap();
        let output = String::from_utf8(output).unwrap();
        let pause_json = serde_json::to_string(&pause).unwrap();
        let receipt_id = request_id(test_support::WORKSPACE_ID, signal_id, &pause);
        let delivery = DirectSignalDelivery::new(fixture.pool.clone());

        let first = delivery
            .persist_and_claim(SignalReceiptInput {
                request_id: &receipt_id,
                workspace_id: test_support::WORKSPACE_ID,
                signal_id,
                pause: &pause,
                pause_json: &pause_json,
                resume_output: &output,
                now_ms: fixture.now_ms,
            })
            .await
            .unwrap();
        let first = match first {
            ClaimResult::Claimed(claim) => *claim,
            _ => panic!("expected a first signal receipt claim"),
        };
        let first_until = first.claim_until_ms.unwrap();
        assert!(matches!(
            delivery
                .resume_claim(&fixture.executor, first, first_until)
                .await,
            Err(DirectSignalError::LeaseLost)
        ));
        let saved_steps = fixture
            .run_state
            .load_steps(test_support::FUNCTION_ID, &fixture.run_id)
            .await
            .unwrap();
        assert!(saved_steps.contains_key("wait"));
        let queued_before_terminal = fixture
            .queue
            .run_jobs(&fixture.run_id, test_support::WORKSPACE_ID)
            .await
            .unwrap()
            .len();

        let run_bytes = Ulid::from_string(&fixture.run_id).unwrap().to_bytes();
        sqlx::query("UPDATE native_run_status SET status = 'completed' WHERE run_id = ?")
            .bind(run_bytes.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();
        assert_eq!(
            delivery
                .deliver_next(&fixture.executor, first_until)
                .await
                .unwrap(),
            Some(DirectSignalOutcome::NotFound)
        );
        assert_eq!(
            fixture
                .queue
                .run_jobs(&fixture.run_id, test_support::WORKSPACE_ID)
                .await
                .unwrap()
                .len(),
            queued_before_terminal
        );
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_direct_signal_receipts WHERE request_id = ?",
        )
        .bind(receipt_id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(state, "not_found");
    }
}
