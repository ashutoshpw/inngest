//! SQLite half of schedule recovery. Callers sample Valkey TIME before entering
//! these methods; no transaction escapes this module or spans a network call.
//!
//! This module does not interpret source/witness versions or manufacture effect
//! answers. The schedule coordinator validates them and verifies Valkey receipts.

use crate::schedule_authority::{
    ScheduleAuthorityRepository, ScheduleClaimOwner as ClaimOwner, SqliteScheduleStore,
};
use sqlx::{Connection, Row, Sqlite, SqlitePool, Transaction};
use uuid::Uuid;

pub const CLAIM_WINDOW_MS: i64 = 30_000;
/// Bound the number of already-cancelled direct schedules claimed in one
/// SQLite transaction. Normal schedules continue to use the ordered single
/// claim path below.
// The service SQLite pool is intentionally single-connection. Keep at most
// one cancel finalizer admitted per scheduler pass so it cannot queue a wave
// of receipt settlements ahead of the ordered normal-claim progress path.
pub(crate) const DIRECT_CANCEL_CLAIM_BATCH: usize = 1;

// Keep this predicate shared by the dedicated cancellation lane and the
// single-claim rank. A cancellation is exact only when the consumed pause and
// immutable schedule source agree on run, function, account, and workspace.
const EXACT_DIRECT_CANCEL_SOURCE_BOUND: &str = "
    o.dedupe_key = 'schedule:' || ro.run_id
    AND ro.run_id = CASE WHEN json_valid(o.payload) THEN CASE json_extract(o.payload, '$.v')
        WHEN 1 THEN json_extract(o.payload, '$.identity.runId')
        WHEN 2 THEN json_extract(o.payload, '$.identity.runId')
        WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.runId')
        WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.runId')
    END END
    AND EXISTS (
        SELECT 1 FROM native_pauses p
        WHERE p.run_id = ro.run_id AND p.state = 'consumed' AND p.cancel = 1
          AND p.account_id = o.account_id
          AND p.function_id = CASE WHEN json_valid(o.payload) THEN CASE json_extract(o.payload, '$.v')
              WHEN 1 THEN json_extract(o.payload, '$.identity.functionId')
              WHEN 2 THEN json_extract(o.payload, '$.identity.functionId')
              WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.functionId')
              WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.functionId')
          END END
          AND p.account_id = CASE WHEN json_valid(o.payload) THEN CASE json_extract(o.payload, '$.v')
              WHEN 1 THEN json_extract(o.payload, '$.identity.accountId')
              WHEN 2 THEN json_extract(o.payload, '$.identity.accountId')
              WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.accountId')
              WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.accountId')
          END END
          AND o.workspace_id = CASE WHEN json_valid(o.payload) THEN CASE json_extract(o.payload, '$.v')
              WHEN 1 THEN json_extract(o.payload, '$.identity.envId')
              WHEN 2 THEN json_extract(o.payload, '$.identity.envId')
              WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.envId')
              WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.envId')
          END END
    )";

pub use crate::schedule_authority::{
    PersistedScheduleWitness as PersistedPrepared, PreparedWitness, ScheduleCasResult as CasResult,
    ScheduleClaim as Claim, ScheduleOutcomeEvidence as OutcomeEvidence,
    ScheduleStoreError as StoreError,
};

fn validate_time(now_ms: i64) -> Result<(), StoreError> {
    // SQLite's supported UTC timestamp range, with room for the fixed deadline.
    if !(0..=253_402_300_799_999 - CLAIM_WINDOW_MS).contains(&now_ms) {
        return Err(StoreError::InvalidTime);
    }
    Ok(())
}

/// Claim one due schedule intent using a pre-lock Valkey TIME sample. Successful
/// claims alone increment attempts. Old timestamp claims are deliberately ignored.
/// Ordinary uncertainty is claim-local; invariant/possibly-partial-effect halts
/// survive expiry and require offline repair, so they can never be reclaimed here.
pub async fn claim_next(
    pool: &SqlitePool,
    sampled_valkey_time_ms: i64,
) -> Result<Option<Claim>, StoreError> {
    claim_next_kind(pool, sampled_valkey_time_ms, true, ClaimOwner::Legacy).await
}

/// Explicitly selects direct ownership and claims one schedule row before any
/// native run-state or queue effect. An untouched legacy-default row may move
/// to direct under the same immediate transaction as its first claim; an
/// attempted, prepared, or completed legacy row can never be taken over.
pub(crate) async fn claim_next_direct(
    pool: &SqlitePool,
    sampled_valkey_time_ms: i64,
) -> Result<Option<Claim>, StoreError> {
    claim_next_kind(pool, sampled_valkey_time_ms, true, ClaimOwner::Direct).await
}

/// Claim only due direct-owned schedules with an exact, consumed cancellation
/// pause bound to the outbox account and the schedule source identity. This
/// keeps one cancellation finalizer ahead of the single-claim lane. Remaining
/// cancellations stay eligible there but rank after ordinary due schedules.
pub(crate) async fn claim_direct_cancelled_batch(
    pool: &SqlitePool,
    sampled_valkey_time_ms: i64,
    limit: usize,
) -> Result<Vec<Claim>, StoreError> {
    validate_time(sampled_valkey_time_ms)?;
    let limit = limit.min(DIRECT_CANCEL_CLAIM_BATCH);
    if limit == 0 {
        return Ok(Vec::new());
    }
    let limit = i64::try_from(limit).map_err(|_| StoreError::InvalidTime)?;
    let mut connection = pool.acquire().await?;
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
    // The interpolated fragment is a fixed source file constant; all runtime
    // values remain bound parameters below.
    let query = format!(
        "SELECT o.id, ro.run_id, ro.owner
         FROM native_outbox o
         JOIN native_run_owners ro ON ro.outbox_id = o.id
         WHERE o.kind = 'schedule_run' AND o.outcome IS NULL AND o.completed_at IS NULL
           AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
           AND o.recovery_halt IS NULL
           AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)
           AND julianday(o.available_at) <= julianday(? / 1000.0, 'unixepoch')
           AND (o.claim_until_ms IS NULL OR o.claim_until_ms <= ?)
           AND (ro.owner = 'direct' OR
                (ro.owner = 'legacy' AND o.attempts = 0 AND o.claim_token IS NULL
                 AND o.claim_until_ms IS NULL AND o.prepared_payload IS NULL
                 AND o.prepared_sha256 IS NULL))
           AND ({EXACT_DIRECT_CANCEL_SOURCE_BOUND})
         ORDER BY CASE WHEN ro.owner = 'direct' THEN 0 ELSE 1 END,
                  o.available_at, o.id
         LIMIT ?"
    );
    let candidates: Vec<(i64, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(query))
        .bind(sampled_valkey_time_ms)
        .bind(sampled_valkey_time_ms)
        .bind(limit)
        .fetch_all(&mut *transaction)
        .await?;
    let mut claims = Vec::with_capacity(candidates.len());
    for (candidate_id, run_id, candidate_owner) in candidates {
        if candidate_owner == "legacy" {
            let adopted = sqlx::query(
                "UPDATE native_run_owners SET owner = 'direct'
                 WHERE outbox_id = ? AND run_id = ? AND owner = 'legacy'
                   AND EXISTS (
                       SELECT 1 FROM native_outbox o
                       WHERE o.id = native_run_owners.outbox_id
                         AND o.kind = 'schedule_run' AND o.outcome IS NULL
                         AND o.completed_at IS NULL AND o.attempts = 0
                         AND o.claim_token IS NULL AND o.claim_until_ms IS NULL
                         AND o.prepared_payload IS NULL AND o.prepared_sha256 IS NULL
                         AND o.recovery_halt IS NULL
                   )",
            )
            .bind(candidate_id)
            .bind(&run_id)
            .execute(&mut *transaction)
            .await?
            .rows_affected();
            if adopted != 1 {
                continue;
            }
        }
        let token = Uuid::new_v4().to_string();
        let deadline_ms = sampled_valkey_time_ms + CLAIM_WINDOW_MS;
        let row = sqlx::query(
            "UPDATE native_outbox
             SET claim_token = ?, claim_until_ms = ?, attempts = attempts + 1,
                 had_unknown = CASE WHEN prepared_payload IS NULL THEN 0 ELSE had_unknown END
             WHERE id = ? AND kind = 'schedule_run' AND outcome IS NULL AND completed_at IS NULL
               AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
               AND recovery_halt IS NULL
               AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)
               AND (claim_until_ms IS NULL OR claim_until_ms <= ?)
               AND EXISTS (
                   SELECT 1 FROM native_run_owners ro
                   WHERE ro.outbox_id = native_outbox.id AND ro.run_id = ? AND ro.owner = 'direct'
               )
               AND dedupe_key = 'schedule:' || ?
               AND ? = CASE WHEN json_valid(native_outbox.payload) THEN CASE json_extract(native_outbox.payload, '$.v') WHEN 1 THEN json_extract(native_outbox.payload, '$.identity.runId') WHEN 2 THEN json_extract(native_outbox.payload, '$.identity.runId') WHEN 3 THEN json_extract(native_outbox.payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(native_outbox.payload, '$.schedule.identity.runId') END END
               AND EXISTS (
                   SELECT 1 FROM native_pauses p
                   WHERE p.run_id = ? AND p.state = 'consumed' AND p.cancel = 1
                     AND p.account_id = native_outbox.account_id
                     AND p.function_id = CASE WHEN json_valid(native_outbox.payload) THEN CASE json_extract(native_outbox.payload, '$.v') WHEN 1 THEN json_extract(native_outbox.payload, '$.identity.functionId') WHEN 2 THEN json_extract(native_outbox.payload, '$.identity.functionId') WHEN 3 THEN json_extract(native_outbox.payload, '$.schedule.identity.functionId') WHEN 4 THEN json_extract(native_outbox.payload, '$.schedule.identity.functionId') END END
                     AND p.account_id = CASE WHEN json_valid(native_outbox.payload) THEN CASE json_extract(native_outbox.payload, '$.v') WHEN 1 THEN json_extract(native_outbox.payload, '$.identity.accountId') WHEN 2 THEN json_extract(native_outbox.payload, '$.identity.accountId') WHEN 3 THEN json_extract(native_outbox.payload, '$.schedule.identity.accountId') WHEN 4 THEN json_extract(native_outbox.payload, '$.schedule.identity.accountId') END END
                     AND native_outbox.workspace_id = CASE WHEN json_valid(native_outbox.payload) THEN CASE json_extract(native_outbox.payload, '$.v') WHEN 1 THEN json_extract(native_outbox.payload, '$.identity.envId') WHEN 2 THEN json_extract(native_outbox.payload, '$.identity.envId') WHEN 3 THEN json_extract(native_outbox.payload, '$.schedule.identity.envId') WHEN 4 THEN json_extract(native_outbox.payload, '$.schedule.identity.envId') END END
               )
             RETURNING id, account_id, workspace_id, payload, attempts,
                       prepared_payload, prepared_sha256",
        )
        .bind(&token)
        .bind(deadline_ms)
        .bind(candidate_id)
        .bind(sampled_valkey_time_ms)
        .bind(&run_id)
        .bind(&run_id)
        .bind(&run_id)
        .bind(&run_id)
        .fetch_optional(&mut *transaction)
        .await?;
        let Some(row) = row else {
            continue;
        };
        let payload: Option<String> = row.try_get("prepared_payload")?;
        let hash: Option<String> = row.try_get("prepared_sha256")?;
        let prepared = match (payload, hash) {
            (None, None) => None,
            (Some(payload), Some(hash)) => Some(PreparedWitness::from_stored(payload, hash)?),
            _ => return Err(StoreError::InvalidWitness),
        };
        claims.push(Claim {
            id: row.try_get("id")?,
            run_id: run_id.clone(),
            account_id: row.try_get("account_id")?,
            workspace_id: row.try_get("workspace_id")?,
            source_payload: row.try_get("payload")?,
            attempts: row.try_get("attempts")?,
            token,
            deadline_ms,
            prepared,
            owner: ClaimOwner::Direct,
        });
    }
    transaction.commit().await?;
    Ok(claims)
}

pub(crate) async fn claim_next_unprepared(
    pool: &SqlitePool,
    now: i64,
) -> Result<Option<Claim>, StoreError> {
    claim_next_kind(pool, now, false, ClaimOwner::Legacy).await
}

async fn claim_next_kind(
    pool: &SqlitePool,
    sampled_valkey_time_ms: i64,
    include_prepared: bool,
    owner: ClaimOwner,
) -> Result<Option<Claim>, StoreError> {
    validate_time(sampled_valkey_time_ms)?;
    let mut connection = pool.acquire().await?;
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
    let token = Uuid::new_v4().to_string();
    let deadline_ms = sampled_valkey_time_ms + CLAIM_WINDOW_MS;
    let candidate: Option<(i64, String, String)> = match owner {
        ClaimOwner::Legacy => {
            sqlx::query_as(
                "SELECT o.id, ro.owner, ro.run_id
                 FROM native_outbox o
                 JOIN native_run_owners ro ON ro.outbox_id = o.id
                 WHERE o.kind = 'schedule_run' AND o.outcome IS NULL AND o.completed_at IS NULL
                   AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
                   AND o.recovery_halt IS NULL
                   AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)
                   AND (? OR (o.prepared_payload IS NULL AND o.prepared_sha256 IS NULL))
                   AND julianday(o.available_at) <= julianday(? / 1000.0, 'unixepoch')
                   AND (o.claim_until_ms IS NULL OR o.claim_until_ms <= ?)
                   AND ro.owner = 'legacy'
                 ORDER BY o.available_at, o.id LIMIT 1",
            )
            .bind(include_prepared)
            .bind(sampled_valkey_time_ms)
            .bind(sampled_valkey_time_ms)
            .fetch_optional(&mut *transaction)
            .await?
        }
        ClaimOwner::Direct => {
            // The rank reuses the audited constant predicate and never filters
            // candidates; owner and due-time order remain after that rank.
            let query = format!(
                "SELECT o.id, ro.owner, ro.run_id
                 FROM native_outbox o
                 JOIN native_run_owners ro ON ro.outbox_id = o.id
                 WHERE o.kind = 'schedule_run' AND o.outcome IS NULL AND o.completed_at IS NULL
                   AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
                   AND o.recovery_halt IS NULL
                   AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)
                   AND (? OR (o.prepared_payload IS NULL AND o.prepared_sha256 IS NULL))
                   AND julianday(o.available_at) <= julianday(? / 1000.0, 'unixepoch')
                   AND (o.claim_until_ms IS NULL OR o.claim_until_ms <= ?)
                   AND (ro.owner = 'direct' OR
                        (ro.owner = 'legacy' AND o.attempts = 0 AND o.claim_token IS NULL
                         AND o.claim_until_ms IS NULL AND o.prepared_payload IS NULL
                         AND o.prepared_sha256 IS NULL))
                 ORDER BY CASE WHEN ({EXACT_DIRECT_CANCEL_SOURCE_BOUND}) THEN 1 ELSE 0 END,
                          CASE WHEN ro.owner = 'direct' THEN 0 ELSE 1 END,
                          o.available_at, o.id
                 LIMIT 1"
            );
            sqlx::query_as(sqlx::AssertSqlSafe(query))
                .bind(include_prepared)
                .bind(sampled_valkey_time_ms)
                .bind(sampled_valkey_time_ms)
                .fetch_optional(&mut *transaction)
                .await?
        }
    };
    let Some((candidate_id, candidate_owner, run_id)) = candidate else {
        transaction.commit().await?;
        return Ok(None);
    };
    if owner == ClaimOwner::Direct && candidate_owner == "legacy" {
        let changed = sqlx::query(
            "UPDATE native_run_owners SET owner = 'direct'
             WHERE outbox_id = ? AND owner = 'legacy'",
        )
        .bind(candidate_id)
        .execute(&mut *transaction)
        .await?
        .rows_affected();
        if changed != 1 {
            transaction.rollback().await?;
            return Ok(None);
        }
    }
    let owner_name = match owner {
        ClaimOwner::Legacy => "legacy",
        ClaimOwner::Direct => "direct",
    };
    let row = sqlx::query(
        "UPDATE native_outbox
         SET claim_token = ?, claim_until_ms = ?, attempts = attempts + 1,
             had_unknown = CASE WHEN prepared_payload IS NULL THEN 0 ELSE had_unknown END
         WHERE id = ? AND kind = 'schedule_run' AND outcome IS NULL AND completed_at IS NULL
           AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
           AND recovery_halt IS NULL
           AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)
           AND EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.outbox_id = native_outbox.id AND ro.owner = ?
           )
           AND (? OR (prepared_payload IS NULL AND prepared_sha256 IS NULL))
           AND julianday(available_at) <= julianday(? / 1000.0, 'unixepoch')
           AND (claim_until_ms IS NULL OR claim_until_ms <= ?)
         RETURNING id, account_id, workspace_id, payload, attempts,
                   prepared_payload, prepared_sha256",
    )
    .bind(&token)
    .bind(deadline_ms)
    .bind(candidate_id)
    .bind(owner_name)
    .bind(include_prepared)
    .bind(sampled_valkey_time_ms)
    .bind(sampled_valkey_time_ms)
    .fetch_optional(&mut *transaction)
    .await?;
    if row.is_none() {
        transaction.rollback().await?;
        return Ok(None);
    }
    let claim = if let Some(row) = row {
        let payload: Option<String> = row.try_get("prepared_payload")?;
        let hash: Option<String> = row.try_get("prepared_sha256")?;
        let prepared = match (payload, hash) {
            (None, None) => None,
            (Some(payload), Some(hash)) => Some(PreparedWitness::from_stored(payload, hash)?),
            _ => return Err(StoreError::InvalidWitness),
        };
        Some(Claim {
            id: row.try_get("id")?,
            run_id: run_id.clone(),
            account_id: row.try_get("account_id")?,
            workspace_id: row.try_get("workspace_id")?,
            source_payload: row.try_get("payload")?,
            attempts: row.try_get("attempts")?,
            token,
            deadline_ms,
            prepared,
            owner,
        })
    } else {
        None
    };
    transaction.commit().await?;
    Ok(claim)
}

/// Insert once under the unexpired claim CAS and return the durable witness.
/// An existing witness wins even if this caller generated different bytes;
/// callers must discard their candidate and use the returned bytes verbatim.
/// None means the claim can no longer authorize preparation/effects.
pub async fn persist_prepared(
    pool: &SqlitePool,
    claim: &Claim,
    sampled_valkey_time_ms: i64,
    candidate: &PreparedWitness,
) -> Result<Option<PreparedWitness>, StoreError> {
    Ok(
        persist_prepared_classified(pool, claim, sampled_valkey_time_ms, candidate)
            .await?
            .map(PersistedPrepared::into_witness),
    )
}

pub async fn persist_prepared_classified(
    pool: &SqlitePool,
    claim: &Claim,
    now: i64,
    candidate: &PreparedWitness,
) -> Result<Option<PersistedPrepared>, StoreError> {
    validate_time(now)?;
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    let inserted = sqlx::query(
        "UPDATE native_outbox SET prepared_payload = ?, prepared_sha256 = ?
         WHERE id = ? AND claim_token = ? AND claim_until_ms = ? AND claim_until_ms > ?
           AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL
           AND prepared_payload IS NULL AND prepared_sha256 IS NULL
           AND EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.outbox_id = native_outbox.id AND ro.owner = ?
           )
           AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
           AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)",
    )
    .bind(candidate.payload())
    .bind(candidate.sha256())
    .bind(claim.id)
    .bind(&claim.token)
    .bind(claim.deadline_ms)
    .bind(now)
    .bind(claim.owner.as_str())
    .execute(&mut *tx)
    .await?
    .rows_affected()
        == 1;
    let row = sqlx::query(
        "SELECT prepared_payload, prepared_sha256 FROM native_outbox
         WHERE id = ? AND claim_token = ? AND claim_until_ms = ? AND claim_until_ms > ?
           AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL
           AND EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.outbox_id = native_outbox.id AND ro.owner = ?
           )",
    )
    .bind(claim.id)
    .bind(&claim.token)
    .bind(claim.deadline_ms)
    .bind(now)
    .bind(claim.owner.as_str())
    .fetch_optional(&mut *tx)
    .await?;
    let stored = row
        .map(|r| {
            PreparedWitness::from_stored(
                r.try_get("prepared_payload")?,
                r.try_get("prepared_sha256")?,
            )
        })
        .transpose()?;
    tx.commit().await?;
    Ok(stored.map(|w| {
        if inserted {
            PersistedPrepared::Inserted(w)
        } else {
            PersistedPrepared::Existing(w)
        }
    }))
}

/// Read before claiming: includes live, unavailable and halted prepared rows.
/// Missing predecessor envelope is retained for unresolved native inspection.
#[derive(Clone, Debug)]
pub struct PendingPreparedSnapshot {
    pub id: i64,
    run_id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub source_payload: String,
    pub prepared: PreparedWitness,
    pub token: Option<String>,
    pub deadline_ms: Option<i64>,
    pub attempts: i64,
    pub had_unknown: bool,
    pub recovery_halt: Option<String>,
    owner: ClaimOwner,
}
impl PendingPreparedSnapshot {
    pub(crate) fn claim(&self) -> Result<Claim, StoreError> {
        Ok(Claim {
            id: self.id,
            run_id: self.run_id.clone(),
            account_id: self.account_id.clone(),
            workspace_id: self.workspace_id.clone(),
            source_payload: self.source_payload.clone(),
            attempts: self.attempts,
            token: self.token.clone().ok_or(StoreError::InvalidSnapshot)?,
            deadline_ms: self.deadline_ms.ok_or(StoreError::InvalidSnapshot)?,
            prepared: Some(self.prepared.clone()),
            owner: self.owner,
        })
    }
}

pub async fn pending_prepared(
    pool: &SqlitePool,
    limit: u32,
) -> Result<Vec<PendingPreparedSnapshot>, StoreError> {
    if limit != 33 {
        return Err(StoreError::InvalidSnapshot);
    }
    let rows = sqlx::query(
        "SELECT o.id, ro.run_id, ro.owner, o.account_id, o.workspace_id, o.payload,
                o.prepared_payload, o.prepared_sha256, o.claim_token, o.claim_until_ms,
                o.attempts, o.had_unknown, o.recovery_halt, o.outcome, o.completed_at
         FROM native_outbox o
         JOIN native_run_owners ro ON ro.outbox_id = o.id
         WHERE o.kind = 'schedule_run' AND ro.owner = 'legacy' AND (
             (outcome IS NULL AND (prepared_payload IS NOT NULL OR prepared_sha256 IS NOT NULL))
             OR (outcome IS NULL) <> (completed_at IS NULL)
             OR (prepared_payload IS NULL) <> (prepared_sha256 IS NULL)
             OR (outcome IN ('applied','skipped') AND prepared_payload IS NULL))
         ORDER BY o.id LIMIT ?",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    if rows.len() > 32 {
        return Err(StoreError::PendingOverflow);
    }
    rows.into_iter()
        .map(|r| {
            if r.try_get::<Option<String>, _>("outcome")?.is_some()
                || r.try_get::<Option<String>, _>("completed_at")?.is_some()
            {
                return Err(StoreError::InvalidSnapshot);
            }
            let payload: Option<String> = r.try_get("prepared_payload")?;
            let hash: Option<String> = r.try_get("prepared_sha256")?;
            let prepared = PreparedWitness::from_stored(
                payload.ok_or(StoreError::InvalidWitness)?,
                hash.ok_or(StoreError::InvalidWitness)?,
            )?;
            let unknown: i64 = r.try_get("had_unknown")?;
            if ![0, 1].contains(&unknown) {
                return Err(StoreError::InvalidSnapshot);
            }
            Ok(PendingPreparedSnapshot {
                id: r.try_get("id")?,
                run_id: r.try_get("run_id")?,
                account_id: r.try_get("account_id")?,
                workspace_id: r.try_get("workspace_id")?,
                source_payload: r.try_get("payload")?,
                prepared,
                token: r.try_get("claim_token")?,
                deadline_ms: r.try_get("claim_until_ms")?,
                attempts: r.try_get("attempts")?,
                had_unknown: unknown == 1,
                recovery_halt: r.try_get("recovery_halt")?,
                owner: ClaimOwner::Legacy,
            })
        })
        .collect()
}

pub async fn has_recovery_fence(pool: &SqlitePool) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar::<_,i64>(
        "SELECT EXISTS(SELECT 1 FROM native_recovery_blocks) OR EXISTS(SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)")
        .fetch_one(pool).await? != 0)
}

/// Reclaim only the exact inspected predecessor. Does not erase uncertainty.
/// Callers must separately possess read-only absence or positive receipt proof.
pub(crate) async fn reclaim_prepared(
    pool: &SqlitePool,
    old: &PendingPreparedSnapshot,
    now: i64,
) -> Result<Option<Claim>, StoreError> {
    validate_time(now)?;
    let old_claim = old.claim()?;
    let token = Uuid::new_v4().to_string();
    let deadline = now + CLAIM_WINDOW_MS;
    let row = sqlx::query(
        "UPDATE native_outbox SET claim_token = ?, claim_until_ms = ?, attempts = attempts + 1
         WHERE id = ? AND claim_token = ? AND claim_until_ms = ? AND claim_until_ms <= ?
           AND payload = ? AND account_id = ? AND workspace_id = ? AND prepared_sha256 = ? AND prepared_payload = ?
           AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL
           AND EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.outbox_id = native_outbox.id AND ro.owner = 'legacy'
           )
           AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
           AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)
         RETURNING attempts")
        .bind(&token).bind(deadline).bind(old.id).bind(&old_claim.token).bind(old_claim.deadline_ms).bind(now)
        .bind(&old.source_payload).bind(&old.account_id).bind(&old.workspace_id).bind(old.prepared.sha256()).bind(old.prepared.payload())
        .fetch_optional(pool).await?;
    row.map(|r| {
        Ok(Claim {
            token,
            deadline_ms: deadline,
            attempts: r.try_get("attempts")?,
            ..old_claim
        })
    })
    .transpose()
}

/// Transport uncertainty keeps outcome pending and forbids negative conclusions
/// within this claim, even across a process restart. Expiry permits a new claim.
pub async fn record_unknown(
    pool: &SqlitePool,
    claim: &Claim,
    sampled_valkey_time_ms: i64,
    diagnostic: &str,
) -> Result<CasResult, StoreError> {
    record_diagnostic(pool, claim, sampled_valkey_time_ms, diagnostic, false).await
}

/// A possibly partial Lua error/invariant failure is an offline-repair halt.
/// It must never be represented as a definite no-effect/blocked outcome.
pub async fn halt_recovery(
    pool: &SqlitePool,
    claim: &Claim,
    sampled_valkey_time_ms: i64,
    diagnostic: &str,
) -> Result<CasResult, StoreError> {
    record_diagnostic(pool, claim, sampled_valkey_time_ms, diagnostic, true).await
}

async fn record_diagnostic(
    pool: &SqlitePool,
    claim: &Claim,
    now_ms: i64,
    diagnostic: &str,
    halt: bool,
) -> Result<CasResult, StoreError> {
    validate_time(now_ms)?;
    let result = sqlx::query(
        "UPDATE native_outbox SET had_unknown = 1, last_error = ?,
             recovery_halt = CASE WHEN ? THEN ? ELSE recovery_halt END
         WHERE id = ? AND claim_token = ? AND claim_until_ms = ? AND claim_until_ms > ?
           AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL
           AND EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.outbox_id = native_outbox.id AND ro.owner = ?
           )",
    )
    .bind(diagnostic)
    .bind(halt)
    .bind(diagnostic)
    .bind(claim.id)
    .bind(&claim.token)
    .bind(claim.deadline_ms)
    .bind(now_ms)
    .bind(claim.owner.as_str())
    .execute(pool)
    .await?;
    Ok(CasResult::from_rows(result.rows_affected()))
}

/// Reconcile only under the current unexpired claim. The caller must verify the
/// effect receipt before passing AppliedReceipt/SkippedReceipt. A hash mismatch
/// cannot complete an outbox. KnownNoEffects is refused after any unknown call.
/// Status/run association updates for skipped/blocked belong to the coordinator;
/// this API never writes a user failure or deletes a function_runs row.
pub async fn record_outcome(
    pool: &SqlitePool,
    claim: &Claim,
    sampled_valkey_time_ms: i64,
    evidence: OutcomeEvidence<'_>,
) -> Result<CasResult, StoreError> {
    validate_time(sampled_valkey_time_ms)?;
    let (outcome, hash, reason) = match evidence {
        OutcomeEvidence::AppliedReceipt { prepared_sha256 } => {
            ("applied", Some(prepared_sha256), None)
        }
        OutcomeEvidence::SkippedReceipt { prepared_sha256 } => {
            ("skipped", Some(prepared_sha256), None)
        }
        OutcomeEvidence::KnownNoEffects { reason } => ("blocked", None, Some(reason)),
    };
    let mut connection = pool.acquire().await?;
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
    let result = sqlx::query(
        "UPDATE native_outbox SET outcome = ?,
             completed_at = strftime('%Y-%m-%d %H:%M:%f', ? / 1000.0, 'unixepoch'),
             last_error = ?
         WHERE id = ? AND claim_token = ? AND claim_until_ms = ? AND claim_until_ms > ?
           AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL
           AND EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.outbox_id = native_outbox.id AND ro.owner = ?
           )
           AND ((? = 'blocked' AND had_unknown = 0)
                OR (? <> 'blocked' AND prepared_payload IS NOT NULL AND prepared_sha256 = ?))",
    )
    .bind(outcome)
    .bind(sampled_valkey_time_ms)
    .bind(reason)
    .bind(claim.id)
    .bind(&claim.token)
    .bind(claim.deadline_ms)
    .bind(sampled_valkey_time_ms)
    .bind(claim.owner.as_str())
    .bind(outcome)
    .bind(outcome)
    .bind(hash)
    .execute(&mut *transaction)
    .await?;
    if result.rows_affected() == 1
        && let Some(reason) = reason
        && let Ok(source) =
            native_step_state::schedule::ScheduleSource::from_bytes(claim.source_payload.as_bytes())
    {
        let run = ulid_bytes(&source.identity().run_id)?;
        sqlx::query("UPDATE native_run_status SET blocked_reason = ?, updated_at = CURRENT_TIMESTAMP WHERE run_id = ? AND function_id = ?")
            .bind(reason).bind(run.as_slice()).bind(&source.identity().function_id).execute(&mut *transaction).await?;
    }
    transaction.commit().await?;
    Ok(CasResult::from_rows(result.rows_affected()))
}

/// Receipt projection and skipped association removal are one SQL transaction.
/// Applied receipts change only outbox outcome: progressed consumer state wins.
pub(crate) async fn reconcile_receipt(
    pool: &SqlitePool,
    claim: &Claim,
    now: i64,
    hash: &str,
    source: &native_step_state::schedule::ScheduleSource,
    skipped: bool,
) -> Result<CasResult, StoreError> {
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    let result = reconcile_receipt_in(&mut tx, claim, now, hash, source, skipped).await?;
    if result == CasResult::Written {
        tx.commit().await?;
    } else {
        tx.rollback().await?;
    }
    Ok(result)
}

/// Apply receipt state inside a caller-owned transaction. Direct scheduling
/// uses this form so `FunctionScheduled` history commits atomically with the
/// outbox completion CAS.
pub(crate) async fn reconcile_receipt_in(
    tx: &mut Transaction<'_, Sqlite>,
    claim: &Claim,
    now: i64,
    hash: &str,
    source: &native_step_state::schedule::ScheduleSource,
    skipped: bool,
) -> Result<CasResult, StoreError> {
    validate_time(now)?;
    let result = sqlx::query(
        "UPDATE native_outbox SET outcome = ?, completed_at = strftime('%Y-%m-%d %H:%M:%f', ? / 1000.0, 'unixepoch')
         WHERE id = ? AND claim_token = ? AND claim_until_ms = ? AND claim_until_ms > ?
           AND prepared_sha256 = ? AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL
           AND EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.outbox_id = native_outbox.id AND ro.owner = ?
           )
           AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
           AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)")
        .bind(if skipped { "skipped" } else { "applied" }).bind(now).bind(claim.id).bind(&claim.token)
        .bind(claim.deadline_ms).bind(now).bind(hash).bind(claim.owner.as_str()).execute(&mut **tx).await?;
    if result.rows_affected() != 1 {
        return Ok(CasResult::NotWritten);
    }
    if skipped {
        let run_id = ulid_bytes(&source.identity().run_id)?;
        let event_id = ulid_bytes(source.internal_event_id())?;
        let status = sqlx::query(
            "UPDATE native_run_status SET status = 'skipped', blocked_reason = NULL, updated_at = CURRENT_TIMESTAMP
             WHERE run_id = ? AND function_id = ? AND event_internal_id = ? AND status = 'queued'
               AND NOT EXISTS (SELECT 1 FROM function_finishes WHERE run_id = ?)")
            .bind(run_id.as_slice()).bind(&source.identity().function_id).bind(event_id.as_slice()).bind(run_id.as_slice())
            .execute(&mut **tx).await?;
        if status.rows_affected() != 1 {
            return Err(StoreError::InvalidSnapshot);
        }
        let deleted = sqlx::query(
            "DELETE FROM function_runs WHERE run_id = ? AND function_id = ? AND function_version = ? AND event_id = ? AND workspace_id = ?
               AND NOT EXISTS (SELECT 1 FROM function_finishes WHERE run_id = ?)")
            .bind(run_id.as_slice()).bind(&source.identity().function_id).bind(source.function().version)
            .bind(event_id.as_slice()).bind(&source.identity().env_id).bind(run_id.as_slice())
            .execute(&mut **tx).await?;
        if deleted.rows_affected() != 1 {
            return Err(StoreError::InvalidSnapshot);
        }
    }
    Ok(CasResult::Written)
}
fn ulid_bytes(text: &str) -> Result<[u8; 16], StoreError> {
    let alphabet = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    if text.len() != 26 || text.as_bytes()[0] > b'7' {
        return Err(StoreError::InvalidSnapshot);
    }
    let mut n = 0u128;
    for c in text.bytes() {
        let digit = alphabet
            .iter()
            .position(|v| *v == c)
            .ok_or(StoreError::InvalidSnapshot)?;
        n = n
            .checked_mul(32)
            .and_then(|v| v.checked_add(digit as u128))
            .ok_or(StoreError::InvalidSnapshot)?;
    }
    Ok(n.to_be_bytes())
}

/// Query a durable native resource fence. The native effect client checks its
/// run and shared queue before/after EVAL; SQL errors must fail closed upstream.
pub async fn is_blocked(pool: &SqlitePool, resource_key: &str) -> Result<bool, StoreError> {
    let blocked: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM native_recovery_blocks WHERE resource_key = ?)",
    )
    .bind(resource_key)
    .fetch_one(pool)
    .await?;
    Ok(blocked == 1)
}

/// Durably fence BOTH affected resources, including reports from stale owners.
/// No claim CAS is appropriate: a late partial-error report is still fatal.
/// First reasons win; errors roll back both inserts and propagate to the caller,
/// which must stop globally if persistence could not be confirmed.
pub async fn block_resources(
    pool: &SqlitePool,
    run_key: &str,
    shared_queue_key: &str,
    reason: &str,
) -> Result<(), StoreError> {
    let mut connection = pool.acquire().await?;
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
    for key in [run_key, shared_queue_key] {
        sqlx::query("INSERT INTO native_recovery_blocks (resource_key, reason) VALUES (?, ?) ON CONFLICT(resource_key) DO NOTHING")
            .bind(key).bind(reason).execute(&mut *transaction).await?;
    }
    transaction.commit().await?;
    Ok(())
}

impl ScheduleAuthorityRepository for SqliteScheduleStore {
    async fn claim_next_direct(
        &self,
        sampled_valkey_time_ms: i64,
    ) -> Result<Option<Claim>, StoreError> {
        crate::schedule_store::claim_next_direct(&self.pool, sampled_valkey_time_ms).await
    }

    async fn persist_prepared(
        &self,
        claim: &Claim,
        sampled_valkey_time_ms: i64,
        candidate: &PreparedWitness,
    ) -> Result<Option<PersistedPrepared>, StoreError> {
        persist_prepared_classified(&self.pool, claim, sampled_valkey_time_ms, candidate).await
    }

    async fn settle_receipt(
        &self,
        claim: &Claim,
        sampled_valkey_time_ms: i64,
        prepared_sha256: &str,
        source: &native_step_state::schedule::ScheduleSource,
        skipped: bool,
        history_fact: Option<&crate::history_store::HistoryFact>,
    ) -> Result<CasResult, StoreError> {
        validate_time(sampled_valkey_time_ms)?;
        if !skipped && history_fact.is_none() {
            return Err(StoreError::InvalidSnapshot);
        }
        let mut connection = self.pool.acquire().await?;
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
        let result = reconcile_receipt_in(
            &mut transaction,
            claim,
            sampled_valkey_time_ms,
            prepared_sha256,
            source,
            skipped,
        )
        .await?;
        if result == CasResult::Written {
            if !skipped {
                let fact = history_fact.ok_or(StoreError::InvalidSnapshot)?;
                let operation_key = format!("function-scheduled:{}", source.identity().run_id);
                crate::history_store::write_history_in(&mut transaction, &operation_key, fact)
                    .await
                    .map_err(|error| StoreError::History(error.to_string()))?;
            }
            transaction.commit().await?;
        } else {
            transaction.rollback().await?;
        }
        Ok(result)
    }

    async fn record_outcome(
        &self,
        claim: &Claim,
        sampled_valkey_time_ms: i64,
        evidence: OutcomeEvidence<'_>,
    ) -> Result<CasResult, StoreError> {
        crate::schedule_store::record_outcome(&self.pool, claim, sampled_valkey_time_ms, evidence)
            .await
    }

    async fn record_unknown(
        &self,
        claim: &Claim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<CasResult, StoreError> {
        crate::schedule_store::record_unknown(&self.pool, claim, sampled_valkey_time_ms, diagnostic)
            .await
    }

    async fn halt_recovery(
        &self,
        claim: &Claim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<CasResult, StoreError> {
        crate::schedule_store::halt_recovery(&self.pool, claim, sampled_valkey_time_ms, diagnostic)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::{
        SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous,
    };
    use std::{path::Path, time::Duration};
    use tempfile::TempDir;

    const NOW: i64 = 1_800_000_000_000;

    struct BoundScheduleSource<'a> {
        run_id: &'a str,
        function_id: &'a str,
        account_id: &'a str,
        workspace_id: &'a str,
        direct: bool,
        cancelled: bool,
    }

    async fn open(path: &Path) -> SqlitePool {
        SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Full)
                    .busy_timeout(Duration::from_secs(5)),
            )
            .await
            .unwrap()
    }

    async fn database() -> (TempDir, SqlitePool) {
        let dir = tempfile::tempdir().unwrap();
        let pool = open(&dir.path().join("recovery.sqlite")).await;
        crate::migrations::migrate(&pool).await.unwrap();
        (dir, pool)
    }

    async fn insert(pool: &SqlitePool, key: &str, due: i64) -> i64 {
        sqlx::query(
            "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload, available_at)
             VALUES ('account', 'workspace', ?, 'schedule_run', ?, strftime('%Y-%m-%d %H:%M:%f', ? / 1000.0, 'unixepoch'))",
        )
        .bind(key).bind(" {\"v\":1,\"unchanged\":true} \n").bind(due)
        .execute(pool).await.unwrap().last_insert_rowid()
    }

    async fn insert_bound_schedule(
        pool: &SqlitePool,
        run_id: &str,
        function_id: &str,
        due: i64,
        direct: bool,
        cancelled: bool,
    ) -> i64 {
        insert_bound_schedule_with_source_identity(
            pool,
            due,
            BoundScheduleSource {
                run_id,
                function_id,
                account_id: "account",
                workspace_id: "workspace",
                direct,
                cancelled,
            },
        )
        .await
    }

    async fn insert_bound_schedule_with_source_identity(
        pool: &SqlitePool,
        due: i64,
        source: BoundScheduleSource<'_>,
    ) -> i64 {
        let payload = serde_json::json!({
            "v": 1,
            "identity": {
                "runId": source.run_id,
                "functionId": source.function_id,
                "accountId": source.account_id,
                "envId": source.workspace_id
            }
        })
        .to_string();
        let id = sqlx::query(
            "INSERT INTO native_outbox
               (account_id, workspace_id, dedupe_key, kind, payload, available_at)
             VALUES ('account', 'workspace', ?, 'schedule_run', ?,
                     strftime('%Y-%m-%d %H:%M:%f', ? / 1000.0, 'unixepoch'))",
        )
        .bind(format!("schedule:{}", source.run_id))
        .bind(payload)
        .bind(due)
        .execute(pool)
        .await
        .unwrap()
        .last_insert_rowid();
        if source.direct {
            let rows =
                sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = ?")
                    .bind(id)
                    .execute(pool)
                    .await
                    .unwrap()
                    .rows_affected();
            assert_eq!(rows, 1);
        }
        if source.cancelled {
            sqlx::query(
                "INSERT INTO native_pauses
                   (run_id, step_id, function_id, account_id, event_name, trigger_event,
                    created_at_ms, expires_at_ms, state, cancel)
                 VALUES (?, 'cancel:0', ?, 'account', 'test/cancel', '{}',
                         ?, ?, 'consumed', 1)",
            )
            .bind(source.run_id)
            .bind(source.function_id)
            .bind(due)
            .bind(due + 60_000)
            .execute(pool)
            .await
            .unwrap();
        }
        id
    }

    async fn owner(pool: &SqlitePool, outbox_id: i64) -> String {
        sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE outbox_id = ?")
            .bind(outbox_id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    fn witness() -> PreparedWitness {
        PreparedWitness::new(" {\"v\":1,\"effect\":\"exact bytes\"} \n".to_owned())
    }

    // New owner API risk: equality cannot manufacture a second fresh send,
    // and an inspected predecessor must not reclaim after a competing CAS.
    #[tokio::test]
    async fn classified_insert_and_snapshot_takeover_never_erase_uncertainty() {
        let (dir, pool) = database().await;
        insert(&pool, "classified", NOW).await;
        let claim = claim_next(&pool, NOW).await.unwrap().unwrap();
        assert!(matches!(
            persist_prepared_classified(&pool, &claim, NOW, &witness())
                .await
                .unwrap(),
            Some(PersistedPrepared::Inserted(_))
        ));
        assert!(matches!(
            persist_prepared_classified(&pool, &claim, NOW, &witness())
                .await
                .unwrap(),
            Some(PersistedPrepared::Existing(_))
        ));
        record_unknown(&pool, &claim, NOW, "unconfirmed send")
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET available_at = '2100-01-01'")
            .execute(&pool)
            .await
            .unwrap();
        let old = pending_prepared(&pool, 33).await.unwrap().remove(0);
        assert!(old.had_unknown);
        assert_eq!(old.token.as_deref(), Some(claim.token.as_str()));
        assert_eq!(old.deadline_ms, Some(claim.deadline_ms));
        let other = open(&dir.path().join("recovery.sqlite")).await;
        let current = reclaim_prepared(&other, &old, claim.deadline_ms)
            .await
            .unwrap()
            .unwrap();
        assert!(
            reclaim_prepared(&pool, &old, claim.deadline_ms)
                .await
                .unwrap()
                .is_none()
        );
        assert!(pending_prepared(&pool, 33).await.unwrap()[0].had_unknown);
        assert_eq!(
            record_outcome(
                &pool,
                &current,
                claim.deadline_ms,
                OutcomeEvidence::KnownNoEffects {
                    reason: "absence is not negative outcome evidence"
                }
            )
            .await
            .unwrap(),
            CasResult::NotWritten
        );
        halt_recovery(&pool, &current, claim.deadline_ms, "partial")
            .await
            .unwrap();
        let halted = pending_prepared(&pool, 33).await.unwrap().remove(0);
        assert_eq!(halted.recovery_halt.as_deref(), Some("partial"));
        assert!(has_recovery_fence(&pool).await.unwrap());
        other.close().await;
        pool.close().await;
    }

    #[tokio::test]
    async fn independent_pools_fence_takeover_and_every_stale_writer() {
        let (dir, pool) = database().await;
        let other = open(&dir.path().join("recovery.sqlite")).await;
        let id = insert(&pool, "due", NOW).await;
        // The deprecated timestamp cannot withhold a v3 claim.
        sqlx::query("UPDATE native_outbox SET claim_until = '9999-12-31 23:59:59' WHERE id = ?")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        assert!(claim_next(&pool, NOW - 1).await.unwrap().is_none());
        let (a, b) = tokio::join!(claim_next(&pool, NOW), claim_next(&other, NOW));
        let claims: Vec<_> = [a.unwrap(), b.unwrap()].into_iter().flatten().collect();
        assert_eq!(claims.len(), 1);
        let old = &claims[0];
        assert_eq!(Uuid::parse_str(&old.token).unwrap().get_version_num(), 4);
        assert_eq!(old.attempts, 1);
        assert_eq!(old.deadline_ms, NOW + CLAIM_WINDOW_MS);
        assert!(
            claim_next(&other, old.deadline_ms - 1)
                .await
                .unwrap()
                .is_none()
        );
        let stored = persist_prepared(&pool, old, NOW, &witness())
            .await
            .unwrap()
            .unwrap();
        let current = claim_next(&other, old.deadline_ms).await.unwrap().unwrap();
        assert_ne!(old.token, current.token);
        assert_eq!(current.attempts, 2);
        assert_eq!(current.prepared, Some(stored.clone()));
        assert_eq!(current.source_payload, old.source_payload);
        // Even a stale caller-supplied clock cannot bypass the new token.
        assert!(
            persist_prepared(&pool, old, NOW, &PreparedWitness::new("different".into()))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            record_unknown(&pool, old, NOW, "late timeout")
                .await
                .unwrap(),
            CasResult::NotWritten
        );
        assert_eq!(
            halt_recovery(&pool, old, NOW, "late error").await.unwrap(),
            CasResult::NotWritten
        );
        assert_eq!(
            record_outcome(
                &pool,
                old,
                NOW,
                OutcomeEvidence::AppliedReceipt {
                    prepared_sha256: stored.sha256()
                }
            )
            .await
            .unwrap(),
            CasResult::NotWritten
        );
        assert_eq!(
            record_outcome(
                &other,
                &current,
                current.deadline_ms,
                OutcomeEvidence::AppliedReceipt {
                    prepared_sha256: stored.sha256()
                }
            )
            .await
            .unwrap(),
            CasResult::NotWritten
        );
        assert_eq!(
            record_outcome(
                &other,
                &current,
                old.deadline_ms,
                OutcomeEvidence::AppliedReceipt {
                    prepared_sha256: stored.sha256()
                }
            )
            .await
            .unwrap(),
            CasResult::Written
        );
        assert!(
            claim_next(&pool, current.deadline_ms)
                .await
                .unwrap()
                .is_none()
        );
        let attempts: i64 = sqlx::query_scalar("SELECT attempts FROM native_outbox WHERE id = ?")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(attempts, 2);
        other.close().await;
        pool.close().await;
    }

    #[tokio::test]
    async fn first_witness_and_terminal_outcome_survive_replacement_attempts() {
        let (_dir, pool) = database().await;
        let id = insert(&pool, "immutable", NOW).await;
        let claim = claim_next(&pool, NOW).await.unwrap().unwrap();
        let expected = witness();
        assert_eq!(
            persist_prepared(&pool, &claim, NOW, &expected)
                .await
                .unwrap(),
            Some(expected.clone())
        );
        assert_eq!(
            persist_prepared(&pool, &claim, NOW, &PreparedWitness::new("other".into()))
                .await
                .unwrap(),
            Some(expected.clone())
        );
        for sql in [
            "UPDATE native_outbox SET payload = '{}' WHERE id = ?",
            "UPDATE native_outbox SET prepared_payload = '{}' WHERE id = ?",
            "UPDATE native_outbox SET prepared_payload = NULL, prepared_sha256 = NULL WHERE id = ?",
        ] {
            assert!(
                sqlx::query(sql).bind(id).execute(&pool).await.is_err(),
                "{sql}"
            );
        }
        assert_eq!(
            record_outcome(
                &pool,
                &claim,
                NOW,
                OutcomeEvidence::AppliedReceipt {
                    prepared_sha256: &"0".repeat(64)
                }
            )
            .await
            .unwrap(),
            CasResult::NotWritten
        );
        assert_eq!(
            record_outcome(
                &pool,
                &claim,
                NOW,
                OutcomeEvidence::SkippedReceipt {
                    prepared_sha256: expected.sha256()
                }
            )
            .await
            .unwrap(),
            CasResult::Written
        );
        assert!(
            sqlx::query("UPDATE native_outbox SET outcome = 'applied' WHERE id = ?")
                .bind(id)
                .execute(&pool)
                .await
                .is_err()
        );
        assert!(
            sqlx::query("UPDATE native_outbox SET outcome = NULL WHERE id = ?")
                .bind(id)
                .execute(&pool)
                .await
                .is_err()
        );
        crate::migrations::migrate(&pool).await.unwrap();
        let state: (String, String, String) = sqlx::query_as(
            "SELECT payload, prepared_payload, outcome FROM native_outbox WHERE id = ?",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            state,
            (
                claim.source_payload,
                expected.payload().to_owned(),
                "skipped".into()
            )
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn unknown_survives_restart_refuses_negative_and_accepts_only_matching_receipts() {
        for skipped in [false, true] {
            let (dir, pool) = database().await;
            let id = insert(&pool, "unknown", NOW).await;
            let claim = claim_next(&pool, NOW).await.unwrap().unwrap();
            let prepared = persist_prepared(&pool, &claim, NOW, &witness())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                record_unknown(&pool, &claim, NOW, "reply lost")
                    .await
                    .unwrap(),
                CasResult::Written
            );
            pool.close().await;
            let reopened = open(&dir.path().join("recovery.sqlite")).await;
            crate::migrations::migrate(&reopened).await.unwrap();
            assert_eq!(
                record_outcome(
                    &reopened,
                    &claim,
                    NOW + 1,
                    OutcomeEvidence::KnownNoEffects {
                        reason: "later preflight refusal"
                    }
                )
                .await
                .unwrap(),
                CasResult::NotWritten
            );
            assert!(
                sqlx::query("UPDATE native_outbox SET had_unknown = 0 WHERE id = ?")
                    .bind(id)
                    .execute(&reopened)
                    .await
                    .is_err()
            );
            let state: (Option<String>, i64) =
                sqlx::query_as("SELECT outcome, had_unknown FROM native_outbox WHERE id = ?")
                    .bind(id)
                    .fetch_one(&reopened)
                    .await
                    .unwrap();
            assert_eq!(state, (None, 1));
            assert_eq!(
                record_outcome(
                    &reopened,
                    &claim,
                    NOW + 1,
                    OutcomeEvidence::AppliedReceipt {
                        prepared_sha256: &"0".repeat(64)
                    }
                )
                .await
                .unwrap(),
                CasResult::NotWritten
            );
            let evidence = if skipped {
                OutcomeEvidence::SkippedReceipt {
                    prepared_sha256: prepared.sha256(),
                }
            } else {
                OutcomeEvidence::AppliedReceipt {
                    prepared_sha256: prepared.sha256(),
                }
            };
            assert_eq!(
                record_outcome(&reopened, &claim, NOW + 1, evidence)
                    .await
                    .unwrap(),
                CasResult::Written
            );
            let state: (String, i64) =
                sqlx::query_as("SELECT outcome, had_unknown FROM native_outbox WHERE id = ?")
                    .bind(id)
                    .fetch_one(&reopened)
                    .await
                    .unwrap();
            assert_eq!(
                state,
                (if skipped { "skipped" } else { "applied" }.into(), 1)
            );
            reopened.close().await;
        }
    }

    #[tokio::test]
    async fn ordinary_unknown_can_expire_but_partial_effect_halt_survives_restart() {
        let (dir, pool) = database().await;
        let ordinary_id = insert(&pool, "ordinary", NOW).await;
        let ordinary = claim_next(&pool, NOW).await.unwrap().unwrap();
        record_unknown(&pool, &ordinary, NOW, "timeout")
            .await
            .unwrap();
        let replacement = claim_next(&pool, ordinary.deadline_ms)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replacement.id, ordinary_id);
        assert_eq!(
            record_outcome(
                &pool,
                &replacement,
                ordinary.deadline_ms,
                OutcomeEvidence::KnownNoEffects {
                    reason: "definite no effect in new claim"
                }
            )
            .await
            .unwrap(),
            CasResult::Written
        );
        let halted_id = insert(&pool, "partial", NOW).await;
        let halted = claim_next(&pool, NOW).await.unwrap().unwrap();
        persist_prepared(&pool, &halted, NOW, &witness())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            halt_recovery(
                &pool,
                &halted,
                NOW,
                "Lua error after possible partial writes"
            )
            .await
            .unwrap(),
            CasResult::Written
        );
        assert_eq!(
            record_outcome(
                &pool,
                &halted,
                NOW,
                OutcomeEvidence::KnownNoEffects {
                    reason: "must not hide uncertainty"
                }
            )
            .await
            .unwrap(),
            CasResult::NotWritten
        );
        pool.close().await;
        let reopened = open(&dir.path().join("recovery.sqlite")).await;
        crate::migrations::migrate(&reopened).await.unwrap();
        assert!(
            claim_next(&reopened, halted.deadline_ms + 1)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            sqlx::query(
                "UPDATE native_outbox SET recovery_halt = NULL, had_unknown = 0 WHERE id = ?"
            )
            .bind(halted_id)
            .execute(&reopened)
            .await
            .is_err()
        );
        assert!(
            sqlx::query(
                "UPDATE native_outbox SET claim_token = 'new-token', had_unknown = 0 WHERE id = ?"
            )
            .bind(halted_id)
            .execute(&reopened)
            .await
            .is_err()
        );
        let state: (Option<String>, Option<String>, i64, i64) = sqlx::query_as(
            "SELECT outcome, recovery_halt, had_unknown, attempts FROM native_outbox WHERE id = ?",
        )
        .bind(halted_id)
        .fetch_one(&reopened)
        .await
        .unwrap();
        assert_eq!(
            state,
            (
                None,
                Some("Lua error after possible partial writes".into()),
                1,
                1
            )
        );
        reopened.close().await;
    }

    #[tokio::test]
    async fn fresh_finalization_cannot_seal_malformed_evidence_or_mark_reconciled() {
        let (_dir, pool) = database().await;
        sqlx::query("INSERT INTO native_finalizations (run_id, payload) VALUES (zeroblob(16), 'terminal bytes')").execute(&pool).await.unwrap();
        // This is deliberately unsealed storage data, not a terminal execution
        // fixture. Valid seal/T4 ownership is tested by terminal_retention.
        for sql in [
            "UPDATE native_finalizations SET payload = 'different'",
            "UPDATE native_finalizations SET match_evidence = 'matching child identities'",
            "UPDATE native_finalizations SET reconciled_at = CURRENT_TIMESTAMP",
        ] {
            assert!(sqlx::query(sql).execute(&pool).await.is_err(), "{sql}");
        }
        let state: (String, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT payload, match_evidence, reconciled_at FROM native_finalizations",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(state, ("terminal bytes".into(), None, None));
        pool.close().await;
    }

    #[tokio::test]
    async fn stale_partial_error_blocks_both_resources_and_all_claims_after_restart() {
        let (dir, pool) = database().await;
        insert(&pool, "first", NOW).await;
        let stale = claim_next(&pool, NOW).await.unwrap().unwrap();
        let current = claim_next(&pool, stale.deadline_ms).await.unwrap().unwrap();
        insert(&pool, "unrelated", NOW).await;
        assert!(!is_blocked(&pool, "run-key").await.unwrap());
        block_resources(&pool, "run-key", "queue-key", "late partial error")
            .await
            .unwrap();
        assert!(is_blocked(&pool, "run-key").await.unwrap());
        assert!(is_blocked(&pool, "queue-key").await.unwrap());
        // A subsequent diagnostic cannot replace the original durable reason.
        block_resources(&pool, "run-key", "queue-key", "later diagnostic")
            .await
            .unwrap();
        assert!(
            sqlx::query("UPDATE native_recovery_blocks SET resource_key = 'other'")
                .execute(&pool)
                .await
                .is_err()
        );
        assert!(
            sqlx::query("DELETE FROM native_recovery_blocks")
                .execute(&pool)
                .await
                .is_err()
        );
        pool.close().await;
        let reopened = open(&dir.path().join("recovery.sqlite")).await;
        crate::migrations::migrate(&reopened).await.unwrap();
        assert!(
            claim_next(&reopened, current.deadline_ms)
                .await
                .unwrap()
                .is_none()
        );
        let blocks: Vec<(String, String)> = sqlx::query_as(
            "SELECT resource_key, reason FROM native_recovery_blocks ORDER BY resource_key",
        )
        .fetch_all(&reopened)
        .await
        .unwrap();
        assert_eq!(
            blocks,
            vec![
                ("queue-key".into(), "late partial error".into()),
                ("run-key".into(), "late partial error".into())
            ]
        );
        let counts: Vec<i64> = sqlx::query_scalar("SELECT attempts FROM native_outbox ORDER BY id")
            .fetch_all(&reopened)
            .await
            .unwrap();
        assert_eq!(counts, vec![2, 0]);
        reopened.close().await;
    }

    #[tokio::test]
    async fn resource_block_persistence_is_atomic_and_errors_propagate() {
        let (_dir, pool) = database().await;
        // The second insert violates the real table constraint; the first key
        // must roll back rather than falsely report a complete durable fence.
        assert!(
            block_resources(&pool, "valid-run-key", "", "partial error")
                .await
                .is_err()
        );
        assert!(!is_blocked(&pool, "valid-run-key").await.unwrap());
        block_resources(&pool, "valid-run-key", "valid-queue-key", "partial error")
            .await
            .unwrap();
        pool.close().await;
        assert!(
            block_resources(&pool, "another-run", "valid-queue-key", "partial error")
                .await
                .is_err()
        );
        assert!(is_blocked(&pool, "valid-queue-key").await.is_err());
    }

    #[tokio::test]
    async fn direct_claim_selects_owner_atomically_and_legacy_cannot_reclaim() {
        let (_dir, pool) = database().await;
        let id = insert(&pool, "direct-owner", NOW).await;

        let direct = claim_next_direct(&pool, NOW).await.unwrap().unwrap();
        assert_eq!(direct.id, id);
        assert_eq!(direct.attempts, 1);
        assert_eq!(owner(&pool, id).await, "direct");
        assert!(
            claim_next(&pool, direct.deadline_ms)
                .await
                .unwrap()
                .is_none()
        );

        let replay = claim_next_direct(&pool, direct.deadline_ms)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replay.id, id);
        assert_eq!(replay.attempts, 2);
        assert_eq!(owner(&pool, id).await, "direct");
    }

    #[tokio::test]
    async fn direct_cancel_batch_claims_only_exact_direct_cancels_with_a_fixed_bound() {
        let (_dir, pool) = database().await;
        let mut cancelled_ids = Vec::new();
        for _ in 0..(DIRECT_CANCEL_CLAIM_BATCH + 2) {
            let run_id = ulid::Ulid::new().to_string();
            let function_id = Uuid::new_v4().to_string();
            cancelled_ids
                .push(insert_bound_schedule(&pool, &run_id, &function_id, NOW, true, true).await);
        }
        let normal_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            true,
            false,
        )
        .await;
        let adopted_legacy_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            false,
            true,
        )
        .await;
        let attempted_legacy_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            false,
            true,
        )
        .await;
        sqlx::query("UPDATE native_outbox SET attempts = 1 WHERE id = ?")
            .bind(attempted_legacy_id)
            .execute(&pool)
            .await
            .unwrap();

        let mut claimed_ids = Vec::new();
        loop {
            let batch = claim_direct_cancelled_batch(&pool, NOW, DIRECT_CANCEL_CLAIM_BATCH)
                .await
                .unwrap();
            if batch.is_empty() {
                break;
            }
            assert_eq!(batch.len(), 1, "cancel admission stays bounded to one");
            assert!(batch.iter().all(|claim| claim.attempts == 1));
            claimed_ids.extend(batch.into_iter().map(|claim| claim.id));
        }
        assert_eq!(
            claimed_ids,
            [cancelled_ids.clone(), vec![adopted_legacy_id]].concat()
        );

        let normal = claim_next_direct(&pool, NOW).await.unwrap().unwrap();
        assert_eq!(normal.id, normal_id);
        assert_eq!(normal.attempts, 1);
        assert_eq!(owner(&pool, adopted_legacy_id).await, "direct");
        assert_eq!(owner(&pool, attempted_legacy_id).await, "legacy");
        let attempts: i64 = sqlx::query_scalar("SELECT attempts FROM native_outbox WHERE id = ?")
            .bind(attempted_legacy_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn direct_single_claim_ranks_ordinary_work_before_remaining_cancellations() {
        let (_dir, pool) = database().await;
        let first_cancel_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            true,
            true,
        )
        .await;
        let remaining_cancel_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            true,
            true,
        )
        .await;
        let ordinary_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW + 1_000,
            false,
            false,
        )
        .await;

        let batch = claim_direct_cancelled_batch(&pool, NOW + 5_000, 99)
            .await
            .unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].id, first_cancel_id);

        let ordinary = claim_next_direct(&pool, NOW + 5_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ordinary.id, ordinary_id);
        assert_eq!(owner(&pool, remaining_cancel_id).await, "direct");
        let remaining_attempts: i64 =
            sqlx::query_scalar("SELECT attempts FROM native_outbox WHERE id = ?")
                .bind(remaining_cancel_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(remaining_attempts, 0);
    }

    #[tokio::test]
    async fn direct_single_claim_requires_every_cancel_source_identity_field_to_match() {
        for mismatch in ["run", "function", "pause-account", "account", "workspace"] {
            let (_dir, pool) = database().await;
            let run_id = ulid::Ulid::new().to_string();
            let function_id = Uuid::new_v4().to_string();
            let mismatched_id = if mismatch == "account" || mismatch == "workspace" {
                insert_bound_schedule_with_source_identity(
                    &pool,
                    NOW,
                    BoundScheduleSource {
                        run_id: &run_id,
                        function_id: &function_id,
                        account_id: if mismatch == "account" {
                            "other-account"
                        } else {
                            "account"
                        },
                        workspace_id: if mismatch == "workspace" {
                            "other-workspace"
                        } else {
                            "workspace"
                        },
                        direct: true,
                        cancelled: true,
                    },
                )
                .await
            } else {
                let id = insert_bound_schedule(&pool, &run_id, &function_id, NOW, true, true).await;
                let (update, value) = match mismatch {
                    "run" => (
                        "UPDATE native_pauses SET run_id = ? WHERE run_id = ?",
                        "other-run",
                    ),
                    "function" => (
                        "UPDATE native_pauses SET function_id = ? WHERE run_id = ?",
                        "other-function",
                    ),
                    "pause-account" => (
                        "UPDATE native_pauses SET account_id = ? WHERE run_id = ?",
                        "other-account",
                    ),
                    _ => unreachable!(),
                };
                sqlx::query(update)
                    .bind(value)
                    .bind(&run_id)
                    .execute(&pool)
                    .await
                    .unwrap();
                id
            };
            let ordinary_id = insert_bound_schedule(
                &pool,
                &ulid::Ulid::new().to_string(),
                &Uuid::new_v4().to_string(),
                NOW + 1_000,
                true,
                false,
            )
            .await;

            let claim = claim_next_direct(&pool, NOW + 5_000)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(claim.id, mismatched_id, "{mismatch} mismatch is ordinary");
            assert_ne!(claim.id, ordinary_id);
        }
    }

    #[tokio::test]
    async fn direct_single_claim_preserves_owner_precedence_and_safe_legacy_adoption() {
        let (_dir, pool) = database().await;
        let direct_ordinary_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW + 1_000,
            true,
            false,
        )
        .await;
        let legacy_ordinary_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            false,
            false,
        )
        .await;
        let direct_cancel_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            true,
            true,
        )
        .await;
        let legacy_cancel_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            false,
            true,
        )
        .await;
        let attempted_legacy_id = insert_bound_schedule(
            &pool,
            &ulid::Ulid::new().to_string(),
            &Uuid::new_v4().to_string(),
            NOW,
            false,
            false,
        )
        .await;
        sqlx::query("UPDATE native_outbox SET attempts = 1 WHERE id = ?")
            .bind(attempted_legacy_id)
            .execute(&pool)
            .await
            .unwrap();

        let first = claim_next_direct(&pool, NOW + 5_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.id, direct_ordinary_id);
        let second = claim_next_direct(&pool, NOW + 5_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.id, legacy_ordinary_id);
        assert_eq!(owner(&pool, legacy_ordinary_id).await, "direct");
        let third = claim_next_direct(&pool, NOW + 5_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(third.id, direct_cancel_id);
        let fourth = claim_next_direct(&pool, NOW + 5_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fourth.id, legacy_cancel_id);
        assert_eq!(owner(&pool, legacy_cancel_id).await, "direct");
        assert!(
            claim_next_direct(&pool, NOW + 5_000)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(owner(&pool, attempted_legacy_id).await, "legacy");
        let attempts: i64 = sqlx::query_scalar("SELECT attempts FROM native_outbox WHERE id = ?")
            .bind(attempted_legacy_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn legacy_claim_prevents_later_direct_owner_takeover() {
        let (_dir, pool) = database().await;
        let id = insert(&pool, "legacy-owner", NOW).await;

        let legacy = claim_next(&pool, NOW).await.unwrap().unwrap();
        assert_eq!(legacy.id, id);
        assert_eq!(owner(&pool, id).await, "legacy");
        assert!(
            claim_next_direct(&pool, legacy.deadline_ms)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(owner(&pool, id).await, "legacy");

        let replay = claim_next(&pool, legacy.deadline_ms)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replay.id, id);
        assert_eq!(owner(&pool, id).await, "legacy");
    }

    #[tokio::test]
    async fn concurrent_direct_and_legacy_claims_have_exactly_one_owner() {
        let (dir, pool) = database().await;
        let id = insert(&pool, "owner-race", NOW).await;
        let other = open(&dir.path().join("recovery.sqlite")).await;

        let (legacy, direct) =
            tokio::join!(claim_next(&pool, NOW), claim_next_direct(&other, NOW),);
        let legacy = legacy.unwrap();
        let direct = direct.unwrap();
        assert_ne!(legacy.is_some(), direct.is_some());
        assert_eq!(
            owner(&pool, id).await,
            if direct.is_some() { "direct" } else { "legacy" }
        );
        let attempts: i64 = sqlx::query_scalar("SELECT attempts FROM native_outbox WHERE id = ?")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(attempts, 1);
    }
}
