//! Preparation boundary for the inactive schedule publisher. A returned witness
//! has already been persisted under the claim; this module performs no EVAL.
//! Effect dispatch, receipt verification and status reconciliation are separate
//! integration gates, so constructing this API never activates a worker.
use crate::schedule_store::{self, Claim, OutcomeEvidence, PreparedWitness};
use native_step_state::schedule::{
    PreparedScheduleV1, ScheduleClient, ScheduleSource, VersionedPreparedScheduleV1,
    VersionedScheduleSource,
};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::{future::Future, time::Duration};

#[path = "effect_dispatch.rs"]
pub mod effect_dispatch;

/// Direct-native outbox delivery is isolated from the inactive legacy effect
/// dispatcher. Constructing it does not activate a worker or change ownership.
#[path = "direct_schedule.rs"]
pub mod direct;

const SQL_DEADLINE: Duration = Duration::from_secs(2);
const VERSIONED_EVIDENCE_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub enum PrepareError {
    Store(schedule_store::StoreError),
    Dependency,
    SqlDeadline,
    Invariant,
}
impl std::fmt::Display for PrepareError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(_) => f.write_str("schedule SQL preparation failed"),
            Self::Dependency => f.write_str("schedule store time is unavailable"),
            Self::SqlDeadline => f.write_str("schedule SQL preparation deadline exceeded"),
            Self::Invariant => f.write_str("schedule witness/source invariant failed"),
        }
    }
}
impl std::error::Error for PrepareError {}

pub enum PrepareResult {
    Idle,
    /// The claim became stale before durable preparation. No effects authorized.
    LostClaim,
    /// Unsupported source is retained and blocked, with no effect attempt.
    UnsupportedSource,
    Ready(Box<PreparedDispatch>),
}

pub struct PreparedDispatch {
    claim: Claim,
    witness: PreparedScheduleV1,
    inserted: bool,
}
impl PreparedDispatch {
    pub(crate) fn into_parts(self) -> (Claim, PreparedScheduleV1, bool) {
        (self.claim, self.witness, self.inserted)
    }
    pub fn claim(&self) -> &Claim {
        &self.claim
    }
    pub fn witness(&self) -> &PreparedScheduleV1 {
        &self.witness
    }
}

/// A separate inactive result for the opt-in source codec. This type has no
/// adapter to `ScheduleClient::apply`, so callers cannot pass it through the
/// active legacy dispatcher accidentally.
pub enum VersionedPrepareResult {
    Idle,
    /// The claim expired or was replaced before its witness could be stored.
    LostClaim,
    /// The persisted source was not recognized by the version-aware codec.
    UnsupportedSource,
    Ready(Box<PreparedVersionedDispatch>),
}

pub struct PreparedVersionedDispatch {
    claim: Claim,
    witness: VersionedPreparedScheduleV1,
    inserted: bool,
}
impl PreparedVersionedDispatch {
    pub fn claim(&self) -> &Claim {
        &self.claim
    }
    pub fn witness(&self) -> &VersionedPreparedScheduleV1 {
        &self.witness
    }
    pub fn inserted(&self) -> bool {
        self.inserted
    }
}

/// Clock boundary used only by the inactive versioned preparation seam. Tests
/// can supply deterministic SQLite timestamps while production samples Valkey
/// immediately before claim and witness CAS operations.
pub(crate) trait VersionedPreparationClock {
    async fn sampled_valkey_time_ms(&mut self) -> Result<i64, PrepareError>;
}

impl VersionedPreparationClock for ScheduleClient {
    async fn sampled_valkey_time_ms(&mut self) -> Result<i64, PrepareError> {
        self.server_time_ms()
            .await
            .map_err(|_| PrepareError::Dependency)
    }
}

/// Opt-in sibling to `prepare_next`. It persists and validates the exact
/// versioned witness, but deliberately does not connect to any dispatch/apply
/// path. The active legacy preparation function remains unchanged.
pub async fn prepare_next_versioned(
    pool: &SqlitePool,
    client: &mut ScheduleClient,
) -> Result<VersionedPrepareResult, PrepareError> {
    let now = client
        .server_time_ms()
        .await
        .map_err(|_| PrepareError::Dependency)?;
    let claim = sql(schedule_store::claim_next(pool, now)).await?;
    let Some(claim) = claim else {
        return Ok(VersionedPrepareResult::Idle);
    };
    prepare_claim_versioned(pool, claim, client).await
}

/// Core of the dormant seam, also exercised with a deterministic clock by the
/// SQLite service tests. The database claim and witness CAS remain the only
/// authority for whether a ready witness can be returned.
pub(crate) async fn prepare_claim_versioned(
    pool: &SqlitePool,
    claim: Claim,
    clock: &mut impl VersionedPreparationClock,
) -> Result<VersionedPrepareResult, PrepareError> {
    let source = match VersionedScheduleSource::from_bytes(claim.source_payload.as_bytes()) {
        Ok(source) => source,
        Err(_) => {
            if claim.prepared.is_some() {
                halt_versioned_key(
                    pool,
                    clock,
                    &claim,
                    &format!("native-outbox:{}", claim.id),
                    "unsupported_prepared_schedule_source",
                )
                .await?;
                return Err(PrepareError::Invariant);
            }
            let now = clock.sampled_valkey_time_ms().await?;
            return match sql(schedule_store::record_outcome(
                pool,
                &claim,
                now,
                OutcomeEvidence::KnownNoEffects {
                    reason: "unsupported_schedule_source",
                },
            ))
            .await?
            {
                schedule_store::CasResult::Written => Ok(VersionedPrepareResult::UnsupportedSource),
                schedule_store::CasResult::NotWritten => Ok(VersionedPrepareResult::LostClaim),
            };
        }
    };

    let canonical = source.to_bytes().map_err(|_| PrepareError::Invariant)?;
    if canonical.as_slice() != claim.source_payload.as_bytes()
        || source.identity().run_id != claim.run_id
        || source.identity().account_id != claim.account_id
        || source.identity().env_id != claim.workspace_id
    {
        halt_versioned(
            pool,
            clock,
            &claim,
            &source,
            "schedule_source_binding_mismatch",
        )
        .await?;
        return Err(PrepareError::Invariant);
    }
    let source_hash = source
        .source_digest()
        .map_err(|_| PrepareError::Invariant)?;

    let (stored, inserted) = if let Some(prepared) = &claim.prepared {
        // A stored witness is authoritative. Never rematch or replace it when
        // a claim is retried, even if a fresh candidate would differ.
        (prepared.clone(), false)
    } else {
        let prepared_at_ms = clock.sampled_valkey_time_ms().await?;
        let candidate =
            native_step_state::schedule::prepare_source_versioned(&source, prepared_at_ms)
                .map_err(|_| PrepareError::Invariant)?;
        let candidate = PreparedWitness::new(
            String::from_utf8(candidate.as_bytes().to_vec())
                .map_err(|_| PrepareError::Invariant)?,
        );
        let persist_at_ms = clock.sampled_valkey_time_ms().await?;
        let Some(stored) = sql(schedule_store::persist_prepared_classified(
            pool,
            &claim,
            persist_at_ms,
            &candidate,
        ))
        .await?
        else {
            // A lost claim authorizes neither a returned witness nor an effect.
            return Ok(VersionedPrepareResult::LostClaim);
        };
        match stored {
            schedule_store::PersistedPrepared::Inserted(witness) => (witness, true),
            schedule_store::PersistedPrepared::Existing(witness) => (witness, false),
        }
    };

    let witness =
        PreparedScheduleV1::from_bytes_versioned(stored.payload().as_bytes(), stored.sha256());
    let witness = match witness {
        Ok(witness)
            if witness.source_digest() == source_hash
                && same_run_binding(witness.identity(), source.identity()) =>
        {
            witness
        }
        _ => {
            halt_versioned(
                pool,
                clock,
                &claim,
                &source,
                "schedule_witness_binding_mismatch",
            )
            .await?;
            return Err(PrepareError::Invariant);
        }
    };

    if is_versioned_internal(&claim.source_payload) {
        let loaded = tokio::time::timeout(VERSIONED_EVIDENCE_DEADLINE, async {
            let mut connection = pool.acquire().await.map_err(|_| PrepareError::Invariant)?;
            use sqlx::Connection;
            let mut tx = connection
                .begin()
                .await
                .map_err(|_| PrepareError::Invariant)?;
            crate::internal_source::load_source_versioned(&mut tx, &claim.source_payload, claim.id)
                .await
                .map_err(|_| PrepareError::Invariant)?;
            tx.rollback().await.map_err(|_| PrepareError::Invariant)
        })
        .await
        .map_err(|_| PrepareError::SqlDeadline)?;
        if let Err(error) = loaded {
            halt_versioned(
                pool,
                clock,
                &claim,
                &source,
                "versioned_internal_source_evidence_mismatch",
            )
            .await?;
            return Err(error);
        }
    }

    // Physical evidence loading may take long enough for a claim to expire.
    // Recheck the exact claim/deadline after all validation and before a ready
    // value escapes; the persisted witness remains the candidate authority.
    let confirm_now = clock.sampled_valkey_time_ms().await?;
    let Some(confirmed) = sql(schedule_store::persist_prepared_classified(
        pool,
        &claim,
        confirm_now,
        &stored,
    ))
    .await?
    else {
        return Ok(VersionedPrepareResult::LostClaim);
    };
    let confirmed = match confirmed {
        schedule_store::PersistedPrepared::Inserted(witness)
        | schedule_store::PersistedPrepared::Existing(witness) => witness,
    };
    if confirmed != stored {
        halt_versioned(
            pool,
            clock,
            &claim,
            &source,
            "schedule_witness_changed_during_preparation",
        )
        .await?;
        return Err(PrepareError::Invariant);
    }

    Ok(VersionedPrepareResult::Ready(Box::new(
        PreparedVersionedDispatch {
            claim,
            witness,
            inserted,
        },
    )))
}

fn same_run_binding(
    left: &native_step_state::RunIdentity,
    right: &native_step_state::RunIdentity,
) -> bool {
    left.run_id == right.run_id
        && left.account_id == right.account_id
        && left.env_id == right.env_id
        && left.function_id == right.function_id
        && left.app_id == right.app_id
}

fn is_versioned_internal(payload: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(payload)
        .ok()
        .and_then(|value| value.get("v").and_then(serde_json::Value::as_u64))
        .is_some_and(|version| matches!(version, 2 | 4))
}

async fn halt_versioned(
    pool: &SqlitePool,
    clock: &mut impl VersionedPreparationClock,
    claim: &Claim,
    source: &VersionedScheduleSource,
    reason: &str,
) -> Result<(), PrepareError> {
    let run_key = format!("{{estate:{0}}}:native:run:{0}", source.identity().run_id);
    halt_versioned_key(pool, clock, claim, &run_key, reason).await
}

async fn halt_versioned_key(
    pool: &SqlitePool,
    clock: &mut impl VersionedPreparationClock,
    claim: &Claim,
    run_key: &str,
    reason: &str,
) -> Result<(), PrepareError> {
    sql(schedule_store::block_resources(
        pool,
        run_key,
        "{queue}:queue:item",
        reason,
    ))
    .await?;
    let now = clock.sampled_valkey_time_ms().await?;
    let _ = sql(schedule_store::halt_recovery(pool, claim, now, reason)).await?;
    Ok(())
}

async fn sql<T>(
    operation: impl Future<Output = Result<T, schedule_store::StoreError>>,
) -> Result<T, PrepareError> {
    tokio::time::timeout(SQL_DEADLINE, operation)
        .await
        .map_err(|_| PrepareError::SqlDeadline)?
        .map_err(PrepareError::Store)
}

/// Samples Valkey time before the SQL claim and again before witness persistence.
/// No SQL transaction spans either network read. An interrupted SQL operation
/// may have committed, so callers must reload the durable claim/witness rather
/// than interpreting timeout as absence or sending their local candidate.
pub async fn prepare_next(
    pool: &SqlitePool,
    client: &mut ScheduleClient,
) -> Result<PrepareResult, PrepareError> {
    prepare_next_kind(pool, client, false).await
}

pub(crate) async fn prepare_fresh_next(
    pool: &SqlitePool,
    client: &mut ScheduleClient,
) -> Result<PrepareResult, PrepareError> {
    prepare_next_kind(pool, client, true).await
}

async fn prepare_next_kind(
    pool: &SqlitePool,
    client: &mut ScheduleClient,
    fresh_only: bool,
) -> Result<PrepareResult, PrepareError> {
    let now = client
        .server_time_ms()
        .await
        .map_err(|_| PrepareError::Dependency)?;
    let claim = if fresh_only {
        sql(schedule_store::claim_next_unprepared(pool, now)).await?
    } else {
        sql(schedule_store::claim_next(pool, now)).await?
    };
    let Some(claim) = claim else {
        return Ok(PrepareResult::Idle);
    };
    let source = match ScheduleSource::from_bytes(claim.source_payload.as_bytes()) {
        Ok(source) => source,
        Err(_) => {
            if claim.prepared.is_some() {
                // An unrecognized source with a prepared recipe may belong to
                // an earlier owner. Its effects are not a proven negative.
                halt_key(
                    pool,
                    client,
                    &claim,
                    &format!("native-outbox:{}", claim.id),
                    "unsupported_prepared_schedule_source",
                )
                .await?;
                return Err(PrepareError::Invariant);
            }
            let now = client
                .server_time_ms()
                .await
                .map_err(|_| PrepareError::Dependency)?;
            return match sql(schedule_store::record_outcome(
                pool,
                &claim,
                now,
                OutcomeEvidence::KnownNoEffects {
                    reason: "unsupported_schedule_source",
                },
            ))
            .await?
            {
                schedule_store::CasResult::Written => Ok(PrepareResult::UnsupportedSource),
                schedule_store::CasResult::NotWritten => Ok(PrepareResult::LostClaim),
            };
        }
    };
    if source.is_internal() {
        tokio::time::timeout(SQL_DEADLINE, async {
            let mut connection = pool.acquire().await.map_err(|_| PrepareError::Invariant)?;
            use sqlx::Connection;
            let mut tx = connection
                .begin()
                .await
                .map_err(|_| PrepareError::Invariant)?;
            crate::internal_source::load_source(&mut tx, &source, &claim.source_payload, claim.id)
                .await
                .map_err(|_| PrepareError::Invariant)?;
            tx.rollback().await.map_err(|_| PrepareError::Invariant)
        })
        .await
        .map_err(|_| PrepareError::SqlDeadline)??;
    }
    // Intake owns canonical source serialization and tenant identity. A valid
    // witness for some other source must never be charged to this outbox row.
    let canonical = source.to_bytes().map_err(|_| PrepareError::Invariant)?;
    let source_hash = format!("{:x}", Sha256::digest(&canonical));
    if canonical != claim.source_payload.as_bytes()
        || source.identity().run_id != claim.run_id
        || source.identity().account_id != claim.account_id
        || source.identity().env_id != claim.workspace_id
    {
        halt(
            pool,
            client,
            &claim,
            &source,
            "schedule_source_binding_mismatch",
        )
        .await?;
        return Err(PrepareError::Invariant);
    }
    let (stored, inserted) = if let Some(prepared) = &claim.prepared {
        (prepared.clone(), false)
    } else {
        let now = client
            .server_time_ms()
            .await
            .map_err(|_| PrepareError::Dependency)?;
        let candidate = native_step_state::schedule::prepare_source(&source, now)
            .map_err(|_| PrepareError::Invariant)?;
        let candidate = PreparedWitness::new(
            String::from_utf8(candidate.as_bytes().to_vec())
                .map_err(|_| PrepareError::Invariant)?,
        );
        let now = client
            .server_time_ms()
            .await
            .map_err(|_| PrepareError::Dependency)?;
        let Some(stored) = sql(schedule_store::persist_prepared_classified(
            pool, &claim, now, &candidate,
        ))
        .await?
        else {
            return Ok(PrepareResult::LostClaim);
        };
        match stored {
            schedule_store::PersistedPrepared::Inserted(w) => (w, true),
            schedule_store::PersistedPrepared::Existing(w) => (w, false),
        }
    };
    let witness = PreparedScheduleV1::from_bytes(stored.payload().as_bytes(), stored.sha256());
    match witness {
        Ok(witness) if witness.source_digest() == source_hash => {
            Ok(PrepareResult::Ready(Box::new(PreparedDispatch {
                claim,
                witness,
                inserted,
            })))
        }
        _ => {
            halt(
                pool,
                client,
                &claim,
                &source,
                "schedule_witness_binding_mismatch",
            )
            .await?;
            Err(PrepareError::Invariant)
        }
    }
}

async fn halt(
    pool: &SqlitePool,
    client: &mut ScheduleClient,
    claim: &Claim,
    source: &ScheduleSource,
    reason: &str,
) -> Result<(), PrepareError> {
    let run_key = format!("{{estate:{0}}}:native:run:{0}", source.identity().run_id);
    halt_key(pool, client, claim, &run_key, reason).await
}

async fn halt_key(
    pool: &SqlitePool,
    client: &mut ScheduleClient,
    claim: &Claim,
    run_key: &str,
    reason: &str,
) -> Result<(), PrepareError> {
    // Global blocks do not depend on the claim still being live. The error must
    // remain fatal if persistence is not confirmed; activation must not restart
    // automatically after an unconfirmed blocking-policy write.
    sql(schedule_store::block_resources(
        pool,
        run_key,
        "{queue}:queue:item",
        reason,
    ))
    .await?;
    let now = client
        .server_time_ms()
        .await
        .map_err(|_| PrepareError::Dependency)?;
    let _ = sql(schedule_store::halt_recovery(pool, claim, now, reason)).await?;
    Ok(())
}
