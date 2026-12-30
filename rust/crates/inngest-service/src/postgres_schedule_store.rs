//! PostgreSQL durable schedule authority.
//!
//! This adapter is contract-tested but not selected by service startup. The
//! direct consumer remains on SQLite until run-state, pause, queue, and
//! terminal projection have PostgreSQL implementations too.

use sha2::{Digest, Sha256};
use sqlx::{Row, postgres::PgPool};

use crate::schedule_authority::{
    PersistedScheduleWitness, PreparedWitness, ScheduleAuthorityRepository, ScheduleCasResult,
    ScheduleClaim, ScheduleClaimOwner, ScheduleOutcomeEvidence, ScheduleStoreError,
};

type ScheduleRecoveryIndexRow = (String, String, bool, bool, bool, String, i16, i16);

const MIGRATION_VERSION: i64 = 1;
const MIGRATION_SQL: &str =
    include_str!("../postgres_migrations/000003_native_schedule_authority.sql");
const CLAIM_WINDOW_MS: i64 = 30_000;
const MAX_TIME_MS: i64 = 253_402_300_799_999;

#[derive(Clone, Debug)]
pub(crate) struct PostgresScheduleStore {
    pool: PgPool,
}

impl PostgresScheduleStore {
    pub(crate) fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn has_recovery_fence(&self) -> Result<bool, ScheduleStoreError> {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM native_recovery_blocks)
                 OR EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(ScheduleStoreError::Postgres)?;
        Ok(blocked)
    }

    /// Add the immutable recovery fence after the checksummed event/run
    /// extension. The two migrations retain independent checksums and ledgers.
    pub(crate) async fn migrate(&self) -> Result<(), String> {
        crate::postgres_event_run_store::migrate(&self.pool).await?;
        let mut transaction =
            self.pool.begin().await.map_err(|error| {
                format!("could not begin PostgreSQL schedule migration: {error}")
            })?;
        sqlx::query("SELECT pg_advisory_xact_lock(1229866567, 1313423694)")
            .execute(&mut *transaction)
            .await
            .map_err(|error| format!("could not lock PostgreSQL schedule migration: {error}"))?;
        let dependencies_ready: bool = sqlx::query_scalar(
            "SELECT to_regclass('native_outbox') IS NOT NULL
                 AND to_regclass('native_run_status') IS NOT NULL
                 AND to_regclass('native_run_owners') IS NOT NULL",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| format!("could not inspect schedule migration prerequisites: {error}"))?;
        if !dependencies_ready {
            return Err(
                "PostgreSQL event/run migration must run before schedule authority migration"
                    .to_owned(),
            );
        }

        let ledger_exists: bool = sqlx::query_scalar(
            "SELECT to_regclass('inngest_rust_schedule_migrations') IS NOT NULL",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| format!("could not inspect schedule migration ledger: {error}"))?;
        if !ledger_exists {
            let artifacts: bool = sqlx::query_scalar(
                "SELECT to_regclass('native_recovery_blocks') IS NOT NULL
                     OR EXISTS (
                         SELECT 1 FROM pg_proc p
                         JOIN pg_namespace n ON n.oid = p.pronamespace
                         WHERE n.nspname = current_schema()
                           AND p.proname = 'native_recovery_blocks_guard'
                     )",
            )
            .fetch_one(&mut *transaction)
            .await
            .map_err(|error| format!("could not inspect schedule migration artifacts: {error}"))?;
            if artifacts {
                return Err(
                    "unversioned PostgreSQL schedule authority exists; refusing to adopt it"
                        .to_owned(),
                );
            }
            sqlx::raw_sql(
                "CREATE TABLE inngest_rust_schedule_migrations (
                    version BIGINT PRIMARY KEY,
                    checksum BYTEA NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )",
            )
            .execute(&mut *transaction)
            .await
            .map_err(|error| format!("could not create schedule migration ledger: {error}"))?;
        }

        let migrations: Vec<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT version, checksum FROM inngest_rust_schedule_migrations ORDER BY version",
        )
        .fetch_all(&mut *transaction)
        .await
        .map_err(|error| format!("could not read schedule migration ledger: {error}"))?;
        if migrations
            .iter()
            .any(|(version, _)| *version > MIGRATION_VERSION)
            || migrations
                .iter()
                .any(|(version, _)| *version != MIGRATION_VERSION)
        {
            return Err("PostgreSQL schedule migration ledger is not contiguous".to_owned());
        }
        let checksum = Sha256::digest(MIGRATION_SQL.as_bytes()).to_vec();
        match migrations.as_slice() {
            [] => {
                sqlx::raw_sql(sqlx::AssertSqlSafe(MIGRATION_SQL))
                    .execute(&mut *transaction)
                    .await
                    .map_err(|error| {
                        format!("PostgreSQL schedule authority migration failed: {error}")
                    })?;
                sqlx::query(
                    "INSERT INTO inngest_rust_schedule_migrations(version, checksum)
                     VALUES ($1, $2)",
                )
                .bind(MIGRATION_VERSION)
                .bind(checksum)
                .execute(&mut *transaction)
                .await
                .map_err(|error| format!("could not record schedule migration: {error}"))?;
            }
            [(version, stored)] if *version == MIGRATION_VERSION && *stored == checksum => {}
            [(version, _)] if *version == MIGRATION_VERSION => {
                return Err("PostgreSQL schedule migration checksum changed".to_owned());
            }
            _ => return Err("PostgreSQL schedule migration ledger is incomplete".to_owned()),
        }
        validate_schema(&mut transaction).await?;
        transaction
            .commit()
            .await
            .map_err(|error| format!("could not commit schedule migration: {error}"))
    }

    pub(crate) async fn claim_next_direct(
        &self,
        sampled_valkey_time_ms: i64,
    ) -> Result<Option<ScheduleClaim>, ScheduleStoreError> {
        let deadline_ms = validate_time(sampled_valkey_time_ms)?;
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        let candidate: Option<(i64, String, String)> = sqlx::query_as(
            "SELECT outbox.id, owner.run_id, owner.owner
             FROM native_outbox AS outbox
             JOIN native_run_owners AS owner ON owner.outbox_id = outbox.id
             WHERE outbox.kind = 'schedule_run'
               AND outbox.outcome IS NULL AND outbox.completed_at IS NULL
               AND outbox.recovery_halt IS NULL
               AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
               AND NOT EXISTS (
                   SELECT 1 FROM native_outbox halted WHERE halted.recovery_halt IS NOT NULL
               )
               AND outbox.available_at <=
                   TIMESTAMP 'epoch' + ($1::double precision * INTERVAL '1 millisecond')
               AND (outbox.claim_until_ms IS NULL OR outbox.claim_until_ms <= $1)
               AND (owner.owner = 'direct' OR
                    (owner.owner = 'legacy' AND outbox.attempts = 0
                     AND outbox.claim_token IS NULL AND outbox.claim_until_ms IS NULL
                     AND outbox.prepared_payload IS NULL AND outbox.prepared_sha256 IS NULL))
             ORDER BY CASE WHEN owner.owner = 'direct' THEN 0 ELSE 1 END,
                      outbox.available_at, outbox.id
             LIMIT 1 FOR UPDATE OF outbox, owner SKIP LOCKED",
        )
        .bind(sampled_valkey_time_ms)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(ScheduleStoreError::Postgres)?;
        let Some((id, run_id, owner_name)) = candidate else {
            transaction
                .commit()
                .await
                .map_err(ScheduleStoreError::Postgres)?;
            return Ok(None);
        };

        if owner_name == "legacy" {
            let adopted = sqlx::query(
                "UPDATE native_run_owners SET owner = 'direct'
                 WHERE outbox_id = $1 AND run_id = $2 AND owner = 'legacy'
                   AND EXISTS (
                       SELECT 1 FROM native_outbox outbox
                       WHERE outbox.id = native_run_owners.outbox_id
                         AND outbox.kind = 'schedule_run' AND outbox.outcome IS NULL
                         AND outbox.completed_at IS NULL AND outbox.attempts = 0
                         AND outbox.claim_token IS NULL AND outbox.claim_until_ms IS NULL
                         AND outbox.prepared_payload IS NULL AND outbox.prepared_sha256 IS NULL
                         AND outbox.recovery_halt IS NULL
                   )",
            )
            .bind(id)
            .bind(&run_id)
            .execute(&mut *transaction)
            .await
            .map_err(ScheduleStoreError::Postgres)?
            .rows_affected();
            if adopted != 1 {
                transaction
                    .rollback()
                    .await
                    .map_err(ScheduleStoreError::Postgres)?;
                return Ok(None);
            }
        }

        let token = uuid::Uuid::new_v4().to_string();
        let row = sqlx::query(
            "UPDATE native_outbox
             SET claim_token = $1, claim_until_ms = $2, attempts = attempts + 1,
                 had_unknown = CASE WHEN prepared_payload IS NULL THEN 0 ELSE had_unknown END
             WHERE id = $3 AND kind = 'schedule_run'
               AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL
               AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
               AND NOT EXISTS (
                   SELECT 1 FROM native_outbox halted WHERE halted.recovery_halt IS NOT NULL
               )
               AND available_at <=
                   TIMESTAMP 'epoch' + ($4::double precision * INTERVAL '1 millisecond')
               AND (claim_until_ms IS NULL OR claim_until_ms <= $4)
               AND EXISTS (
                   SELECT 1 FROM native_run_owners owner
                   WHERE owner.outbox_id = native_outbox.id
                     AND owner.run_id = $5 AND owner.owner = 'direct'
               )
             RETURNING id, account_id, workspace_id, payload, attempts::bigint AS attempts,
                       prepared_payload, prepared_sha256",
        )
        .bind(&token)
        .bind(deadline_ms)
        .bind(id)
        .bind(sampled_valkey_time_ms)
        .bind(&run_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(ScheduleStoreError::Postgres)?;
        let Some(row) = row else {
            transaction
                .rollback()
                .await
                .map_err(ScheduleStoreError::Postgres)?;
            return Ok(None);
        };
        let claim = ScheduleClaim {
            id: row.try_get("id").map_err(ScheduleStoreError::Postgres)?,
            run_id,
            account_id: row
                .try_get("account_id")
                .map_err(ScheduleStoreError::Postgres)?,
            workspace_id: row
                .try_get("workspace_id")
                .map_err(ScheduleStoreError::Postgres)?,
            source_payload: row
                .try_get("payload")
                .map_err(ScheduleStoreError::Postgres)?,
            attempts: row
                .try_get("attempts")
                .map_err(ScheduleStoreError::Postgres)?,
            token,
            deadline_ms,
            prepared: from_stored_witness(
                row.try_get("prepared_payload")
                    .map_err(ScheduleStoreError::Postgres)?,
                row.try_get("prepared_sha256")
                    .map_err(ScheduleStoreError::Postgres)?,
            )?,
            owner: ScheduleClaimOwner::Direct,
        };
        transaction
            .commit()
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        Ok(Some(claim))
    }

    pub(crate) async fn persist_prepared(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        candidate: &PreparedWitness,
    ) -> Result<Option<PersistedScheduleWitness>, ScheduleStoreError> {
        let _ = validate_time(sampled_valkey_time_ms)?;
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        let inserted = sqlx::query(
            "UPDATE native_outbox SET prepared_payload = $1, prepared_sha256 = $2
             WHERE id = $3 AND claim_token = $4 AND claim_until_ms = $5 AND claim_until_ms > $6
               AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL
               AND prepared_payload IS NULL AND prepared_sha256 IS NULL
               AND EXISTS (
                   SELECT 1 FROM native_run_owners owner
                   WHERE owner.outbox_id = native_outbox.id
                     AND owner.owner = 'direct' AND owner.run_id = $7
               )
               AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
               AND NOT EXISTS (
                   SELECT 1 FROM native_outbox halted WHERE halted.recovery_halt IS NOT NULL
               )",
        )
        .bind(candidate.payload())
        .bind(candidate.sha256())
        .bind(claim.id)
        .bind(&claim.token)
        .bind(claim.deadline_ms)
        .bind(sampled_valkey_time_ms)
        .bind(&claim.run_id)
        .execute(&mut *transaction)
        .await
        .map_err(ScheduleStoreError::Postgres)?
        .rows_affected()
            == 1;
        let row = sqlx::query(
            "SELECT prepared_payload, prepared_sha256 FROM native_outbox
             WHERE id = $1 AND claim_token = $2 AND claim_until_ms = $3
               AND claim_until_ms > $4 AND outcome IS NULL AND completed_at IS NULL
               AND recovery_halt IS NULL
               AND EXISTS (
                   SELECT 1 FROM native_run_owners owner
                   WHERE owner.outbox_id = native_outbox.id
                     AND owner.owner = 'direct' AND owner.run_id = $5
               )",
        )
        .bind(claim.id)
        .bind(&claim.token)
        .bind(claim.deadline_ms)
        .bind(sampled_valkey_time_ms)
        .bind(&claim.run_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(ScheduleStoreError::Postgres)?;
        let stored = row
            .map(|row| {
                PreparedWitness::from_stored(
                    row.try_get("prepared_payload")
                        .map_err(ScheduleStoreError::Postgres)?,
                    row.try_get("prepared_sha256")
                        .map_err(ScheduleStoreError::Postgres)?,
                )
            })
            .transpose()?;
        transaction
            .commit()
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        Ok(stored.map(|witness| {
            if inserted {
                PersistedScheduleWitness::Inserted(witness)
            } else {
                PersistedScheduleWitness::Existing(witness)
            }
        }))
    }

    pub(crate) async fn settle_receipt(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        prepared_sha256: &str,
        source: &native_step_state::schedule::ScheduleSource,
        skipped: bool,
        history_fact: Option<&crate::history_store::HistoryFact>,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        let _ = validate_time(sampled_valkey_time_ms)?;
        if !skipped && history_fact.is_none() {
            return Err(ScheduleStoreError::InvalidSnapshot);
        }
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        let rows = sqlx::query(
            "UPDATE native_outbox
             SET outcome = $1,
                 completed_at = TIMESTAMP 'epoch'
                     + ($2::double precision * INTERVAL '1 millisecond')
             WHERE id = $3 AND claim_token = $4 AND claim_until_ms = $5 AND claim_until_ms > $2
               AND prepared_sha256 = $6 AND outcome IS NULL AND completed_at IS NULL
               AND recovery_halt IS NULL
               AND EXISTS (
                   SELECT 1 FROM native_run_owners owner
                   WHERE owner.outbox_id = native_outbox.id
                     AND owner.owner = 'direct' AND owner.run_id = $7
               )
               AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
               AND NOT EXISTS (
                   SELECT 1 FROM native_outbox halted WHERE halted.recovery_halt IS NOT NULL
               )",
        )
        .bind(if skipped { "skipped" } else { "applied" })
        .bind(sampled_valkey_time_ms)
        .bind(claim.id)
        .bind(&claim.token)
        .bind(claim.deadline_ms)
        .bind(prepared_sha256)
        .bind(&claim.run_id)
        .execute(&mut *transaction)
        .await
        .map_err(ScheduleStoreError::Postgres)?
        .rows_affected();
        if rows != 1 {
            transaction
                .rollback()
                .await
                .map_err(ScheduleStoreError::Postgres)?;
            return Ok(ScheduleCasResult::NotWritten);
        }
        if skipped {
            let run_id = parse_ulid(&source.identity().run_id)?;
            let event_id = parse_ulid(source.internal_event_id())?;
            let changed = sqlx::query::<sqlx::Postgres>(
                "UPDATE native_run_status
                 SET status = 'skipped', blocked_reason = NULL, updated_at = CURRENT_TIMESTAMP
                 WHERE run_id = $1 AND function_id = $2 AND event_internal_id = $3
                   AND status = 'queued'
                   AND NOT EXISTS (SELECT 1 FROM function_finishes WHERE run_id = $1)",
            )
            .bind(run_id.as_slice())
            .bind(&source.identity().function_id)
            .bind(event_id.as_slice())
            .execute(&mut *transaction)
            .await
            .map_err(ScheduleStoreError::Postgres)?
            .rows_affected();
            if changed != 1 {
                return Err(ScheduleStoreError::InvalidSnapshot);
            }
            let workspace_id = uuid::Uuid::parse_str(&source.identity().env_id)
                .map_err(|_| ScheduleStoreError::InvalidSnapshot)?;
            let deleted = sqlx::query::<sqlx::Postgres>(
                "DELETE FROM function_runs
                 WHERE run_id = $1 AND function_id = $2 AND function_version = $3
                   AND event_id = $4 AND workspace_id = $5
                   AND NOT EXISTS (SELECT 1 FROM function_finishes WHERE run_id = $1)",
            )
            .bind(run_id.as_slice())
            .bind(&source.identity().function_id)
            .bind(i64::from(source.function().version))
            .bind(event_id.as_slice())
            .bind(workspace_id)
            .execute(&mut *transaction)
            .await
            .map_err(ScheduleStoreError::Postgres)?
            .rows_affected();
            if deleted != 1 {
                return Err(ScheduleStoreError::InvalidSnapshot);
            }
        } else if let Some(fact) = history_fact {
            use crate::history_store::HistoryTerminalRepository;
            let operation_key = format!("function-scheduled:{}", source.identity().run_id);
            crate::postgres_history::PostgresHistoryTerminalRepository
                .write_history(&mut transaction, &operation_key, fact)
                .await
                .map_err(|error| ScheduleStoreError::History(error.to_string()))?;
        }
        transaction
            .commit()
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        Ok(ScheduleCasResult::Written)
    }

    pub(crate) async fn record_outcome(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        evidence: ScheduleOutcomeEvidence<'_>,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        let _ = validate_time(sampled_valkey_time_ms)?;
        let (outcome, hash, reason) = match evidence {
            ScheduleOutcomeEvidence::AppliedReceipt { prepared_sha256 } => {
                ("applied", Some(prepared_sha256), None)
            }
            ScheduleOutcomeEvidence::SkippedReceipt { prepared_sha256 } => {
                ("skipped", Some(prepared_sha256), None)
            }
            ScheduleOutcomeEvidence::KnownNoEffects { reason } => ("blocked", None, Some(reason)),
        };
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        let rows = sqlx::query(
            "UPDATE native_outbox SET outcome = $1,
                 completed_at = TIMESTAMP 'epoch'
                     + ($2::double precision * INTERVAL '1 millisecond'),
                 last_error = $3
             WHERE id = $4 AND claim_token = $5 AND claim_until_ms = $6
               AND claim_until_ms > $2 AND outcome IS NULL AND completed_at IS NULL
               AND recovery_halt IS NULL
               AND EXISTS (
                   SELECT 1 FROM native_run_owners owner
                   WHERE owner.outbox_id = native_outbox.id
                     AND owner.owner = $7 AND owner.run_id = $8
               )
               AND (($1 = 'blocked' AND had_unknown = 0)
                    OR ($1 <> 'blocked' AND prepared_payload IS NOT NULL
                        AND prepared_sha256 = $9))",
        )
        .bind(outcome)
        .bind(sampled_valkey_time_ms)
        .bind(reason)
        .bind(claim.id)
        .bind(&claim.token)
        .bind(claim.deadline_ms)
        .bind(owner_text(claim.owner))
        .bind(&claim.run_id)
        .bind(hash)
        .execute(&mut *transaction)
        .await
        .map_err(ScheduleStoreError::Postgres)?
        .rows_affected();
        if rows == 1
            && let Some(reason) = reason
            && let Ok(source) = native_step_state::schedule::ScheduleSource::from_bytes(
                claim.source_payload.as_bytes(),
            )
        {
            let run_id = parse_ulid(&source.identity().run_id)?;
            sqlx::query(
                "UPDATE native_run_status
                 SET blocked_reason = $1, updated_at = CURRENT_TIMESTAMP
                 WHERE run_id = $2 AND function_id = $3",
            )
            .bind(reason)
            .bind(run_id.as_slice())
            .bind(&source.identity().function_id)
            .execute(&mut *transaction)
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        }
        transaction
            .commit()
            .await
            .map_err(ScheduleStoreError::Postgres)?;
        Ok(ScheduleCasResult::from_rows(rows))
    }

    pub(crate) async fn record_unknown(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        self.record_diagnostic(claim, sampled_valkey_time_ms, diagnostic, false)
            .await
    }

    pub(crate) async fn halt_recovery(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        self.record_diagnostic(claim, sampled_valkey_time_ms, diagnostic, true)
            .await
    }

    async fn record_diagnostic(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
        halt: bool,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        let _ = validate_time(sampled_valkey_time_ms)?;
        let rows = sqlx::query(
            "UPDATE native_outbox SET had_unknown = 1, last_error = $1,
                 recovery_halt = CASE WHEN $2 THEN $1 ELSE recovery_halt END
             WHERE id = $3 AND claim_token = $4 AND claim_until_ms = $5
               AND claim_until_ms > $6 AND outcome IS NULL AND completed_at IS NULL
               AND recovery_halt IS NULL
               AND EXISTS (
                   SELECT 1 FROM native_run_owners owner
                   WHERE owner.outbox_id = native_outbox.id
                     AND owner.owner = $7 AND owner.run_id = $8
               )",
        )
        .bind(diagnostic)
        .bind(halt)
        .bind(claim.id)
        .bind(&claim.token)
        .bind(claim.deadline_ms)
        .bind(sampled_valkey_time_ms)
        .bind(owner_text(claim.owner))
        .bind(&claim.run_id)
        .execute(&self.pool)
        .await
        .map_err(ScheduleStoreError::Postgres)?
        .rows_affected();
        Ok(ScheduleCasResult::from_rows(rows))
    }
}

impl ScheduleAuthorityRepository for PostgresScheduleStore {
    async fn claim_next_direct(
        &self,
        sampled_valkey_time_ms: i64,
    ) -> Result<Option<ScheduleClaim>, ScheduleStoreError> {
        PostgresScheduleStore::claim_next_direct(self, sampled_valkey_time_ms).await
    }

    async fn persist_prepared(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        candidate: &PreparedWitness,
    ) -> Result<Option<PersistedScheduleWitness>, ScheduleStoreError> {
        PostgresScheduleStore::persist_prepared(self, claim, sampled_valkey_time_ms, candidate)
            .await
    }

    async fn settle_receipt(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        prepared_sha256: &str,
        source: &native_step_state::schedule::ScheduleSource,
        skipped: bool,
        history_fact: Option<&crate::history_store::HistoryFact>,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        PostgresScheduleStore::settle_receipt(
            self,
            claim,
            sampled_valkey_time_ms,
            prepared_sha256,
            source,
            skipped,
            history_fact,
        )
        .await
    }

    async fn record_outcome(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        evidence: ScheduleOutcomeEvidence<'_>,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        PostgresScheduleStore::record_outcome(self, claim, sampled_valkey_time_ms, evidence).await
    }

    async fn record_unknown(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        PostgresScheduleStore::record_unknown(self, claim, sampled_valkey_time_ms, diagnostic).await
    }

    async fn halt_recovery(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        PostgresScheduleStore::halt_recovery(self, claim, sampled_valkey_time_ms, diagnostic).await
    }
}

async fn validate_schema(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), String> {
    let columns: Vec<(String, String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT column_name, data_type, is_nullable, is_identity, column_default
         FROM information_schema.columns
         WHERE table_schema = current_schema() AND table_name = 'native_recovery_blocks'
         ORDER BY ordinal_position",
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|error| format!("could not validate schedule block columns: {error}"))?;
    let expected_columns = vec![
        (
            "resource_key".into(),
            "text".into(),
            "NO".into(),
            "NO".into(),
            None,
        ),
        (
            "reason".into(),
            "text".into(),
            "NO".into(),
            "NO".into(),
            None,
        ),
        (
            "created_at".into(),
            "timestamp without time zone".into(),
            "NO".into(),
            "NO".into(),
            Some("CURRENT_TIMESTAMP".into()),
        ),
    ];
    if columns != expected_columns {
        return Err("PostgreSQL schedule recovery block column drift".to_owned());
    }

    let constraints: Vec<(String, String, String, bool, bool, bool)> = sqlx::query_as(
        "SELECT constraint_row.conname, constraint_row.contype::text,
                pg_get_constraintdef(constraint_row.oid), constraint_row.condeferrable,
                constraint_row.condeferred, constraint_row.convalidated
         FROM pg_constraint constraint_row
         JOIN pg_class relation ON relation.oid = constraint_row.conrelid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         WHERE namespace.nspname = current_schema()
           AND relation.relname = 'native_recovery_blocks'
         ORDER BY constraint_row.conname",
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|error| format!("could not validate schedule block constraints: {error}"))?;
    let expected_constraints = [
        (
            "native_recovery_blocks_pkey",
            "p",
            "PRIMARY KEY (resource_key)",
        ),
        (
            "native_recovery_blocks_resource_key_check",
            "c",
            "CHECK ((length(resource_key) > 0))",
        ),
    ];
    let constraints_match = constraints.len() == expected_constraints.len()
        && constraints.iter().all(
            |(name, kind, definition, deferrable, deferred, validated)| {
                !deferrable
                    && !deferred
                    && *validated
                    && expected_constraints.iter().any(
                        |(expected_name, expected_kind, expected_def)| {
                            name == expected_name
                                && kind == expected_kind
                                && normalize_definition(definition)
                                    == normalize_definition(expected_def)
                        },
                    )
            },
        );
    if !constraints_match {
        return Err("PostgreSQL schedule recovery block constraint drift".to_owned());
    }

    validate_schedule_block_triggers(transaction).await
}

async fn validate_schedule_block_triggers(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), String> {
    let indexes: Vec<ScheduleRecoveryIndexRow> = sqlx::query_as(
        "SELECT index_class.relname, access_method.amname, index_info.indisunique,
                index_info.indisvalid, index_info.indisready,
                pg_get_indexdef(index_info.indexrelid, 1, TRUE),
                index_info.indnkeyatts, index_info.indnatts
         FROM pg_index index_info
         JOIN pg_class index_class ON index_class.oid = index_info.indexrelid
         JOIN pg_am access_method ON access_method.oid = index_class.relam
         JOIN pg_namespace namespace ON namespace.oid = index_class.relnamespace
         JOIN pg_class table_class ON table_class.oid = index_info.indrelid
         WHERE namespace.nspname = current_schema()
           AND table_class.relname = 'native_recovery_blocks'
         ORDER BY index_class.relname",
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|error| format!("could not validate schedule block indexes: {error}"))?;
    let index_ok = indexes.len() == 1
        && indexes.iter().any(
            |(name, method, unique, valid, ready, key, key_count, total_count)| {
                name == "native_recovery_blocks_pkey"
                    && method == "btree"
                    && *unique
                    && *valid
                    && *ready
                    && normalize_definition(key) == "resource_key"
                    && *key_count == 1
                    && *total_count == 1
            },
        );

    let triggers: Vec<(String, String, i16, String)> = sqlx::query_as(
        "SELECT trigger.tgname, trigger.tgenabled::text, trigger.tgtype, procedure.proname
         FROM pg_trigger trigger
         JOIN pg_class relation ON relation.oid = trigger.tgrelid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         JOIN pg_proc procedure ON procedure.oid = trigger.tgfoid
         WHERE namespace.nspname = current_schema()
           AND relation.relname = 'native_recovery_blocks'
           AND NOT trigger.tgisinternal
         ORDER BY trigger.tgname",
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|error| format!("could not validate schedule block triggers: {error}"))?;
    let triggers_ok = triggers.len() == 2
        && [
            ("native_recovery_blocks_immutable", 19),
            ("native_recovery_blocks_no_delete", 11),
        ]
        .iter()
        .all(|(expected_name, expected_type)| {
            triggers
                .iter()
                .any(|(name, enabled, trigger_type, function)| {
                    name == expected_name
                        && enabled == "O"
                        && trigger_type == expected_type
                        && function == "native_recovery_blocks_guard"
                })
        });
    let function: Option<(String, String, String, bool, String)> = sqlx::query_as(
        "SELECT language.lanname, pg_get_function_result(procedure.oid), procedure.prosrc,
                procedure.prosecdef, procedure.provolatile::text
         FROM pg_proc procedure
         JOIN pg_namespace namespace ON namespace.oid = procedure.pronamespace
         JOIN pg_language language ON language.oid = procedure.prolang
         WHERE namespace.nspname = current_schema()
           AND procedure.proname = 'native_recovery_blocks_guard'
           AND procedure.pronargs = 0",
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|error| format!("could not validate schedule block trigger function: {error}"))?;
    let expected_body = migration_function_body("native_recovery_blocks_guard")
        .ok_or_else(|| "schedule recovery function is missing from migration bytes".to_owned())?;
    let function_ok =
        function
            .as_ref()
            .is_some_and(|(language, result, body, security_definer, volatility)| {
                language == "plpgsql"
                    && result == "trigger"
                    && body.trim() == expected_body.trim()
                    && !security_definer
                    && volatility == "v"
            });
    if !index_ok || !triggers_ok || !function_ok {
        return Err(format!(
            "PostgreSQL schedule recovery block drift (indexes={}, triggers={}, function={})",
            indexes.len(),
            triggers.len(),
            function.is_some(),
        ));
    }
    Ok(())
}

fn migration_function_body(name: &str) -> Option<&'static str> {
    let marker = format!("CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$");
    let start = MIGRATION_SQL.find(&marker)? + marker.len();
    let body = &MIGRATION_SQL[start..];
    let end = body.find("$$;")?;
    Some(&body[..end])
}

fn normalize_definition(definition: &str) -> String {
    let mut normalized = String::with_capacity(definition.len());
    let mut characters = definition.chars().peekable();
    let mut in_string = false;
    while let Some(character) = characters.next() {
        if character == '\'' {
            normalized.push(character);
            if in_string && characters.peek() == Some(&'\'') {
                if let Some(escaped_quote) = characters.next() {
                    normalized.push(escaped_quote);
                }
            } else {
                in_string = !in_string;
            }
        } else if character.is_ascii_whitespace() && !in_string {
            continue;
        } else if in_string {
            normalized.push(character);
        } else {
            normalized.extend(character.to_lowercase());
        }
    }
    normalized
}

fn validate_time(sampled_valkey_time_ms: i64) -> Result<i64, ScheduleStoreError> {
    if !(0..=MAX_TIME_MS - CLAIM_WINDOW_MS).contains(&sampled_valkey_time_ms) {
        return Err(ScheduleStoreError::InvalidTime);
    }
    sampled_valkey_time_ms
        .checked_add(CLAIM_WINDOW_MS)
        .ok_or(ScheduleStoreError::InvalidTime)
}

fn from_stored_witness(
    payload: Option<String>,
    sha256: Option<String>,
) -> Result<Option<PreparedWitness>, ScheduleStoreError> {
    match (payload, sha256) {
        (None, None) => Ok(None),
        (Some(payload), Some(sha256)) => PreparedWitness::from_stored(payload, sha256).map(Some),
        _ => Err(ScheduleStoreError::InvalidWitness),
    }
}

fn owner_text(owner: ScheduleClaimOwner) -> &'static str {
    match owner {
        ScheduleClaimOwner::Legacy => "legacy",
        ScheduleClaimOwner::Direct => "direct",
    }
}

fn parse_ulid(value: &str) -> Result<[u8; 16], ScheduleStoreError> {
    ulid::Ulid::from_string(value)
        .map(|id| id.to_bytes())
        .map_err(|_| ScheduleStoreError::InvalidSnapshot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event_run_store::{EventRunSchedulingRepository, ScheduledRunRow},
        history_store::{HistoryFact, HistoryTerminalRepository, HistoryType},
        postgres_event_run_store::PostgresEventRunRepository,
        postgres_history::PostgresHistoryTerminalRepository,
    };
    use native_step_state::{run_state::Identifier, schedule::ScheduleSource};
    use sqlx::{Acquire, postgres::PgPoolOptions};
    use std::{env, time::Duration};

    async fn database(uri: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(6)
            .acquire_timeout(Duration::from_secs(5))
            .connect(uri)
            .await
            .unwrap()
    }

    async fn seed_schedule(pool: &PgPool) -> ScheduledRunRow {
        let (event, reservation, run) = crate::event_run_store::tests::fixture();
        let repository = PostgresEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        repository
            .insert_event(&mut transaction, &event)
            .await
            .unwrap();
        assert!(
            repository
                .reserve_function_event(&mut transaction, &reservation)
                .await
                .unwrap()
        );
        repository
            .persist_scheduled_run(&mut transaction, &run)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        run
    }

    fn source_for(run: &ScheduledRunRow) -> ScheduleSource {
        ScheduleSource::from_bytes(run.source_payload.as_bytes()).unwrap()
    }

    fn due_at(run: &ScheduledRunRow) -> i64 {
        source_for(run).scheduled_at_ms() + 1_000
    }

    fn scheduled_history(source: &ScheduleSource) -> HistoryFact {
        let identity = source.identity();
        let identifier = Identifier {
            run_id: identity.run_id.clone(),
            function_id: identity.function_id.clone(),
            function_version: i64::from(source.function().version),
            event_id: source.internal_event_id().to_owned(),
            account_id: identity.account_id.clone(),
            env_id: identity.env_id.clone(),
            app_id: identity.app_id.clone(),
            ..Identifier::default()
        };
        crate::history_store::fact_from_source_item(
            source,
            &identifier,
            0,
            None,
            HistoryType::FunctionScheduled,
        )
        .unwrap()
    }

    async fn require_pg17(pool: &PgPool) {
        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(pool)
            .await
            .unwrap();
        assert!(
            (170_000..180_000).contains(&version),
            "native schedule tests require PostgreSQL 17, got {version}"
        );
    }

    #[tokio::test]
    async fn postgres_schedule_authority_is_additive_atomic_ordered_and_replay_safe() {
        let Some(fresh_uri) = env::var("RUST_SCHEDULE_TEST_FRESH_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL schedule contract; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let Some(go_uri) = env::var("RUST_SCHEDULE_TEST_GO_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL schedule contract; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };

        for (uri, go_seeded) in [(fresh_uri, false), (go_uri, true)] {
            let pool = database(&uri).await;
            require_pg17(&pool).await;
            let store = PostgresScheduleStore::new(pool.clone());
            let (migration, replay) = tokio::join!(store.migrate(), store.migrate());
            migration.unwrap();
            replay.unwrap();
            crate::postgres_history::migrate(&pool).await.unwrap();
            let checksum: Vec<u8> = sqlx::query_scalar(
                "SELECT checksum FROM inngest_rust_schedule_migrations WHERE version = $1",
            )
            .bind(MIGRATION_VERSION)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(checksum, Sha256::digest(MIGRATION_SQL.as_bytes()).to_vec());
            if go_seeded {
                let preserved: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*)::bigint FROM events WHERE event_id = 'go-seeded-event'",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(
                    preserved, 1,
                    "Go-created event must survive Rust migrations"
                );
            }

            let first_run = seed_schedule(&pool).await;
            let first_due = due_at(&first_run);
            let first = store.claim_next_direct(first_due).await.unwrap().unwrap();
            assert_eq!(
                first.run_id,
                ulid::Ulid::from_bytes(first_run.run_id).to_string()
            );
            assert_eq!(first.owner, ScheduleClaimOwner::Direct);
            assert_eq!(first.attempts, 1);

            let second_run = seed_schedule(&pool).await;
            sqlx::query(
                "UPDATE native_outbox SET available_at = TIMESTAMP 'epoch' WHERE dedupe_key = $1",
            )
            .bind(format!(
                "schedule:{}",
                ulid::Ulid::from_bytes(second_run.run_id)
            ))
            .execute(&pool)
            .await
            .unwrap();

            let candidate = PreparedWitness::new("{\"prepared\":\"canonical\"}".to_owned());
            let inserted = store
                .persist_prepared(&first, first_due, &candidate)
                .await
                .unwrap()
                .unwrap();
            let stored = match inserted {
                PersistedScheduleWitness::Inserted(witness) => witness,
                PersistedScheduleWitness::Existing(_) => panic!("first witness must insert"),
            };
            let replacement = PreparedWitness::new("{\"prepared\":\"different\"}".to_owned());
            let existing = store
                .persist_prepared(&first, first_due + 1, &replacement)
                .await
                .unwrap()
                .unwrap();
            match existing {
                PersistedScheduleWitness::Existing(witness) => assert_eq!(witness, stored),
                PersistedScheduleWitness::Inserted(_) => panic!("persisted witness changed"),
            }
            assert_eq!(
                store
                    .record_unknown(&first, first_due + 2, "reply lost")
                    .await
                    .unwrap(),
                ScheduleCasResult::Written
            );
            assert_eq!(
                store
                    .record_outcome(
                        &first,
                        first_due + 3,
                        ScheduleOutcomeEvidence::KnownNoEffects {
                            reason: "should not settle after unknown"
                        }
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::NotWritten
            );

            let recovered = store
                .claim_next_direct(first.deadline_ms)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(recovered.run_id, first.run_id);
            assert_eq!(recovered.attempts, 2);
            assert_ne!(recovered.token, first.token);
            assert!(
                store
                    .persist_prepared(&first, first.deadline_ms, &replacement)
                    .await
                    .unwrap()
                    .is_none()
            );

            let first_source = source_for(&first_run);
            let correct_history = scheduled_history(&first_source);
            let mut conflicting_history = correct_history.clone();
            conflicting_history
                .idempotency_key
                .push_str("-conflicting-replay");
            let operation_key = format!("function-scheduled:{}", recovered.run_id);
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            PostgresHistoryTerminalRepository
                .write_history(&mut transaction, &operation_key, &conflicting_history)
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            drop(connection);

            let history_error = store
                .settle_receipt(
                    &recovered,
                    first.deadline_ms + 1,
                    stored.sha256(),
                    &first_source,
                    false,
                    Some(&correct_history),
                )
                .await
                .unwrap_err();
            assert!(matches!(history_error, ScheduleStoreError::History(_)));
            let still_pending: (Option<String>, Option<String>) = sqlx::query_as(
                "SELECT outcome, completed_at::text FROM native_outbox WHERE id = $1",
            )
            .bind(recovered.id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                still_pending,
                (None, None),
                "history conflict rolls receipt back"
            );
            sqlx::query("DELETE FROM history WHERE operation_key = $1")
                .bind(&operation_key)
                .execute(&pool)
                .await
                .unwrap();

            assert_eq!(
                store
                    .settle_receipt(
                        &recovered,
                        first.deadline_ms + 2,
                        stored.sha256(),
                        &first_source,
                        false,
                        Some(&correct_history)
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::Written
            );
            assert_eq!(
                store
                    .settle_receipt(
                        &recovered,
                        first.deadline_ms + 3,
                        stored.sha256(),
                        &first_source,
                        false,
                        Some(&correct_history)
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::NotWritten
            );
            let exact_history_count: i64 =
                sqlx::query_scalar("SELECT COUNT(*)::bigint FROM history WHERE operation_key = $1")
                    .bind(&operation_key)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(exact_history_count, 1);

            let blocked_claim = store
                .claim_next_direct(first.deadline_ms + 4)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                blocked_claim.run_id,
                ulid::Ulid::from_bytes(second_run.run_id).to_string()
            );
            assert_eq!(
                store
                    .record_outcome(
                        &blocked_claim,
                        first.deadline_ms + 5,
                        ScheduleOutcomeEvidence::KnownNoEffects {
                            reason: "unsupported source",
                        },
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::Written
            );

            let race_left_run = seed_schedule(&pool).await;
            let race_right_run = seed_schedule(&pool).await;
            let race_now = (first.deadline_ms + 6)
                .max(due_at(&race_left_run))
                .max(due_at(&race_right_run));
            let (left, right) = tokio::join!(
                store.claim_next_direct(race_now),
                store.claim_next_direct(race_now),
            );
            let left = left.unwrap().unwrap();
            let right = right.unwrap().unwrap();
            assert_ne!(left.id, right.id, "SKIP LOCKED claims each row once");
            let mut claimed_runs = vec![left.run_id.clone(), right.run_id.clone()];
            claimed_runs.sort();
            let mut expected_runs = vec![
                ulid::Ulid::from_bytes(race_left_run.run_id).to_string(),
                ulid::Ulid::from_bytes(race_right_run.run_id).to_string(),
            ];
            expected_runs.sort();
            assert_eq!(claimed_runs, expected_runs);

            let race_witness = PreparedWitness::new("{\"prepared\":\"race\"}".to_owned());
            let stored_race_witness = store
                .persist_prepared(&left, race_now, &race_witness)
                .await
                .unwrap()
                .unwrap()
                .into_witness();
            assert_eq!(
                store
                    .record_outcome(
                        &left,
                        race_now + 1,
                        ScheduleOutcomeEvidence::AppliedReceipt {
                            prepared_sha256: "wrong-hash",
                        },
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::NotWritten
            );
            assert_eq!(
                store
                    .record_outcome(
                        &left,
                        race_now + 2,
                        ScheduleOutcomeEvidence::AppliedReceipt {
                            prepared_sha256: stored_race_witness.sha256(),
                        },
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::Written
            );
            assert_eq!(
                store
                    .record_outcome(
                        &right,
                        race_now + 2,
                        ScheduleOutcomeEvidence::KnownNoEffects {
                            reason: "no effects",
                        },
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::Written
            );

            let skipped_run = seed_schedule(&pool).await;
            let skipped_now = race_now.max(due_at(&skipped_run));
            let skipped_claim = store.claim_next_direct(skipped_now).await.unwrap().unwrap();
            assert_eq!(
                skipped_claim.run_id,
                ulid::Ulid::from_bytes(skipped_run.run_id).to_string()
            );
            let skipped_source = source_for(&skipped_run);
            let skipped_witness = PreparedWitness::new("{\"prepared\":\"skipped\"}".to_owned());
            let stored_skipped_witness = store
                .persist_prepared(&skipped_claim, skipped_now, &skipped_witness)
                .await
                .unwrap()
                .unwrap()
                .into_witness();
            assert_eq!(
                store
                    .settle_receipt(
                        &skipped_claim,
                        skipped_now + 1,
                        stored_skipped_witness.sha256(),
                        &skipped_source,
                        true,
                        None,
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::Written
            );
            let skipped_status: String =
                sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id = $1")
                    .bind(parse_ulid(&skipped_claim.run_id).unwrap().as_slice())
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            let skipped_function_run_count: i64 =
                sqlx::query_scalar("SELECT COUNT(*)::bigint FROM function_runs WHERE run_id = $1")
                    .bind(parse_ulid(&skipped_claim.run_id).unwrap().as_slice())
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(skipped_status, "skipped");
            assert_eq!(skipped_function_run_count, 0);
            assert_eq!(
                store
                    .settle_receipt(
                        &skipped_claim,
                        skipped_now + 2,
                        stored_skipped_witness.sha256(),
                        &skipped_source,
                        true,
                        None,
                    )
                    .await
                    .unwrap(),
                ScheduleCasResult::NotWritten
            );

            let halted_run = seed_schedule(&pool).await;
            let halted_now = race_now.max(due_at(&halted_run));
            let halted_claim = store.claim_next_direct(halted_now).await.unwrap().unwrap();
            assert_eq!(
                store
                    .halt_recovery(&halted_claim, halted_now + 1, "partial effect")
                    .await
                    .unwrap(),
                ScheduleCasResult::Written
            );
            assert!(store.has_recovery_fence().await.unwrap());
            assert!(
                store
                    .claim_next_direct(halted_claim.deadline_ms)
                    .await
                    .unwrap()
                    .is_none()
            );

            sqlx::query("ALTER TABLE native_recovery_blocks DROP CONSTRAINT native_recovery_blocks_resource_key_check")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("ALTER TABLE native_recovery_blocks ADD CONSTRAINT native_recovery_blocks_resource_key_check CHECK (length(resource_key) >= 0)")
                .execute(&pool)
                .await
                .unwrap();
            assert!(
                store
                    .migrate()
                    .await
                    .unwrap_err()
                    .contains("schedule recovery block constraint drift")
            );
        }
    }
}
