//! Service-owned composition of the native schedule authority adapters.
//!
//! This type covers only durable schedule claims/witnesses/outcomes. The
//! direct worker does not select PostgreSQL until terminal projection,
//! cancellation, pause, and all other SQL paths use the same PostgreSQL pool.

use crate::schedule_authority::{
    PersistedScheduleWitness, PreparedWitness, ScheduleAuthorityRepository, ScheduleCasResult,
    ScheduleClaim, ScheduleOutcomeEvidence, ScheduleStoreError, SqliteScheduleStore,
};
use native_step_state::schedule::ScheduleSource;
use sqlx::SqlitePool;

#[derive(Clone, Debug)]
pub(crate) enum DirectScheduleAuthority {
    Sqlite(SqliteScheduleStore),
    #[cfg(feature = "postgres-history")]
    Postgres(crate::postgres_schedule_store::PostgresScheduleStore),
}

impl DirectScheduleAuthority {
    pub(crate) fn sqlite(pool: SqlitePool) -> Self {
        Self::Sqlite(SqliteScheduleStore::new(pool))
    }

    #[cfg(feature = "postgres-history")]
    pub(crate) fn postgres(pool: sqlx::postgres::PgPool) -> Self {
        Self::Postgres(crate::postgres_schedule_store::PostgresScheduleStore::new(
            pool,
        ))
    }
}

impl ScheduleAuthorityRepository for DirectScheduleAuthority {
    async fn claim_next_direct(
        &self,
        sampled_valkey_time_ms: i64,
    ) -> Result<Option<ScheduleClaim>, ScheduleStoreError> {
        match self {
            Self::Sqlite(store) => store.claim_next_direct(sampled_valkey_time_ms).await,
            #[cfg(feature = "postgres-history")]
            Self::Postgres(store) => store.claim_next_direct(sampled_valkey_time_ms).await,
        }
    }

    async fn persist_prepared(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        candidate: &PreparedWitness,
    ) -> Result<Option<PersistedScheduleWitness>, ScheduleStoreError> {
        match self {
            Self::Sqlite(store) => {
                store
                    .persist_prepared(claim, sampled_valkey_time_ms, candidate)
                    .await
            }
            #[cfg(feature = "postgres-history")]
            Self::Postgres(store) => {
                store
                    .persist_prepared(claim, sampled_valkey_time_ms, candidate)
                    .await
            }
        }
    }

    async fn settle_receipt(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        prepared_sha256: &str,
        source: &ScheduleSource,
        skipped: bool,
        history_fact: Option<&crate::history_store::HistoryFact>,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        match self {
            Self::Sqlite(store) => {
                store
                    .settle_receipt(
                        claim,
                        sampled_valkey_time_ms,
                        prepared_sha256,
                        source,
                        skipped,
                        history_fact,
                    )
                    .await
            }
            #[cfg(feature = "postgres-history")]
            Self::Postgres(store) => {
                store
                    .settle_receipt(
                        claim,
                        sampled_valkey_time_ms,
                        prepared_sha256,
                        source,
                        skipped,
                        history_fact,
                    )
                    .await
            }
        }
    }

    async fn record_outcome(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        evidence: ScheduleOutcomeEvidence<'_>,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        match self {
            Self::Sqlite(store) => {
                store
                    .record_outcome(claim, sampled_valkey_time_ms, evidence)
                    .await
            }
            #[cfg(feature = "postgres-history")]
            Self::Postgres(store) => {
                store
                    .record_outcome(claim, sampled_valkey_time_ms, evidence)
                    .await
            }
        }
    }

    async fn record_unknown(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        match self {
            Self::Sqlite(store) => {
                store
                    .record_unknown(claim, sampled_valkey_time_ms, diagnostic)
                    .await
            }
            #[cfg(feature = "postgres-history")]
            Self::Postgres(store) => {
                store
                    .record_unknown(claim, sampled_valkey_time_ms, diagnostic)
                    .await
            }
        }
    }

    async fn halt_recovery(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<ScheduleCasResult, ScheduleStoreError> {
        match self {
            Self::Sqlite(store) => {
                store
                    .halt_recovery(claim, sampled_valkey_time_ms, diagnostic)
                    .await
            }
            #[cfg(feature = "postgres-history")]
            Self::Postgres(store) => {
                store
                    .halt_recovery(claim, sampled_valkey_time_ms, diagnostic)
                    .await
            }
        }
    }
}
