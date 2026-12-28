//! Shared repository contract for native schedule claims and their durable
//! prepared-witness/outcome lifecycle.
//!
//! The service continues to construct the SQLite implementation in
//! `DirectScheduleConsumer`. The PostgreSQL implementation is contract-tested
//! separately until the rest of the run-state, pause, queue, and terminal
//! repositories are available on PostgreSQL.

use native_step_state::schedule::ScheduleSource;
use sqlx::SqlitePool;

#[derive(Debug)]
pub enum ScheduleStoreError {
    Sqlite(sqlx::Error),
    Postgres(sqlx::Error),
    History(String),
    InvalidTime,
    InvalidWitness,
    InvalidSnapshot,
    PendingOverflow,
}

impl std::fmt::Display for ScheduleStoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sqlite(error) => write!(formatter, "schedule SQLite error: {error}"),
            Self::Postgres(error) => write!(formatter, "schedule PostgreSQL error: {error}"),
            Self::History(error) => write!(formatter, "schedule history error: {error}"),
            Self::InvalidSnapshot => formatter.write_str("inconsistent pending schedule snapshot"),
            Self::PendingOverflow => {
                formatter.write_str("pending schedule inspection exceeds 32 rows")
            }
            Self::InvalidTime => formatter.write_str("invalid sampled Valkey time"),
            Self::InvalidWitness => {
                formatter.write_str("invalid prepared schedule payload/hash pair")
            }
        }
    }
}

impl std::error::Error for ScheduleStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(error) | Self::Postgres(error) => Some(error),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for ScheduleStoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sqlite(error)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScheduleClaimOwner {
    Legacy,
    Direct,
}

impl ScheduleClaimOwner {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::Direct => "direct",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ScheduleClaim {
    pub id: i64,
    pub run_id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub source_payload: String,
    pub attempts: i64,
    pub token: String,
    pub deadline_ms: i64,
    pub prepared: Option<PreparedWitness>,
    pub owner: ScheduleClaimOwner,
}

/// Exact stored UTF-8 bytes and their lowercase SHA-256. Construction never
/// deserializes and reserializes the witness, which could change effect identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedWitness {
    payload: String,
    sha256: String,
}

impl PreparedWitness {
    pub fn new(payload: String) -> Self {
        use sha2::{Digest, Sha256};

        let sha256 = format!("{:x}", Sha256::digest(payload.as_bytes()));
        Self { payload, sha256 }
    }

    pub fn payload(&self) -> &str {
        &self.payload
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub(crate) fn from_stored(payload: String, sha256: String) -> Result<Self, ScheduleStoreError> {
        let witness = Self::new(payload);
        if witness.sha256 != sha256 {
            return Err(ScheduleStoreError::InvalidWitness);
        }
        Ok(witness)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScheduleCasResult {
    Written,
    NotWritten,
}

impl ScheduleCasResult {
    pub(crate) fn from_rows(rows: u64) -> Self {
        if rows == 1 {
            Self::Written
        } else {
            Self::NotWritten
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum ScheduleOutcomeEvidence<'a> {
    AppliedReceipt { prepared_sha256: &'a str },
    SkippedReceipt { prepared_sha256: &'a str },
    KnownNoEffects { reason: &'a str },
}

pub enum PersistedScheduleWitness {
    Inserted(PreparedWitness),
    Existing(PreparedWitness),
}

impl PersistedScheduleWitness {
    pub fn into_witness(self) -> PreparedWitness {
        match self {
            Self::Inserted(witness) | Self::Existing(witness) => witness,
        }
    }
}

/// Repository operations that guard the direct schedule handoff from SQL to
/// Valkey. Implementations use the supplied pre-sampled Valkey clock and never
/// hold a transaction across a network request.
#[allow(async_fn_in_trait)]
pub(crate) trait ScheduleAuthorityRepository: Clone + Send + Sync {
    async fn claim_next_direct(
        &self,
        sampled_valkey_time_ms: i64,
    ) -> Result<Option<ScheduleClaim>, ScheduleStoreError>;

    async fn persist_prepared(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        candidate: &PreparedWitness,
    ) -> Result<Option<PersistedScheduleWitness>, ScheduleStoreError>;

    async fn settle_receipt(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        prepared_sha256: &str,
        source: &ScheduleSource,
        skipped: bool,
        history_fact: Option<&crate::history_store::HistoryFact>,
    ) -> Result<ScheduleCasResult, ScheduleStoreError>;

    async fn record_outcome(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        evidence: ScheduleOutcomeEvidence<'_>,
    ) -> Result<ScheduleCasResult, ScheduleStoreError>;

    async fn record_unknown(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<ScheduleCasResult, ScheduleStoreError>;

    async fn halt_recovery(
        &self,
        claim: &ScheduleClaim,
        sampled_valkey_time_ms: i64,
        diagnostic: &str,
    ) -> Result<ScheduleCasResult, ScheduleStoreError>;
}

/// Production SQLite implementation used by the direct scheduler. The
/// PostgreSQL adapter implements the same contract but remains unselected
/// until the rest of the native runtime has PostgreSQL repositories.
#[derive(Clone, Debug)]
pub(crate) struct SqliteScheduleStore {
    pub(super) pool: SqlitePool,
}

impl SqliteScheduleStore {
    pub(crate) fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

#[cfg(test)]
#[path = "schedule_authority_contract.rs"]
pub(crate) mod contract;
