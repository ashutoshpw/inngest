//! PostgreSQL direct terminal projection.
//!
//! This is an additive, testable storage vertical. Service startup still uses
//! SQLite; this adapter covers terminals without generated-event writes until
//! PostgreSQL operation, pause, and generated-event writers share one transaction.

use native_step_state::{
    finalizing::{TerminalReceiptBinding, TerminalReceiptBindingV1},
    operation::{SourceAuthority, SourceFacts},
    schedule::{PreparedScheduleV1, ScheduleSource},
    terminal::{TerminalBinding, TerminalPayload, TerminalStatus},
};
use sha2::{Digest, Sha256};
use sqlx::{
    Row,
    postgres::{PgConnection, PgPool},
};
use ulid::Ulid;

use crate::{
    history_store::{
        HistoryRepositoryError, HistoryTerminalRepository, TerminalFinish, TerminalWrite,
    },
    postgres_history::PostgresHistoryTerminalRepository,
};

type TerminalColumnRow = (String, String, String, Option<i32>, String, String);
type TerminalIndexRow = (
    String,
    String,
    String,
    bool,
    bool,
    bool,
    i16,
    i16,
    Vec<String>,
    Option<String>,
);
type TerminalConstraintRow = (
    String,
    String,
    String,
    bool,
    bool,
    bool,
    Vec<String>,
    String,
);
type TerminalFunctionRow = (
    String,
    String,
    String,
    String,
    i16,
    bool,
    String,
    bool,
    bool,
    String,
    bool,
);

struct FinalizationSpanProof<'a> {
    parent: &'a RetainedParent,
    trace_id: &'a str,
    root_span_id: &'a str,
    span_status: &'a str,
    queued_at: i64,
    ended_at: i64,
    expected_output: &'a serde_json::Value,
}

struct ExecutionOutputSpanProof<'a> {
    parent: &'a RetainedParent,
    terminal: &'a TerminalPayload,
    trace_id: &'a str,
    root_span_id: &'a str,
    span_status: &'a str,
    expected_output: &'a serde_json::Value,
}

struct SealedReceiptValidation<'a> {
    terminal: &'a TerminalPayload,
    parent: &'a RetainedParent,
    pauses: &'a [CancelPauseEvidence],
    receipt_id: i64,
    evidence: &'a TerminalProjectionEvidenceV1,
    binding: &'a TerminalReceiptBinding,
    links: &'a [Link],
}

const MIGRATION_V1_SQL: &str =
    include_str!("../postgres_migrations/000004_native_terminal_projection.sql");
const MIGRATION_V2_SQL: &str =
    include_str!("../postgres_migrations/000007_native_terminal_completed_failed.sql");
const MIGRATION_V3_SQL: &str =
    include_str!("../postgres_migrations/000011_native_terminal_child_lifecycle.sql");
const MAX_EXACT_MS: i64 = (1_i64 << 53) - 1;
// SHA-256 over the sorted PostgreSQL catalog rows (constraint name, table,
// type, deferrability, validation, key columns, and normalized definition).
// This pins all 39 PK, UNIQUE, FK, and CHECK constraints emitted by the migration.
const TERMINAL_CONSTRAINT_SIGNATURE_V4: &str =
    "edcd86a9b619fb9cf92e6fdf622ef25dcdc3813bef902b16fabe9b3c989e2b2d";
// Version 2 of the signal-pause adapter permits superseded waits to remain
// pending with signal_id=NULL while still enforcing exact signal/event shape.
const TERMINAL_CONSTRAINT_SIGNATURE_SIGNAL_REPLACEMENT_V2: &str =
    "e131fc2a7a17847d132d7f1730e01555ab6f5f6e9f33c9cb0ef4a0ddb20c97cf";

#[cfg(test)]
#[path = "postgres_terminal_store/generated_no_match.rs"]
pub(crate) mod generated_no_match;

#[derive(Debug)]
pub(crate) enum PostgresTerminalError {
    Sql(sqlx::Error),
    History(HistoryRepositoryError),
    InvalidSource,
    InvalidSourceAt(&'static str),
    MissingConsumedCancel,
    Conflict,
    UnsupportedTerminal,
    GeneratedFanoutUnavailable,
}

impl std::fmt::Display for PostgresTerminalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PostgreSQL terminal projection: {self:?}")
    }
}

impl std::error::Error for PostgresTerminalError {}

impl From<sqlx::Error> for PostgresTerminalError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<HistoryRepositoryError> for PostgresTerminalError {
    fn from(error: HistoryRepositoryError) -> Self {
        Self::History(error)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PostgresTerminalStore {
    pool: PgPool,
}

#[derive(Clone)]
pub(crate) struct PostgresConfirmedTerminal {
    pub terminal: TerminalPayload,
    pub receipt_id: i64,
    pub binding: TerminalReceiptBinding,
    pub replayed: bool,
}

pub(crate) type PostgresConfirmedCancellation = PostgresConfirmedTerminal;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct CancelPauseEvidence {
    pub(crate) step_id: String,
    pub(crate) trigger_sha256: String,
    pub(crate) resume_sha256: Option<String>,
    pub(crate) created_at_ms: i64,
    pub(crate) expires_at_ms: i64,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct TerminalProjectionEvidenceV1 {
    pub(crate) v: u32,
    pub(crate) terminal_sha256: String,
    pub(crate) source_sha256: String,
    pub(crate) schedule_sha256: String,
    pub(crate) outbox_id: i64,
    pub(crate) run_id: String,
    pub(crate) function_run_row_id: i64,
    pub(crate) event_row_id: i64,
    pub(crate) finish_row_id: i64,
    pub(crate) cancel_pauses: Vec<CancelPauseEvidence>,
    pub(crate) trace_id: String,
    pub(crate) root_span_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_output_span_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Link {
    pub(crate) kind: String,
    pub(crate) role: String,
    pub(crate) source_outbox_id: Option<i64>,
    pub(crate) status_run_id: Option<Vec<u8>>,
    pub(crate) run_row_id: Option<i64>,
    pub(crate) event_row_id: Option<i64>,
    pub(crate) finish_row_id: Option<i64>,
    pub(crate) pause_run_id: Option<String>,
    pub(crate) pause_step_id: Option<String>,
    pub(crate) trace_run_id: Option<String>,
    pub(crate) trace_id: Option<String>,
    pub(crate) span_id: Option<String>,
}

pub(crate) struct RetainedParent {
    pub(crate) source: ScheduleSource,
    pub(crate) facts: SourceFacts,
    pub(crate) witness: PreparedScheduleV1,
    pub(crate) run_row_id: i64,
    pub(crate) event_row_id: i64,
}

#[derive(Clone, Debug)]
pub(crate) struct GeneratedEventParent {
    pub(crate) account_id: String,
    pub(crate) workspace_id: String,
    pub(crate) parent_run_id: [u8; 16],
    pub(crate) parent_outbox_id: i64,
    pub(crate) parent_event_internal_id: [u8; 16],
}

impl PostgresTerminalStore {
    pub(crate) fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Apply schedule, history, then terminal extensions under their own
    /// checksummed ledgers. Existing Go tables are never rebuilt or adopted.
    pub(crate) async fn migrate(&self) -> Result<(), String> {
        crate::postgres_schedule_store::PostgresScheduleStore::new(self.pool.clone())
            .migrate()
            .await?;
        crate::postgres_history::migrate(&self.pool).await?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| format!("could not begin PostgreSQL terminal migration: {e}"))?;
        sqlx::query("SELECT pg_advisory_xact_lock(1229866567, 1414679636)")
            .execute(&mut *tx)
            .await
            .map_err(|e| format!("could not lock PostgreSQL terminal migration: {e}"))?;
        let ledger_exists: bool = sqlx::query_scalar(
            "SELECT to_regclass('inngest_rust_terminal_migrations') IS NOT NULL",
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| format!("could not inspect terminal migration ledger: {e}"))?;
        if !ledger_exists {
            if has_terminal_artifacts(&mut tx).await? {
                return Err(
                    "unversioned PostgreSQL terminal extension exists; refusing to adopt it".into(),
                );
            }
            sqlx::raw_sql(
                "CREATE TABLE inngest_rust_terminal_migrations (
                version BIGINT PRIMARY KEY, checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
            )
            .execute(&mut *tx)
            .await
            .map_err(|e| format!("could not create terminal migration ledger: {e}"))?;
        }
        let rows: Vec<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT version, checksum FROM inngest_rust_terminal_migrations ORDER BY version",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| format!("could not read terminal migration ledger: {e}"))?;
        let migrations = [
            (
                1,
                MIGRATION_V1_SQL,
                Sha256::digest(MIGRATION_V1_SQL.as_bytes()).to_vec(),
            ),
            (
                2,
                MIGRATION_V2_SQL,
                Sha256::digest(MIGRATION_V2_SQL.as_bytes()).to_vec(),
            ),
            (
                3,
                MIGRATION_V3_SQL,
                Sha256::digest(MIGRATION_V3_SQL.as_bytes()).to_vec(),
            ),
        ];
        if rows.len() > migrations.len() {
            return Err("PostgreSQL terminal migration ledger is not contiguous".into());
        }
        for (index, (version, checksum)) in rows.iter().enumerate() {
            let (expected_version, _, expected_checksum) = &migrations[index];
            if version != expected_version {
                return Err("PostgreSQL terminal migration ledger is not contiguous".into());
            }
            if checksum != expected_checksum {
                return Err("PostgreSQL terminal migration checksum changed".into());
            }
        }
        for (version, migration, checksum) in migrations.iter().skip(rows.len()) {
            sqlx::raw_sql(sqlx::AssertSqlSafe(*migration))
                .execute(&mut *tx)
                .await
                .map_err(|e| format!("PostgreSQL terminal migration v{version} failed: {e}"))?;
            sqlx::query(
                "INSERT INTO inngest_rust_terminal_migrations(version, checksum) VALUES ($1,$2)",
            )
            .bind(*version)
            .bind(checksum)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                format!("could not record PostgreSQL terminal migration v{version}: {e}")
            })?;
        }
        validate_schema(&mut tx).await?;
        tx.commit()
            .await
            .map_err(|e| format!("could not commit terminal migration: {e}"))?;
        crate::postgres_pause_store::PostgresPauseStore::new(self.pool.clone())
            .migrate()
            .await
    }

    /// Project a consumed cancellation in one PostgreSQL transaction.
    pub(crate) async fn project_cancelled(
        &self,
        terminal: &TerminalPayload,
    ) -> Result<PostgresConfirmedCancellation, PostgresTerminalError> {
        if terminal.payload().status != TerminalStatus::Cancelled {
            return Err(PostgresTerminalError::UnsupportedTerminal);
        }
        self.project_terminal(terminal).await
    }

    /// Project a completed or failed run whose terminal payload has no
    /// generated-event fanout. Generated events need the PostgreSQL event and
    /// run repositories to share this transaction before this path can accept
    /// them.
    pub(crate) async fn project_non_cancelled(
        &self,
        terminal: &TerminalPayload,
    ) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
        if terminal.payload().status == TerminalStatus::Cancelled {
            return Err(PostgresTerminalError::UnsupportedTerminal);
        }
        self.project_terminal(terminal).await
    }

    async fn project_terminal(
        &self,
        terminal: &TerminalPayload,
    ) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
        // Generated events require event delivery, pause matching, and child
        // scheduling to participate in this transaction. Until PostgreSQL has
        // those writers, reject the complete fanout before creating a receipt.
        if terminal.payload().all_generated_events().next().is_some() {
            return Err(PostgresTerminalError::GeneratedFanoutUnavailable);
        }
        if terminal.payload().finished_at_ms > MAX_EXACT_MS {
            return Err(PostgresTerminalError::UnsupportedTerminal);
        }
        let is_cancelled = terminal.payload().status == TerminalStatus::Cancelled;
        let mut tx = self.pool.begin().await?;
        let parent = load_parent(&mut tx, terminal).await?;
        let pauses = consumed_cancel_rows(&mut tx, &parent).await?;
        if is_cancelled && pauses.is_empty() {
            return Err(PostgresTerminalError::MissingConsumedCancel);
        }
        if !is_cancelled && !pauses.is_empty() {
            return Err(PostgresTerminalError::Conflict);
        }
        let run_status: String =
            sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id = $1 FOR UPDATE")
                .bind(parent.facts.run_id.as_slice())
                .fetch_one(&mut *tx)
                .await?;
        let allowed_status = if is_cancelled {
            matches!(run_status.as_str(), "queued" | "running" | "cancelled")
        } else {
            matches!(run_status.as_str(), "running" | "completed" | "failed")
        };
        if !allowed_status {
            return Err(PostgresTerminalError::Conflict);
        }
        let existing = sqlx::query(
            "SELECT receipt_id, payload, payload_sha256, match_evidence,
                    match_evidence_sha256, receipt_binding, receipt_binding_sha256
             FROM native_finalizations WHERE run_id = $1 FOR UPDATE",
        )
        .bind(parent.facts.run_id.as_slice())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(row) = existing {
            let confirmed = verify_replay(&mut tx, terminal, &parent, &pauses, row).await?;
            tx.commit().await?;
            return Ok(confirmed);
        }
        // Terminal cleanup deletes pauses by run ID, so a pause carrying a
        // different tenant/function binding is inconsistent evidence and must
        // not be erased. A consumed, unapplied WaitForEvent pause is durable
        // event intent; leave it for the event resumer and retry terminalization.
        let identity = parent.source.identity();
        let pause_arbitration_conflict: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM native_pauses p
                WHERE p.run_id=$1 AND (
                    p.function_id<>$2 OR p.account_id<>$3 OR p.workspace_id<>$4
                    OR (p.opcode='WaitForEvent' AND NOT p.cancel
                        AND p.state='consumed' AND p.applied=0)
                )
            )",
        )
        .bind(&identity.run_id)
        .bind(&identity.function_id)
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .fetch_one(&mut *tx)
        .await?;
        if pause_arbitration_conflict {
            return Err(PostgresTerminalError::Conflict);
        }
        if matches!(run_status.as_str(), "cancelled" | "completed" | "failed") {
            return Err(PostgresTerminalError::Conflict);
        }

        let finish_count: i64 =
            sqlx::query_scalar("SELECT count(*)::bigint FROM function_finishes WHERE run_id = $1")
                .bind(parent.facts.run_id.as_slice())
                .fetch_one(&mut *tx)
                .await?;
        if finish_count != 0 {
            return Err(PostgresTerminalError::Conflict);
        }

        let payload_bytes = terminal.as_bytes();
        let payload_sha256 = digest(payload_bytes);
        let receipt_id: i64 = sqlx::query_scalar(
            "INSERT INTO native_finalizations(run_id,payload,payload_sha256,created_at_ms)
             VALUES ($1,$2,$3,$4) RETURNING receipt_id",
        )
        .bind(parent.facts.run_id.as_slice())
        .bind(payload_bytes)
        .bind(&payload_sha256)
        .bind(terminal.payload().finished_at_ms)
        .fetch_one(&mut *tx)
        .await?;

        let write = terminal_write(&parent.source, &parent.witness, terminal)?;
        PostgresHistoryTerminalRepository
            .write_terminal(&mut tx, &write)
            .await?;
        let finish_row_id: i64 = sqlx::query_scalar(
            "SELECT rust_row_id FROM function_finishes WHERE run_id = $1 AND status = $2",
        )
        .bind(parent.facts.run_id.as_slice())
        .bind(terminal.payload().status.as_str())
        .fetch_one(&mut *tx)
        .await?;
        let updated = sqlx::query(
            "UPDATE native_run_status SET status=$1, blocked_reason=NULL, updated_at=CURRENT_TIMESTAMP
             WHERE run_id=$2 AND status=$3")
            .bind(terminal.payload().status.native_status())
            .bind(parent.facts.run_id.as_slice())
            .bind(&run_status)
            .execute(&mut *tx).await?;
        if updated.rows_affected() != 1 {
            return Err(PostgresTerminalError::Conflict);
        }

        let trace = if is_cancelled {
            project_cancelled_trace(&mut tx, &parent, terminal).await?
        } else {
            project_finished_trace(&mut tx, &parent, terminal).await?
        };
        if !is_cancelled {
            sqlx::query("DELETE FROM native_pauses WHERE run_id=$1")
                .bind(&parent.source.identity().run_id)
                .execute(&mut *tx)
                .await?;
        }
        let evidence = TerminalProjectionEvidenceV1 {
            v: 1,
            terminal_sha256: payload_sha256.clone(),
            source_sha256: parent.facts.source_sha256.clone(),
            schedule_sha256: parent.facts.schedule_sha256.clone(),
            outbox_id: source_outbox_id(&parent.facts)?,
            run_id: parent.source.identity().run_id.clone(),
            function_run_row_id: parent.run_row_id,
            event_row_id: parent.event_row_id,
            finish_row_id,
            cancel_pauses: pauses.clone(),
            trace_id: trace.trace_id.clone(),
            root_span_id: trace.root_span_id.clone(),
            trace_output_span_id: trace.output_span_id.clone(),
        };
        let evidence_bytes =
            serde_json::to_vec(&evidence).map_err(|_| PostgresTerminalError::InvalidSource)?;
        let evidence_sha256 = digest(&evidence_bytes);
        let binding = TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
            v: 1,
            parent_run_id: parent.source.identity().run_id.clone(),
            parent_outbox_id: evidence.outbox_id,
            source_sha256: parent.facts.source_sha256.clone(),
            schedule_sha256: parent.facts.schedule_sha256.clone(),
            terminal_sha256: payload_sha256.clone(),
            finished_at_ms: terminal.payload().finished_at_ms,
            receipt_rowid: receipt_id,
            evidence_sha256: evidence_sha256.clone(),
        })
        .map_err(|_| PostgresTerminalError::InvalidSource)?;

        sqlx::query("INSERT INTO native_terminal_anchors
             (run_id,receipt_id,source_outbox_id,source_sha256,schedule_sha256,terminal_sha256,evidence_sha256)
             VALUES ($1,$2,$3,$4,$5,$6,$7)")
            .bind(parent.facts.run_id.as_slice()).bind(receipt_id).bind(evidence.outbox_id)
            .bind(&parent.facts.source_sha256).bind(&parent.facts.schedule_sha256)
            .bind(&payload_sha256).bind(&evidence_sha256).execute(&mut *tx).await?;
        let links = expected_links(&parent, finish_row_id, &pauses, &trace);
        insert_links(&mut tx, &parent.facts.run_id, &links).await?;
        sqlx::query(
            "UPDATE native_finalizations SET match_evidence=$1, match_evidence_sha256=$2,
                     receipt_binding=$3, receipt_binding_sha256=$4
                     WHERE receipt_id=$5 AND match_evidence IS NULL",
        )
        .bind(&evidence_bytes)
        .bind(&evidence_sha256)
        .bind(binding.as_bytes())
        .bind(binding.digest())
        .bind(receipt_id)
        .execute(&mut *tx)
        .await?;
        let sealed = sqlx::query(
            "UPDATE native_terminal_anchors SET sealed=TRUE WHERE run_id=$1 AND sealed=FALSE",
        )
        .bind(parent.facts.run_id.as_slice())
        .execute(&mut *tx)
        .await?;
        if sealed.rows_affected() != 1 {
            return Err(PostgresTerminalError::Conflict);
        }
        validate_sealed_receipt(
            &mut tx,
            &SealedReceiptValidation {
                terminal,
                parent: &parent,
                pauses: &pauses,
                receipt_id,
                evidence: &evidence,
                binding: &binding,
                links: &links,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(PostgresConfirmedTerminal {
            terminal: terminal.clone(),
            receipt_id,
            binding,
            replayed: false,
        })
    }
}

pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn source_outbox_id(facts: &SourceFacts) -> Result<i64, PostgresTerminalError> {
    match facts.authority {
        SourceAuthority::Schedule { outbox_id } if outbox_id > 0 => Ok(outbox_id),
        _ => Err(PostgresTerminalError::InvalidSource),
    }
}

async fn has_terminal_artifacts(tx: &mut PgConnection) -> Result<bool, String> {
    sqlx::query_scalar(
        "SELECT to_regclass('native_finalizations') IS NOT NULL
             OR to_regclass('native_terminal_anchors') IS NOT NULL
             OR to_regclass('native_terminal_links') IS NOT NULL
             OR to_regclass('native_pauses') IS NOT NULL
             OR EXISTS (SELECT 1 FROM information_schema.columns
                        WHERE table_schema=current_schema() AND table_name='function_finishes'
                          AND column_name='rust_row_id')",
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| format!("could not inspect terminal extension artifacts: {e}"))
}

async fn validate_schema(tx: &mut PgConnection) -> Result<(), String> {
    let expected_tables = [
        "native_finalizations",
        "native_terminal_anchors",
        "native_terminal_links",
        "native_pauses",
    ];
    for table in expected_tables {
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| format!("could not inspect PostgreSQL terminal table {table}: {e}"))?;
        if !exists {
            return Err(format!("PostgreSQL terminal table {table} is missing"));
        }
    }
    let columns: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM information_schema.columns
         WHERE table_schema=current_schema() AND
           ((table_name='native_finalizations' AND column_name IN
             ('receipt_id','run_id','payload','payload_sha256','match_evidence','match_evidence_sha256',
              'receipt_binding','receipt_binding_sha256','created_at_ms','reconciled_at_ms'))
            OR (table_name='native_terminal_anchors' AND column_name IN
             ('run_id','receipt_id','source_outbox_id','source_sha256','schedule_sha256','terminal_sha256',
              'evidence_sha256','legacy_unknown','sealed'))
            OR (table_name='native_terminal_links' AND column_name IN
             ('receipt_run_id','kind','role','source_outbox_id','status_run_id','run_row_id','event_row_id',
              'finish_row_id','pause_run_id','pause_step_id','trace_run_id','trace_id','span_id'))
            OR (table_name='native_pauses' AND column_name IN
             ('run_id','step_id','function_id','account_id','event_name','expression','trigger_event',
              'created_at_ms','expires_at_ms','state','resume_data','applied','opcode','cancel','signal_id',
              'workspace_id'))
            OR (table_name='function_finishes' AND column_name='rust_row_id'))")
        .fetch_one(&mut *tx).await
        .map_err(|e| format!("could not inspect PostgreSQL terminal columns: {e}"))?;
    if !matches!(columns, 48 | 49) {
        return Err(format!(
            "PostgreSQL terminal schema has {columns} recognized columns, expected 48 or 49"
        ));
    }
    let columns: Vec<TerminalColumnRow> = sqlx::query_as(
        "SELECT table_name, column_name, data_type, character_maximum_length,
                is_nullable, is_identity
         FROM information_schema.columns
         WHERE table_schema=current_schema()
           AND (table_name IN ('native_finalizations','native_terminal_anchors',
                               'native_terminal_links','native_pauses')
                OR (table_name='function_finishes' AND column_name='rust_row_id'))
         ORDER BY table_name,column_name",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| format!("could not validate PostgreSQL terminal columns: {e}"))?;
    let identity_modes: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT table_name,column_name,identity_generation
         FROM information_schema.columns WHERE table_schema=current_schema()
           AND is_identity='YES'
           AND ((table_name='native_finalizations' AND column_name='receipt_id')
                OR (table_name='function_finishes' AND column_name='rust_row_id'))
         ORDER BY table_name,column_name",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| format!("could not validate PostgreSQL terminal identities: {e}"))?;
    let defaults: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT table_name,column_name,column_default FROM information_schema.columns
         WHERE table_schema=current_schema() AND table_name IN
           ('native_finalizations','native_terminal_anchors','native_terminal_links','native_pauses')
           AND column_default IS NOT NULL AND is_identity='NO'
         ORDER BY table_name,column_name",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| format!("could not validate PostgreSQL terminal defaults: {e}"))?;
    let indexes: Vec<TerminalIndexRow> = sqlx::query_as(
        "SELECT index_class.relname,table_class.relname,access_method.amname,
                index_info.indisunique,index_info.indisvalid,index_info.indisready,
                index_info.indnkeyatts,index_info.indnatts,
                ARRAY(SELECT pg_get_indexdef(index_info.indexrelid,key.position,TRUE)
                      FROM generate_series(1,index_info.indnkeyatts::integer) AS key(position)
                      ORDER BY key.position),
                pg_get_expr(index_info.indpred,index_info.indrelid)
         FROM pg_index index_info
         JOIN pg_class index_class ON index_class.oid=index_info.indexrelid
         JOIN pg_am access_method ON access_method.oid=index_class.relam
         JOIN pg_namespace namespace ON namespace.oid=index_class.relnamespace
         JOIN pg_class table_class ON table_class.oid=index_info.indrelid
         WHERE namespace.nspname=current_schema() AND index_class.relname IN
          ('function_finishes_rust_row_id_unique','native_pauses_consumed_cancel',
           'native_terminal_unsealed','native_terminal_source_rows','native_terminal_status_rows',
           'native_terminal_run_rows','native_terminal_event_rows','native_terminal_finish_rows')
         ORDER BY index_class.relname",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| format!("could not validate PostgreSQL terminal indexes: {e}"))?;
    let constraints: Vec<TerminalConstraintRow> = sqlx::query_as(
        "SELECT constraint_row.conname, relation.relname, constraint_row.contype::text,
                constraint_row.condeferrable, constraint_row.condeferred,
                constraint_row.convalidated,
                ARRAY(SELECT attribute.attname::text
                      FROM unnest(constraint_row.conkey) WITH ORDINALITY AS key(attnum, position)
                      JOIN pg_attribute attribute
                        ON attribute.attrelid=constraint_row.conrelid
                       AND attribute.attnum=key.attnum
                      ORDER BY key.position),
                pg_get_constraintdef(constraint_row.oid, TRUE)
         FROM pg_constraint constraint_row
         JOIN pg_class relation ON relation.oid=constraint_row.conrelid
         JOIN pg_namespace namespace ON namespace.oid=relation.relnamespace
         WHERE namespace.nspname=current_schema()
           AND relation.relname IN ('native_pauses','native_finalizations',
                                    'native_terminal_anchors','native_terminal_links')
         ORDER BY relation.relname,constraint_row.conname",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| format!("could not validate PostgreSQL terminal constraints: {e}"))?;
    let triggers: Vec<(String, String, String, i16, String)> = sqlx::query_as(
        "SELECT trigger.tgname,relation.relname,trigger.tgenabled::text,
                trigger.tgtype,procedure.proname
         FROM pg_trigger trigger JOIN pg_class relation ON relation.oid=trigger.tgrelid
         JOIN pg_namespace namespace ON namespace.oid=relation.relnamespace
         JOIN pg_proc procedure ON procedure.oid=trigger.tgfoid
         WHERE namespace.nspname=current_schema() AND NOT trigger.tgisinternal
           AND trigger.tgname LIKE 'native_terminal_%' ORDER BY trigger.tgname",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| format!("could not validate PostgreSQL terminal triggers: {e}"))?;
    let functions: Vec<TerminalFunctionRow> = sqlx::query_as(
            "SELECT procedure.proname,procedure.prosrc,language.lanname,
                    pg_get_function_result(procedure.oid),procedure.pronargs,
                    procedure.prosecdef,procedure.provolatile::text,procedure.proisstrict,
                    procedure.proleakproof,procedure.proparallel::text,
                    procedure.proconfig IS NULL
             FROM pg_proc procedure JOIN pg_namespace namespace ON namespace.oid=procedure.pronamespace
             JOIN pg_language language ON language.oid=procedure.prolang
             WHERE namespace.nspname=current_schema()
               AND procedure.proname IN ('native_terminal_projection_guard','native_terminal_row_guard')
             ORDER BY procedure.proname",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| format!("could not validate PostgreSQL terminal functions: {e}"))?;
    let columns_match = terminal_columns_match(&columns);
    let identities_match = identity_modes
        == vec![
            (
                "function_finishes".into(),
                "rust_row_id".into(),
                "BY DEFAULT".into(),
            ),
            (
                "native_finalizations".into(),
                "receipt_id".into(),
                "BY DEFAULT".into(),
            ),
        ];
    let defaults_match = terminal_defaults_match(&defaults);
    let indexes_match = terminal_indexes_match(&indexes);
    let constraints_match = terminal_constraints_match(&constraints);
    let triggers_match = terminal_triggers_match(&triggers);
    let functions_match = terminal_functions_match(&functions);
    if !columns_match
        || !identities_match
        || !defaults_match
        || !indexes_match
        || !constraints_match
        || !triggers_match
        || !functions_match
    {
        return Err(format!(
            "PostgreSQL terminal schema does not match its migration (columns={columns_match}, identities={identities_match}, defaults={defaults_match}, indexes={indexes_match}, constraints={constraints_match}, constraint_signature={}, triggers={triggers_match}, functions={functions_match})",
            terminal_constraint_signature(&constraints)
        ));
    }
    Ok(())
}

fn terminal_columns_match(actual: &[TerminalColumnRow]) -> bool {
    let mut expected = Vec::new();
    macro_rules! column {
        ($table:literal,$name:literal,$type:literal,$length:expr,$nullable:literal,$identity:literal) => {
            expected.push((
                $table.to_owned(),
                $name.to_owned(),
                $type.to_owned(),
                $length,
                $nullable.to_owned(),
                $identity.to_owned(),
            ));
        };
    }
    column!(
        "function_finishes",
        "rust_row_id",
        "bigint",
        None,
        "NO",
        "YES"
    );
    column!(
        "native_finalizations",
        "created_at_ms",
        "bigint",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_finalizations",
        "match_evidence",
        "bytea",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_finalizations",
        "match_evidence_sha256",
        "text",
        None,
        "YES",
        "NO"
    );
    column!("native_finalizations", "payload", "bytea", None, "NO", "NO");
    column!(
        "native_finalizations",
        "payload_sha256",
        "text",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_finalizations",
        "receipt_binding",
        "bytea",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_finalizations",
        "receipt_binding_sha256",
        "text",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_finalizations",
        "receipt_id",
        "bigint",
        None,
        "NO",
        "YES"
    );
    column!(
        "native_finalizations",
        "reconciled_at_ms",
        "bigint",
        None,
        "YES",
        "NO"
    );
    column!("native_finalizations", "run_id", "bytea", None, "NO", "NO");
    column!(
        "native_pauses",
        "account_id",
        "character",
        Some(36),
        "NO",
        "NO"
    );
    column!("native_pauses", "applied", "smallint", None, "NO", "NO");
    column!("native_pauses", "cancel", "boolean", None, "NO", "NO");
    column!("native_pauses", "created_at_ms", "bigint", None, "NO", "NO");
    column!("native_pauses", "event_name", "text", None, "YES", "NO");
    column!("native_pauses", "expires_at_ms", "bigint", None, "NO", "NO");
    column!("native_pauses", "expression", "text", None, "YES", "NO");
    column!(
        "native_pauses",
        "function_id",
        "character",
        Some(36),
        "NO",
        "NO"
    );
    column!("native_pauses", "opcode", "text", None, "NO", "NO");
    column!("native_pauses", "resume_data", "text", None, "YES", "NO");
    column!("native_pauses", "run_id", "character", Some(26), "NO", "NO");
    column!("native_pauses", "signal_id", "text", None, "YES", "NO");
    column!("native_pauses", "state", "text", None, "NO", "NO");
    column!("native_pauses", "step_id", "text", None, "NO", "NO");
    column!("native_pauses", "trigger_event", "text", None, "NO", "NO");
    column!(
        "native_terminal_anchors",
        "evidence_sha256",
        "text",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_anchors",
        "legacy_unknown",
        "boolean",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_anchors",
        "receipt_id",
        "bigint",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_anchors",
        "run_id",
        "bytea",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_anchors",
        "schedule_sha256",
        "text",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_anchors",
        "sealed",
        "boolean",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_anchors",
        "source_outbox_id",
        "bigint",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_anchors",
        "source_sha256",
        "text",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_anchors",
        "terminal_sha256",
        "text",
        None,
        "NO",
        "NO"
    );
    column!(
        "native_terminal_links",
        "event_row_id",
        "bigint",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_terminal_links",
        "finish_row_id",
        "bigint",
        None,
        "YES",
        "NO"
    );
    column!("native_terminal_links", "kind", "text", None, "NO", "NO");
    column!(
        "native_terminal_links",
        "pause_run_id",
        "character",
        Some(26),
        "YES",
        "NO"
    );
    column!(
        "native_terminal_links",
        "pause_step_id",
        "text",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_terminal_links",
        "receipt_run_id",
        "bytea",
        None,
        "NO",
        "NO"
    );
    column!("native_terminal_links", "role", "text", None, "NO", "NO");
    column!(
        "native_terminal_links",
        "run_row_id",
        "bigint",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_terminal_links",
        "source_outbox_id",
        "bigint",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_terminal_links",
        "span_id",
        "text",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_terminal_links",
        "status_run_id",
        "bytea",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_terminal_links",
        "trace_id",
        "text",
        None,
        "YES",
        "NO"
    );
    column!(
        "native_terminal_links",
        "trace_run_id",
        "character",
        Some(26),
        "YES",
        "NO"
    );
    let mut scoped_expected = expected.clone();
    scoped_expected.push((
        "native_pauses".to_owned(),
        "workspace_id".to_owned(),
        "character".to_owned(),
        Some(36),
        "NO".to_owned(),
        "NO".to_owned(),
    ));
    expected.sort();
    scoped_expected.sort();
    let mut actual = actual.to_vec();
    actual.sort();
    actual == expected || actual == scoped_expected
}

fn terminal_constraint_signature(actual: &[TerminalConstraintRow]) -> String {
    let mut signature = String::new();
    for (name, table, kind, deferrable, deferred, validated, columns, definition) in actual {
        use std::fmt::Write as _;
        writeln!(
            &mut signature,
            "{table}\t{name}\t{kind}\t{deferrable}\t{deferred}\t{validated}\t{}\t{}",
            columns.join(","),
            normalize_terminal_sql(definition),
        )
        .expect("writing a terminal constraint signature into a String cannot fail");
    }
    digest(signature.as_bytes())
}

fn terminal_constraints_match(actual: &[TerminalConstraintRow]) -> bool {
    actual.len() == 39
        && matches!(
            terminal_constraint_signature(actual).as_str(),
            TERMINAL_CONSTRAINT_SIGNATURE_V4 | TERMINAL_CONSTRAINT_SIGNATURE_SIGNAL_REPLACEMENT_V2
        )
}

fn terminal_defaults_match(actual: &[(String, String, String)]) -> bool {
    let expected = [
        ("native_pauses", "applied", "0"),
        ("native_pauses", "cancel", "false"),
        ("native_pauses", "opcode", "'WaitForEvent'::text"),
        ("native_terminal_anchors", "legacy_unknown", "false"),
        ("native_terminal_anchors", "sealed", "false"),
    ];
    actual.len() == expected.len()
        && expected.iter().all(|(table, column, value)| {
            actual
                .iter()
                .any(|(actual_table, actual_column, actual_value)| {
                    actual_table == table
                        && actual_column == column
                        && normalize_terminal_sql(actual_value) == normalize_terminal_sql(value)
                })
        })
}

fn terminal_indexes_match(actual: &[TerminalIndexRow]) -> bool {
    let expected = [
        (
            "function_finishes_rust_row_id_unique",
            "function_finishes",
            true,
            vec!["rust_row_id"],
            None,
        ),
        (
            "native_pauses_consumed_cancel",
            "native_pauses",
            false,
            vec!["run_id", "function_id", "account_id", "step_id"],
            Some("(canceland(state='consumed'::text))"),
        ),
        (
            "native_terminal_unsealed",
            "native_terminal_anchors",
            false,
            vec!["run_id"],
            Some("(notsealed)"),
        ),
        (
            "native_terminal_source_rows",
            "native_terminal_links",
            true,
            vec!["kind", "source_outbox_id"],
            Some("(source_outbox_idisnotnull)"),
        ),
        (
            "native_terminal_status_rows",
            "native_terminal_links",
            true,
            vec!["kind", "status_run_id"],
            Some("(status_run_idisnotnull)"),
        ),
        (
            "native_terminal_run_rows",
            "native_terminal_links",
            true,
            vec!["kind", "run_row_id"],
            Some("(run_row_idisnotnull)"),
        ),
        (
            "native_terminal_event_rows",
            "native_terminal_links",
            true,
            vec!["kind", "event_row_id"],
            Some("(event_row_idisnotnull)"),
        ),
        (
            "native_terminal_finish_rows",
            "native_terminal_links",
            true,
            vec!["kind", "finish_row_id"],
            Some("(finish_row_idisnotnull)"),
        ),
    ];
    actual.len() == expected.len()
        && expected
            .iter()
            .all(|(name, table, unique, keys, predicate)| {
                actual.iter().any(
                    |(
                        actual_name,
                        actual_table,
                        method,
                        actual_unique,
                        valid,
                        ready,
                        key_count,
                        total_count,
                        columns,
                        actual_predicate,
                    )| {
                        actual_name == name
                            && actual_table == table
                            && method == "btree"
                            && actual_unique == unique
                            && *valid
                            && *ready
                            && usize::try_from(*key_count).ok() == Some(keys.len())
                            && usize::try_from(*total_count).ok() == Some(keys.len())
                            && columns.iter().map(String::as_str).eq(keys.iter().copied())
                            && actual_predicate
                                .as_deref()
                                .map(normalize_terminal_sql)
                                .as_deref()
                                == predicate.map(normalize_terminal_sql).as_deref()
                    },
                )
            })
}

fn terminal_triggers_match(actual: &[(String, String, String, i16, String)]) -> bool {
    let expected = [
        (
            "native_terminal_anchor_immutable",
            "native_terminal_anchors",
            "O",
            31,
            "native_terminal_projection_guard",
        ),
        (
            "native_terminal_event_retention",
            "events",
            "O",
            27,
            "native_terminal_row_guard",
        ),
        (
            "native_terminal_finish_retention",
            "function_finishes",
            "O",
            27,
            "native_terminal_row_guard",
        ),
        (
            "native_terminal_link_immutable",
            "native_terminal_links",
            "O",
            31,
            "native_terminal_projection_guard",
        ),
        (
            "native_terminal_pause_retention",
            "native_pauses",
            "O",
            27,
            "native_terminal_projection_guard",
        ),
        (
            "native_terminal_receipt_immutable",
            "native_finalizations",
            "O",
            27,
            "native_terminal_projection_guard",
        ),
        (
            "native_terminal_run_retention",
            "function_runs",
            "O",
            27,
            "native_terminal_row_guard",
        ),
        (
            "native_terminal_status_retention",
            "native_run_status",
            "O",
            27,
            "native_terminal_row_guard",
        ),
    ];
    actual.len() == expected.len()
        && expected.iter().all(|expected_row| {
            actual.iter().any(|actual_row| {
                actual_row.0 == expected_row.0
                    && actual_row.1 == expected_row.1
                    && actual_row.2 == expected_row.2
                    && actual_row.3 == expected_row.3
                    && actual_row.4 == expected_row.4
            })
        })
}

fn terminal_functions_match(actual: &[TerminalFunctionRow]) -> bool {
    let expected_names = [
        "native_terminal_projection_guard",
        "native_terminal_row_guard",
    ];
    actual.len() == expected_names.len()
        && expected_names.iter().all(|name| {
            actual.iter().any(|row| {
                row.0 == *name
                    && row.2 == "plpgsql"
                    && row.3 == "trigger"
                    && row.4 == 0
                    && !row.5
                    && row.6 == "v"
                    && !row.7
                    && !row.8
                    && row.9 == "u"
                    && row.10
                    && migration_function_body(name).is_some_and(|body| {
                        normalize_terminal_sql(&row.1) == normalize_terminal_sql(body)
                    })
            })
        })
}

fn migration_function_body(name: &str) -> Option<&'static str> {
    let migration = match name {
        "native_terminal_projection_guard" => MIGRATION_V2_SQL,
        "native_terminal_row_guard" => MIGRATION_V3_SQL,
        _ => return None,
    };
    let marker = format!(
        "CREATE{} FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$",
        if matches!(
            name,
            "native_terminal_projection_guard" | "native_terminal_row_guard"
        ) {
            " OR REPLACE"
        } else {
            ""
        }
    );
    let start = migration.find(&marker)? + marker.len();
    let body = &migration[start..];
    let end = body.find("\n$$;")?;
    Some(&body[..end])
}

fn normalize_terminal_sql(value: &str) -> String {
    let mut normalized = String::with_capacity(value.len());
    let mut chars = value.chars().peekable();
    let mut in_string = false;
    while let Some(character) = chars.next() {
        if character == '\'' {
            normalized.push(character);
            if in_string && chars.peek() == Some(&'\'') {
                normalized.push(chars.next().expect("peeked quote exists"));
            } else {
                in_string = !in_string;
            }
        } else if character.is_ascii_whitespace() && !in_string {
            continue;
        } else {
            normalized.push(if in_string {
                character
            } else {
                character.to_ascii_lowercase()
            });
        }
    }
    normalized
}

async fn load_parent(
    tx: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<RetainedParent, PostgresTerminalError> {
    load_retained_parent(tx, terminal.payload().source.clone(), Some(terminal)).await
}

pub(crate) async fn load_retained_parent(
    tx: &mut PgConnection,
    facts: SourceFacts,
    terminal_to_validate: Option<&TerminalPayload>,
) -> Result<RetainedParent, PostgresTerminalError> {
    let SourceAuthority::Schedule { outbox_id } = facts.authority else {
        return Err(PostgresTerminalError::InvalidSource);
    };
    if !(1..=MAX_EXACT_MS).contains(&outbox_id)
        || digest(facts.source_payload.as_bytes()) != facts.source_sha256
        || facts.source_payload.len() > native_step_state::terminal::MAX_INTERNAL_SOURCE_BYTES
    {
        return Err(PostgresTerminalError::InvalidSource);
    }
    let source = ScheduleSource::from_bytes(facts.source_payload.as_bytes())
        .map_err(|_| PostgresTerminalError::InvalidSource)?;
    if source
        .to_bytes()
        .map_err(|_| PostgresTerminalError::InvalidSource)?
        != facts.source_payload.as_bytes()
        || source.identity().run_id != Ulid::from_bytes(facts.run_id).to_string()
        || source.internal_batch().is_some()
        || source.batch_id().is_some()
    {
        return Err(PostgresTerminalError::InvalidSource);
    }
    let owner_rows = sqlx::query(
        "SELECT o.payload, o.prepared_payload, o.prepared_sha256, o.outcome,
                (o.completed_at IS NOT NULL) AS completed, o.recovery_halt,
                o.account_id, o.workspace_id, ro.owner, n.function_id AS status_function_id,
                n.event_internal_id, n.status, n.blocked_reason,
                fr.rust_row_id AS function_run_row_id, fr.run_id AS function_run_id,
                fr.function_id AS run_function_id, fr.function_version, fr.event_id AS run_event_id,
                fr.workspace_id::text AS run_workspace_id, fn.app_id
         FROM native_outbox o
         JOIN native_run_owners ro ON ro.outbox_id=o.id AND ro.run_id=$2
         JOIN native_run_status n ON n.run_id=$3
         JOIN function_runs fr ON fr.run_id=$3
         JOIN functions fn ON fn.id=fr.function_id
         WHERE o.id=$1 AND o.kind='schedule_run'
         FOR UPDATE OF o,ro,n,fr",
    )
    .bind(outbox_id)
    .bind(&source.identity().run_id)
    .bind(facts.run_id.as_slice())
    .fetch_all(&mut *tx)
    .await?;
    if owner_rows.len() != 1 {
        return Err(PostgresTerminalError::InvalidSource);
    }
    let row = &owner_rows[0];
    let stored_source: String = row.try_get("payload")?;
    let stored_prepared: Option<String> = row.try_get("prepared_payload")?;
    let stored_sha: Option<String> = row.try_get("prepared_sha256")?;
    let outcome: Option<String> = row.try_get("outcome")?;
    let completed: bool = row.try_get("completed")?;
    let recovery_halt: Option<String> = row.try_get("recovery_halt")?;
    let account: String = row.try_get("account_id")?;
    let workspace: String = row.try_get("workspace_id")?;
    let owner: String = row.try_get("owner")?;
    let status_function: String = row.try_get("status_function_id")?;
    let status_event: Vec<u8> = row.try_get("event_internal_id")?;
    let run_function: String = row.try_get("run_function_id")?;
    let function_run_id: Vec<u8> = row.try_get("function_run_id")?;
    let run_event: Vec<u8> = row.try_get("run_event_id")?;
    let version: i32 = row.try_get("function_version")?;
    let run_workspace: Option<String> = row.try_get("run_workspace_id")?;
    let app_id: Option<String> = row.try_get("app_id")?;
    if stored_source.as_bytes() != facts.source_payload.as_bytes()
        || stored_prepared.is_none()
        || stored_sha.as_deref() != Some(&facts.schedule_sha256)
        || outcome.as_deref() != Some("applied")
        || !completed
        || recovery_halt.is_some()
        || owner != "direct"
        || account != source.identity().account_id
        || workspace != source.identity().env_id
        || status_function != source.identity().function_id
        || run_function != source.identity().function_id
        || function_run_id.as_slice() != facts.run_id
        || status_event.as_slice()
            != Ulid::from_string(source.internal_event_id())
                .map_err(|_| PostgresTerminalError::InvalidSource)?
                .to_bytes()
        || run_event != status_event
        || i64::from(version) != i64::from(source.function().version)
        || run_workspace.as_deref() != Some(source.identity().env_id.as_str())
        || app_id.as_deref() != Some(source.identity().app_id.as_str())
    {
        return Err(PostgresTerminalError::InvalidSource);
    }
    let witness = PreparedScheduleV1::from_bytes(
        stored_prepared
            .as_deref()
            .ok_or(PostgresTerminalError::InvalidSource)?
            .as_bytes(),
        stored_sha
            .as_deref()
            .ok_or(PostgresTerminalError::InvalidSource)?,
    )
    .map_err(|_| PostgresTerminalError::InvalidSource)?;
    if witness.run_id() != source.identity().run_id
        || witness.source_digest() != facts.source_sha256
        || witness.digest() != facts.schedule_sha256
    {
        return Err(PostgresTerminalError::InvalidSource);
    }
    if let Some(terminal) = terminal_to_validate {
        let binding = terminal_binding_from_witness(facts.clone(), &witness)?;
        let parsed = TerminalPayload::from_bytes(terminal.as_bytes(), terminal.digest(), &binding)
            .map_err(|_| PostgresTerminalError::InvalidSource)?;
        if parsed.as_bytes() != terminal.as_bytes() {
            return Err(PostgresTerminalError::InvalidSource);
        }
    }
    let event = source
        .event()
        .map_err(|_| PostgresTerminalError::InvalidSource)?;
    let events = sqlx::query(
        "SELECT rust_row_id, internal_id, account_id, workspace_id, source, source_id,
                event_id, event_name, event_data, event_user, event_v,
                round(EXTRACT(EPOCH FROM event_ts) * 1000)::bigint AS event_ts_ms
         FROM events WHERE internal_id=$1 ORDER BY rust_row_id FOR UPDATE",
    )
    .bind(status_event.as_slice())
    .fetch_all(&mut *tx)
    .await?;
    let mut matching = Vec::new();
    for row in events {
        let internal: Option<Vec<u8>> = row.try_get("internal_id")?;
        let event_id: String = row.try_get("event_id")?;
        let name: String = row.try_get("event_name")?;
        let data: String = row.try_get("event_data")?;
        let user: String = row.try_get("event_user")?;
        let v: Option<String> = row.try_get("event_v")?;
        let event_ts_ms: i64 = row.try_get("event_ts_ms")?;
        let tenant: (
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        ) = (
            row.try_get("account_id")?,
            row.try_get("workspace_id")?,
            row.try_get("source")?,
            row.try_get("source_id")?,
        );
        if internal.as_deref() == Some(status_event.as_slice())
            && event_id == event.id
            && name == event.name
            && v == event.v
            && event_ts_ms == event.ts
            && tenant == (None, None, None, None)
            && crate::internal_source::stored_event_json_matches(&data, &event.data)
                .map_err(|_| PostgresTerminalError::InvalidSource)?
            && crate::internal_source::stored_event_json_matches(&user, &event.user)
                .map_err(|_| PostgresTerminalError::InvalidSource)?
        {
            matching.push(row.try_get::<i64, _>("rust_row_id")?);
        }
    }
    if matching.len() != 1 {
        return Err(PostgresTerminalError::InvalidSource);
    }
    let run_row_id: i64 = row.try_get("function_run_row_id")?;
    Ok(RetainedParent {
        source,
        facts,
        witness,
        run_row_id,
        event_row_id: matching[0],
    })
}

fn terminal_binding_from_witness(
    facts: SourceFacts,
    witness: &PreparedScheduleV1,
) -> Result<TerminalBinding, PostgresTerminalError> {
    let metadata_id = witness
        .metadata()
        .get("id")
        .cloned()
        .ok_or(PostgresTerminalError::InvalidSource)?;
    TerminalBinding::from_data(facts, metadata_id).map_err(|_| PostgresTerminalError::InvalidSource)
}

pub(crate) fn retained_parent_terminal_binding(
    parent: &RetainedParent,
) -> Result<TerminalBinding, PostgresTerminalError> {
    terminal_binding_from_witness(parent.facts.clone(), &parent.witness)
}

pub(crate) async fn load_generated_event_parent(
    tx: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<GeneratedEventParent, PostgresTerminalError> {
    let parent = load_parent(tx, terminal).await?;
    let parent_outbox_id = match &parent.facts.authority {
        SourceAuthority::Schedule { outbox_id } => *outbox_id,
        SourceAuthority::Adoption { .. } => return Err(PostgresTerminalError::InvalidSource),
    };
    let parent_event_internal_id = Ulid::from_string(parent.source.internal_event_id())
        .map_err(|_| PostgresTerminalError::InvalidSource)?
        .to_bytes();
    Ok(GeneratedEventParent {
        account_id: parent.source.identity().account_id.clone(),
        workspace_id: parent.source.identity().env_id.clone(),
        parent_run_id: parent.facts.run_id,
        parent_outbox_id,
        parent_event_internal_id,
    })
}

pub(crate) async fn consumed_cancel_rows(
    tx: &mut PgConnection,
    parent: &RetainedParent,
) -> Result<Vec<CancelPauseEvidence>, PostgresTerminalError> {
    let identity = parent.source.identity();
    let rows = sqlx::query(
        "SELECT p.step_id, p.trigger_event, p.resume_data, p.created_at_ms, p.expires_at_ms
         FROM native_pauses p
         JOIN native_run_status n ON n.run_id=$2 AND n.function_id=p.function_id
         JOIN function_runs fr ON fr.run_id=n.run_id AND fr.function_id=n.function_id
         JOIN functions fn ON fn.id=fr.function_id
         WHERE p.run_id=$1 AND p.function_id=$3 AND p.account_id=$4
           AND p.cancel=TRUE AND p.state='consumed' AND p.workspace_id=$7::text
           AND n.event_internal_id=$5 AND fr.event_id=$5 AND fr.function_version=$6
           AND fr.workspace_id=$7 AND fn.app_id=$8
         ORDER BY p.step_id FOR UPDATE OF p,n,fr",
    )
    .bind(&identity.run_id)
    .bind(parent.facts.run_id.as_slice())
    .bind(&identity.function_id)
    .bind(&identity.account_id)
    .bind(
        Ulid::from_string(parent.source.internal_event_id())
            .map_err(|_| PostgresTerminalError::InvalidSource)?
            .to_bytes()
            .as_slice(),
    )
    .bind(i64::from(parent.source.function().version))
    .bind(
        uuid::Uuid::parse_str(&identity.env_id)
            .map_err(|_| PostgresTerminalError::InvalidSource)?,
    )
    .bind(&identity.app_id)
    .fetch_all(&mut *tx)
    .await?;
    if rows.len() > 64 {
        return Err(PostgresTerminalError::InvalidSource);
    }
    rows.into_iter()
        .map(|row| {
            let trigger: String = row.try_get("trigger_event")?;
            let resume: Option<String> = row.try_get("resume_data")?;
            Ok(CancelPauseEvidence {
                step_id: row.try_get("step_id")?,
                trigger_sha256: digest(trigger.as_bytes()),
                resume_sha256: resume.as_deref().map(|value| digest(value.as_bytes())),
                created_at_ms: row.try_get("created_at_ms")?,
                expires_at_ms: row.try_get("expires_at_ms")?,
            })
        })
        .collect()
}

pub(crate) fn terminal_write(
    source: &ScheduleSource,
    witness: &PreparedScheduleV1,
    terminal: &TerminalPayload,
) -> Result<TerminalWrite, PostgresTerminalError> {
    let id: native_step_state::run_state::Identifier = serde_json::from_str(
        witness
            .metadata()
            .get("id")
            .ok_or(PostgresTerminalError::InvalidSource)?,
    )
    .map_err(|_| PostgresTerminalError::InvalidSource)?;
    let history_type = match terminal.payload().status {
        TerminalStatus::Completed => crate::history_store::HistoryType::FunctionCompleted,
        TerminalStatus::Failed => crate::history_store::HistoryType::FunctionFailed,
        TerminalStatus::Cancelled => crate::history_store::HistoryType::FunctionCancelled,
    };
    let mut history = crate::history_store::fact_from_source_item(
        source,
        &id,
        terminal.payload().attempt,
        terminal.payload().group_id.as_deref(),
        history_type,
    )
    .map_err(|_| PostgresTerminalError::InvalidSource)?;
    let t = terminal.payload();
    if t.status != TerminalStatus::Cancelled {
        let (output, raw_output, size_bytes) = if let Some(history_result) = &t.history_result {
            let size_bytes = history_result.raw_output.as_str().map_or_else(
                || serde_json::to_vec(&history_result.raw_output).map_or(0, |value| value.len()),
                |value| value.len(),
            );
            (
                history_result.output.clone(),
                history_result.raw_output.clone(),
                size_bytes,
            )
        } else {
            let raw_output = match &t.output {
                native_step_state::terminal::TerminalOutputV1::Object(raw)
                | native_step_state::terminal::TerminalOutputV1::RawJson(raw) => {
                    serde_json::from_str(raw)
                        .unwrap_or_else(|_| serde_json::Value::String(raw.clone()))
                }
                native_step_state::terminal::TerminalOutputV1::Text(text) => {
                    serde_json::Value::String(text.clone())
                }
                native_step_state::terminal::TerminalOutputV1::Absent
                | native_step_state::terminal::TerminalOutputV1::Empty => serde_json::Value::Null,
            };
            let size_bytes = match &t.output {
                native_step_state::terminal::TerminalOutputV1::Object(raw)
                | native_step_state::terminal::TerminalOutputV1::RawJson(raw) => raw.len(),
                native_step_state::terminal::TerminalOutputV1::Text(text) => text.len(),
                native_step_state::terminal::TerminalOutputV1::Absent
                | native_step_state::terminal::TerminalOutputV1::Empty => 0,
            };
            (t.finish_output.clone(), raw_output, size_bytes)
        };
        history.result = Some(crate::history_store::HistoryResult {
            duration_ms: 0,
            error_code: None,
            framework: None,
            response_headers: None,
            output,
            raw_output,
            platform: None,
            sdk_language: String::new(),
            sdk_version: String::new(),
            size_bytes: i64::try_from(size_bytes).unwrap_or(i64::MAX),
            stack: None,
        });
    }
    Ok(TerminalWrite {
        operation_key: format!(
            "function-terminal:{}:{}",
            source.identity().run_id,
            t.status.as_str()
        ),
        finish: TerminalFinish {
            run_id: Ulid::from_bytes(t.source.run_id),
            status: t.status,
            completed_step_count: 0,
            created_at: t.finished_at.clone(),
            created_at_ms: t.finished_at_ms,
            output: t.finish_output.clone(),
        },
        history,
    })
}

#[derive(Clone, Debug)]
pub(crate) struct TraceRef {
    pub(crate) trace_id: String,
    pub(crate) root_span_id: String,
    pub(crate) output_span_id: Option<String>,
}

async fn project_cancelled_trace(
    tx: &mut PgConnection,
    parent: &RetainedParent,
    terminal: &TerminalPayload,
) -> Result<TraceRef, PostgresTerminalError> {
    let identity = parent.source.identity();
    let trace_id = crate::run_trace::trace_id(&identity.run_id);
    let root_span_id = crate::run_trace::root_span_id(&identity.run_id);
    let queued_at = parent.source.scheduled_at_ms();
    let ended_at = terminal.payload().finished_at_ms;
    if queued_at < 0 || ended_at < queued_at || ended_at > MAX_EXACT_MS {
        return Err(PostgresTerminalError::InvalidSource);
    }
    let output = terminal.payload().finish_output.as_bytes().to_vec();
    let output_json = serde_json::from_str::<serde_json::Value>(&terminal.payload().finish_output)
        .unwrap_or_else(|_| serde_json::Value::String(terminal.payload().finish_output.clone()));
    let attrs = cancelled_trace_attributes(parent, terminal, &trace_id, &root_span_id);
    let trigger_ids = parent.source.internal_event_id().as_str();
    sqlx::query(
        "INSERT INTO trace_runs
         (run_id,account_id,workspace_id,app_id,function_id,trace_id,queued_at,started_at,ended_at,
          status,source_id,trigger_ids,output,is_debounce,batch_id,cron_schedule,has_ai)
         VALUES ($1,$2,$3,$4,$5,$6,$7,0,$8,$9,'',$10,$11,FALSE,NULL,NULL,FALSE)
         ON CONFLICT(run_id) DO NOTHING",
    )
    .bind(&identity.run_id)
    .bind(&identity.account_id)
    .bind(&identity.env_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(trace_id.as_bytes())
    .bind(queued_at)
    .bind(ended_at)
    .bind(crate::run_trace::RUN_CANCELLED)
    .bind(trigger_ids.as_bytes())
    .bind(&output)
    .execute(&mut *tx)
    .await?;
    let trace_update = sqlx::query(
        "UPDATE trace_runs SET status=$1, ended_at=$2, output=$3
         WHERE run_id=$4 AND account_id=$5 AND workspace_id=$6 AND app_id=$7 AND function_id=$8
           AND trace_id=$9 AND status IN ($10,$11,$1)
           AND (status <> $1 OR output IS NOT DISTINCT FROM $3)",
    )
    .bind(crate::run_trace::RUN_CANCELLED)
    .bind(ended_at)
    .bind(&output)
    .bind(&identity.run_id)
    .bind(&identity.account_id)
    .bind(&identity.env_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(trace_id.as_bytes())
    .bind(crate::run_trace::RUN_SCHEDULED)
    .bind(crate::run_trace::RUN_RUNNING)
    .execute(&mut *tx)
    .await?;
    if trace_update.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }

    sqlx::query(
        "INSERT INTO spans
         (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,dynamic_span_id,
          account_id,app_id,function_id,run_id,env_id,output,status,input,event_ids,is_deferred)
         VALUES ($1,$2,NULL,'executor.run',
          TIMESTAMP WITH TIME ZONE 'epoch' + ($3::double precision * INTERVAL '1 millisecond'),
          TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
          $5::jsonb,NULL,$1,$6,$7,$8,$9,$10,$11::jsonb,'Cancelled',NULL,NULL,FALSE)
         ON CONFLICT(trace_id,span_id) DO NOTHING",
    )
    .bind(&root_span_id)
    .bind(&trace_id)
    .bind(queued_at)
    .bind(ended_at)
    .bind(attrs.to_string())
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.env_id)
    .bind(output_json.to_string())
    .execute(&mut *tx)
    .await?;
    let span_update = sqlx::query(
        "UPDATE spans SET end_time=TIMESTAMP WITH TIME ZONE 'epoch' + ($1::double precision * INTERVAL '1 millisecond'),
          attributes=$2::jsonb, output=$3::jsonb, status='Cancelled'
         WHERE trace_id=$4 AND span_id=$5 AND parent_span_id IS NULL AND name='executor.run'
           AND dynamic_span_id=$5 AND account_id=$6 AND app_id=$7 AND function_id=$8
           AND run_id=$9 AND env_id=$10 AND status IN ('Queued','Running','Cancelled')
           AND (status <> 'Cancelled' OR (end_time=TIMESTAMP WITH TIME ZONE 'epoch' + ($1::double precision * INTERVAL '1 millisecond')
                AND attributes=$2::jsonb AND output=$3::jsonb))")
        .bind(ended_at).bind(attrs.to_string()).bind(output_json.to_string())
        .bind(&trace_id).bind(&root_span_id).bind(&identity.account_id).bind(&identity.app_id)
        .bind(&identity.function_id).bind(&identity.run_id).bind(&identity.env_id)
        .execute(&mut *tx).await?;
    if span_update.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(TraceRef {
        trace_id,
        root_span_id,
        output_span_id: None,
    })
}

async fn project_finished_trace(
    tx: &mut PgConnection,
    parent: &RetainedParent,
    terminal: &TerminalPayload,
) -> Result<TraceRef, PostgresTerminalError> {
    let identity = parent.source.identity();
    let trace_id = crate::run_trace::trace_id(&identity.run_id);
    let root_span_id = crate::run_trace::root_span_id(&identity.run_id);
    let queued_at = parent.source.scheduled_at_ms();
    let ended_at = terminal.payload().finished_at_ms;
    let status = terminal.payload().status;
    let (run_status, span_status) = match status {
        TerminalStatus::Completed => (crate::run_trace::RUN_COMPLETED, "Completed"),
        TerminalStatus::Failed => (crate::run_trace::RUN_FAILED, "Failed"),
        TerminalStatus::Cancelled => return Err(PostgresTerminalError::InvalidSource),
    };
    if queued_at < 0 || ended_at < queued_at || ended_at > MAX_EXACT_MS {
        return Err(PostgresTerminalError::InvalidSource);
    }
    let run = sqlx::query(
        "SELECT account_id,workspace_id,app_id,function_id,trace_id,queued_at,started_at,status,ended_at,trigger_ids
         FROM trace_runs WHERE run_id=$1 FOR UPDATE",
    )
    .bind(&identity.run_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let started_at: i64 = run.try_get("started_at")?;
    if run.try_get::<String, _>("account_id")? != identity.account_id
        || run.try_get::<String, _>("workspace_id")? != identity.env_id
        || run.try_get::<String, _>("app_id")? != identity.app_id
        || run.try_get::<String, _>("function_id")? != identity.function_id
        || run.try_get::<Vec<u8>, _>("trace_id")? != trace_id.as_bytes()
        || run.try_get::<i64, _>("queued_at")? != queued_at
        || started_at < queued_at
        || started_at > ended_at
        || run.try_get::<i32, _>("status")? != crate::run_trace::RUN_RUNNING as i32
        || run.try_get::<Vec<u8>, _>("trigger_ids")? != parent.source.internal_event_id().as_bytes()
    {
        return Err(PostgresTerminalError::Conflict);
    }

    let root = sqlx::query(
        "SELECT span_id,parent_span_id,name,dynamic_span_id,account_id,app_id,function_id,run_id,env_id,status
         FROM spans WHERE trace_id=$1 AND span_id=$2 FOR UPDATE",
    )
    .bind(&trace_id)
    .bind(&root_span_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    if root.try_get::<String, _>("span_id")? != root_span_id
        || root
            .try_get::<Option<String>, _>("parent_span_id")?
            .is_some()
        || root.try_get::<String, _>("name")? != "executor.run"
        || root
            .try_get::<Option<String>, _>("dynamic_span_id")?
            .as_deref()
            != Some(root_span_id.as_str())
        || root.try_get::<String, _>("account_id")? != identity.account_id
        || root.try_get::<String, _>("app_id")? != identity.app_id
        || root.try_get::<String, _>("function_id")? != identity.function_id
        || root.try_get::<String, _>("run_id")? != identity.run_id
        || root.try_get::<String, _>("env_id")? != identity.env_id
        || root.try_get::<Option<String>, _>("status")?.as_deref() != Some("Running")
    {
        return Err(PostgresTerminalError::Conflict);
    }

    let output = terminal.payload().finish_output.as_bytes().to_vec();
    let output_json = serde_json::from_str::<serde_json::Value>(&terminal.payload().finish_output)
        .unwrap_or_else(|_| serde_json::Value::String(terminal.payload().finish_output.clone()));
    let root_attributes = serde_json::json!({
        "dynamic.status": span_status,
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.env_id,
        "queued_at": queued_at,
        "started_at": started_at,
        "ended_at": ended_at,
        "output.id": crate::run_trace::span_output_id(&identity.run_id, &trace_id, &root_span_id),
    });
    let trace_update = sqlx::query(
        "UPDATE trace_runs SET status=$1,ended_at=$2,output=$3
         WHERE run_id=$4 AND account_id=$5 AND workspace_id=$6 AND app_id=$7 AND function_id=$8
           AND trace_id=$9 AND status=$10",
    )
    .bind(run_status)
    .bind(ended_at)
    .bind(&output)
    .bind(&identity.run_id)
    .bind(&identity.account_id)
    .bind(&identity.env_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(trace_id.as_bytes())
    .bind(crate::run_trace::RUN_RUNNING)
    .execute(&mut *tx)
    .await?;
    if trace_update.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
    let root_update = sqlx::query(
        "UPDATE spans SET end_time=TIMESTAMP WITH TIME ZONE 'epoch' + ($1::double precision * INTERVAL '1 millisecond'),
             attributes=COALESCE(attributes,'{}'::jsonb) || $2::jsonb,output=$3::jsonb,status=$4
         WHERE trace_id=$5 AND span_id=$6 AND parent_span_id IS NULL AND name='executor.run'
           AND dynamic_span_id=$6 AND account_id=$7 AND app_id=$8 AND function_id=$9
           AND run_id=$10 AND env_id=$11 AND status='Running'",
    )
    .bind(ended_at)
    .bind(root_attributes.to_string())
    .bind(output_json.to_string())
    .bind(span_status)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.env_id)
    .execute(&mut *tx)
    .await?;
    if root_update.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }

    let final_output = crate::run_trace::finalization_output(
        run_status,
        terminal.payload().finish_output.as_bytes(),
        terminal.payload().error_json.as_deref().map(str::as_bytes),
    )?;
    let expected_final_output: serde_json::Value =
        serde_json::from_str(&final_output).map_err(|_| PostgresTerminalError::InvalidSource)?;
    let execution_proof = ExecutionOutputSpanProof {
        parent,
        terminal,
        trace_id: &trace_id,
        root_span_id: &root_span_id,
        span_status,
        expected_output: &expected_final_output,
    };
    let finalization_proof = FinalizationSpanProof {
        parent,
        trace_id: &trace_id,
        root_span_id: &root_span_id,
        span_status,
        queued_at,
        ended_at,
        expected_output: &expected_final_output,
    };
    let output_span_id = match terminal.payload().group_id.as_deref() {
        Some(group_id) => {
            let attempt = u32::try_from(terminal.payload().attempt)
                .map_err(|_| PostgresTerminalError::Conflict)?;
            let execution_span_id = crate::run_trace::execution_attempt_span_id(group_id, attempt);
            let is_output =
                verify_execution_output_span(tx, &execution_proof, &execution_span_id).await?;
            if is_output {
                let has_finalization: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM spans WHERE run_id=$1 AND trace_id=$2 AND name='Finalization')",
                )
                .bind(&identity.run_id)
                .bind(&trace_id)
                .fetch_one(&mut *tx)
                .await?;
                if has_finalization {
                    return Err(PostgresTerminalError::Conflict);
                }
                execution_span_id
            } else {
                project_finalization_output_span(tx, &finalization_proof).await?
            }
        }
        None => project_finalization_output_span(tx, &finalization_proof).await?,
    };

    Ok(TraceRef {
        trace_id,
        root_span_id,
        output_span_id: Some(output_span_id),
    })
}

async fn project_finalization_output_span(
    tx: &mut PgConnection,
    proof: &FinalizationSpanProof<'_>,
) -> Result<String, PostgresTerminalError> {
    let parent = proof.parent;
    let trace_id = proof.trace_id;
    let root_span_id = proof.root_span_id;
    let span_status = proof.span_status;
    let queued_at = proof.queued_at;
    let ended_at = proof.ended_at;
    let expected_output = proof.expected_output;
    let identity = parent.source.identity();
    let span_id = crate::run_trace::finalization_span_id(&identity.run_id);
    let output_id = crate::run_trace::span_output_id(&identity.run_id, trace_id, &span_id);
    let attributes = serde_json::json!({
        "dynamic.status": span_status,
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.env_id,
        "is.function.output": true,
        "step.attempt": 0,
        "queued_at": queued_at,
        "started_at": queued_at,
        "ended_at": ended_at,
        "output.id": output_id,
    });
    let other_finalization: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM spans WHERE run_id=$1 AND trace_id=$2 AND name='Finalization' AND span_id<>$3)",
    )
    .bind(&identity.run_id)
    .bind(trace_id)
    .bind(&span_id)
    .fetch_one(&mut *tx)
    .await?;
    if other_finalization {
        return Err(PostgresTerminalError::Conflict);
    }
    sqlx::query(
        "INSERT INTO spans
         (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,dynamic_span_id,
          account_id,app_id,function_id,run_id,env_id,output,status,input,event_ids,is_deferred)
         VALUES ($1,$2,$3,'Finalization',
           TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
           TIMESTAMP WITH TIME ZONE 'epoch' + ($5::double precision * INTERVAL '1 millisecond'),
           $6::jsonb,NULL,$1,$7,$8,$9,$10,$11,$12::jsonb,$13,NULL,NULL,FALSE)
         ON CONFLICT(trace_id,span_id) DO NOTHING",
    )
    .bind(&span_id)
    .bind(trace_id)
    .bind(root_span_id)
    .bind(queued_at)
    .bind(ended_at)
    .bind(attributes.to_string())
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.env_id)
    .bind(expected_output.to_string())
    .bind(span_status)
    .execute(&mut *tx)
    .await?;
    verify_finalization_output_span(tx, proof, &span_id).await?;
    Ok(span_id)
}

async fn verify_finalization_output_span(
    tx: &mut PgConnection,
    proof: &FinalizationSpanProof<'_>,
    span_id: &str,
) -> Result<(), PostgresTerminalError> {
    let parent = proof.parent;
    let trace_id = proof.trace_id;
    let root_span_id = proof.root_span_id;
    let span_status = proof.span_status;
    let queued_at = proof.queued_at;
    let ended_at = proof.ended_at;
    let expected_output = proof.expected_output;
    let identity = parent.source.identity();
    let row = sqlx::query(
        "SELECT span_id,trace_id,parent_span_id,name,dynamic_span_id,account_id,app_id,function_id,
                run_id,env_id,status,output::text AS output_json,attributes::text AS attributes_json,
                round(EXTRACT(EPOCH FROM start_time)*1000)::bigint AS start_time_ms,
                round(EXTRACT(EPOCH FROM end_time)*1000)::bigint AS end_time_ms
         FROM spans WHERE trace_id=$1 AND span_id=$2 FOR UPDATE",
    )
    .bind(trace_id)
    .bind(span_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let output: serde_json::Value = serde_json::from_str(&row.try_get::<String, _>("output_json")?)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    let attributes: serde_json::Value =
        serde_json::from_str(&row.try_get::<String, _>("attributes_json")?)
            .map_err(|_| PostgresTerminalError::Conflict)?;
    let expected_attributes = serde_json::json!({
        "dynamic.status": span_status,
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.env_id,
        "is.function.output": true,
        "step.attempt": 0,
        "queued_at": queued_at,
        "started_at": queued_at,
        "ended_at": ended_at,
        "output.id": crate::run_trace::span_output_id(&identity.run_id, trace_id, span_id),
    });
    if row.try_get::<String, _>("span_id")? != span_id
        || row.try_get::<String, _>("trace_id")? != trace_id
        || row
            .try_get::<Option<String>, _>("parent_span_id")?
            .as_deref()
            != Some(root_span_id)
        || row.try_get::<String, _>("name")? != "Finalization"
        || row
            .try_get::<Option<String>, _>("dynamic_span_id")?
            .as_deref()
            != Some(span_id)
        || row.try_get::<String, _>("account_id")? != identity.account_id
        || row.try_get::<String, _>("app_id")? != identity.app_id
        || row.try_get::<String, _>("function_id")? != identity.function_id
        || row.try_get::<String, _>("run_id")? != identity.run_id
        || row.try_get::<String, _>("env_id")? != identity.env_id
        || row.try_get::<Option<String>, _>("status")?.as_deref() != Some(span_status)
        || output != *expected_output
        || attributes != expected_attributes
        || row.try_get::<i64, _>("start_time_ms")? != queued_at
        || row.try_get::<i64, _>("end_time_ms")? != ended_at
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

async fn verify_execution_output_span(
    tx: &mut PgConnection,
    proof: &ExecutionOutputSpanProof<'_>,
    span_id: &str,
) -> Result<bool, PostgresTerminalError> {
    let parent = proof.parent;
    let terminal = proof.terminal;
    let trace_id = proof.trace_id;
    let root_span_id = proof.root_span_id;
    let span_status = proof.span_status;
    let expected_output = proof.expected_output;
    let identity = parent.source.identity();
    let Some(row) = sqlx::query(
        "SELECT span_id,trace_id,parent_span_id,name,dynamic_span_id,account_id,app_id,function_id,
                run_id,env_id,status,output::text AS output_json,attributes::text AS attributes_json,
                round(EXTRACT(EPOCH FROM start_time)*1000)::bigint AS start_time_ms,
                round(EXTRACT(EPOCH FROM end_time)*1000)::bigint AS end_time_ms
         FROM spans WHERE trace_id=$1 AND span_id=$2 FOR UPDATE",
    )
    .bind(trace_id)
    .bind(span_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(false);
    };
    let output: Option<String> = row.try_get("output_json")?;
    let output = output
        .map(|value| serde_json::from_str::<serde_json::Value>(&value))
        .transpose()
        .map_err(|_| PostgresTerminalError::Conflict)?;
    let attributes: serde_json::Value =
        serde_json::from_str(&row.try_get::<String, _>("attributes_json")?)
            .map_err(|_| PostgresTerminalError::Conflict)?;
    let group_id = terminal
        .payload()
        .group_id
        .as_deref()
        .ok_or(PostgresTerminalError::Conflict)?;
    let attempt = terminal.payload().attempt;
    let output_id = crate::run_trace::span_output_id(&identity.run_id, trace_id, span_id);
    let is_function_output = match attributes.get("is.function.output") {
        None => false,
        Some(serde_json::Value::Bool(is_output)) => *is_output,
        Some(_) => return Err(PostgresTerminalError::Conflict),
    };
    let parent_span_id: Option<String> = row.try_get("parent_span_id")?;
    let start_time_ms: i64 = row.try_get("start_time_ms")?;
    let end_time_ms: i64 = row.try_get("end_time_ms")?;
    let stored_status: Option<String> = row.try_get("status")?;
    let output_id_matches = match (&output, attributes.get("output.id")) {
        (Some(_), Some(serde_json::Value::String(stored))) => stored == &output_id,
        (None, None) => true,
        _ => false,
    };
    if row.try_get::<String, _>("span_id")? != span_id
        || row.try_get::<String, _>("trace_id")? != trace_id
        || row.try_get::<String, _>("name")? != "executor.execution"
        || row
            .try_get::<Option<String>, _>("dynamic_span_id")?
            .as_deref()
            != Some(span_id)
        || row.try_get::<String, _>("account_id")? != identity.account_id
        || row.try_get::<String, _>("app_id")? != identity.app_id
        || row.try_get::<String, _>("function_id")? != identity.function_id
        || row.try_get::<String, _>("run_id")? != identity.run_id
        || row.try_get::<String, _>("env_id")? != identity.env_id
        || attributes.get("run.id").and_then(serde_json::Value::as_str)
            != Some(identity.run_id.as_str())
        || attributes
            .get("function.id")
            .and_then(serde_json::Value::as_str)
            != Some(identity.function_id.as_str())
        || attributes.get("app.id").and_then(serde_json::Value::as_str)
            != Some(identity.app_id.as_str())
        || attributes
            .get("account.id")
            .and_then(serde_json::Value::as_str)
            != Some(identity.account_id.as_str())
        || attributes.get("env.id").and_then(serde_json::Value::as_str)
            != Some(identity.env_id.as_str())
        || attributes
            .get("group.id")
            .and_then(serde_json::Value::as_str)
            != Some(group_id)
        || attributes
            .get("step.attempt")
            .and_then(serde_json::Value::as_i64)
            != Some(attempt)
        || !output_id_matches
        || attributes
            .get("started_at")
            .and_then(serde_json::Value::as_i64)
            != Some(start_time_ms)
        || attributes
            .get("ended_at")
            .and_then(serde_json::Value::as_i64)
            != Some(end_time_ms)
        || parent_span_id.is_none()
        || start_time_ms < parent.source.scheduled_at_ms()
        || end_time_ms < start_time_ms
        || end_time_ms > terminal.payload().finished_at_ms
        || !matches!(
            stored_status.as_deref(),
            Some("Completed" | "Errored" | "Failed")
        )
        || attributes
            .get("dynamic.status")
            .and_then(serde_json::Value::as_str)
            != stored_status.as_deref()
        || (is_function_output && output.is_none())
        || (is_function_output
            && (stored_status.as_deref() != Some(span_status)
                || attributes
                    .get("dynamic.status")
                    .and_then(serde_json::Value::as_str)
                    != Some(span_status)
                || output.as_ref() != Some(expected_output)))
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let Some(parent_span_id) = parent_span_id else {
        return Err(PostgresTerminalError::Conflict);
    };
    let parent_row = sqlx::query(
        "SELECT span_id,parent_span_id,name,account_id,app_id,function_id,run_id,env_id,
                attributes::text AS attributes_json
         FROM spans WHERE trace_id=$1 AND span_id=$2",
    )
    .bind(trace_id)
    .bind(&parent_span_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let parent_attributes: serde_json::Value =
        serde_json::from_str(&parent_row.try_get::<String, _>("attributes_json")?)
            .map_err(|_| PostgresTerminalError::Conflict)?;
    if parent_row.try_get::<String, _>("span_id")? != parent_span_id
        || parent_row
            .try_get::<Option<String>, _>("parent_span_id")?
            .as_deref()
            != Some(root_span_id)
        || parent_row.try_get::<String, _>("name")? != "executor.step.discovery"
        || parent_row.try_get::<String, _>("account_id")? != identity.account_id
        || parent_row.try_get::<String, _>("app_id")? != identity.app_id
        || parent_row.try_get::<String, _>("function_id")? != identity.function_id
        || parent_row.try_get::<String, _>("run_id")? != identity.run_id
        || parent_row.try_get::<String, _>("env_id")? != identity.env_id
        || parent_attributes
            .get("group.id")
            .and_then(serde_json::Value::as_str)
            != Some(group_id)
        || parent_attributes
            .get("direct.execution.group")
            .and_then(serde_json::Value::as_bool)
            != Some(true)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(is_function_output)
}

fn cancelled_trace_attributes(
    parent: &RetainedParent,
    terminal: &TerminalPayload,
    trace_id: &str,
    root_span_id: &str,
) -> serde_json::Value {
    let identity = parent.source.identity();
    serde_json::json!({
        "dynamic.status":"Cancelled", "run.id":identity.run_id,
        "function.id":identity.function_id, "app.id":identity.app_id,
        "account.id":identity.account_id, "env.id":identity.env_id,
        "queued_at":parent.source.scheduled_at_ms(),
        "ended_at":terminal.payload().finished_at_ms,
        "output.id":crate::run_trace::span_output_id(&identity.run_id, trace_id, root_span_id),
    })
}

pub(crate) fn expected_links(
    parent: &RetainedParent,
    finish_row_id: i64,
    pauses: &[CancelPauseEvidence],
    trace: &TraceRef,
) -> Vec<Link> {
    let run = parent.facts.run_id.to_vec();
    let run_id = parent.source.identity().run_id.clone();
    let outbox_id = match parent.facts.authority {
        SourceAuthority::Schedule { outbox_id } => outbox_id,
        _ => 0,
    };
    let mut links = vec![
        Link {
            kind: "source".into(),
            role: "parent".into(),
            source_outbox_id: Some(outbox_id),
            status_run_id: None,
            run_row_id: None,
            event_row_id: None,
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        },
        Link {
            kind: "status".into(),
            role: "parent".into(),
            source_outbox_id: None,
            status_run_id: Some(run.clone()),
            run_row_id: None,
            event_row_id: None,
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        },
        Link {
            kind: "run".into(),
            role: "parent".into(),
            source_outbox_id: None,
            status_run_id: None,
            run_row_id: Some(parent.run_row_id),
            event_row_id: None,
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        },
        Link {
            kind: "event".into(),
            role: "parent".into(),
            source_outbox_id: None,
            status_run_id: None,
            run_row_id: None,
            event_row_id: Some(parent.event_row_id),
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        },
        Link {
            kind: "finish".into(),
            role: "finish".into(),
            source_outbox_id: None,
            status_run_id: None,
            run_row_id: None,
            event_row_id: None,
            finish_row_id: Some(finish_row_id),
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        },
        Link {
            kind: "trace_run".into(),
            role: "terminal".into(),
            source_outbox_id: None,
            status_run_id: None,
            run_row_id: None,
            event_row_id: None,
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: Some(run_id.clone()),
            trace_id: None,
            span_id: None,
        },
        Link {
            kind: "trace_root".into(),
            role: "terminal".into(),
            source_outbox_id: None,
            status_run_id: None,
            run_row_id: None,
            event_row_id: None,
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: Some(trace.trace_id.clone()),
            span_id: Some(trace.root_span_id.clone()),
        },
    ];
    links.extend(pauses.iter().map(|pause| Link {
        kind: "pause".into(),
        role: format!("cancel:{}", pause.step_id),
        source_outbox_id: None,
        status_run_id: None,
        run_row_id: None,
        event_row_id: None,
        finish_row_id: None,
        pause_run_id: Some(run_id.clone()),
        pause_step_id: Some(pause.step_id.clone()),
        trace_run_id: None,
        trace_id: None,
        span_id: None,
    }));
    links.sort_by(|a, b| (&a.kind, &a.role).cmp(&(&b.kind, &b.role)));
    links
}

async fn insert_links(
    tx: &mut PgConnection,
    receipt_run_id: &[u8; 16],
    links: &[Link],
) -> Result<(), PostgresTerminalError> {
    for link in links {
        sqlx::query(
            "INSERT INTO native_terminal_links
             (receipt_run_id,kind,role,source_outbox_id,status_run_id,run_row_id,event_row_id,finish_row_id,
              pause_run_id,pause_step_id,trace_run_id,trace_id,span_id)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)")
            .bind(receipt_run_id.as_slice()).bind(&link.kind).bind(&link.role)
            .bind(link.source_outbox_id).bind(&link.status_run_id).bind(link.run_row_id)
            .bind(link.event_row_id).bind(link.finish_row_id).bind(&link.pause_run_id)
            .bind(&link.pause_step_id).bind(&link.trace_run_id).bind(&link.trace_id)
            .bind(&link.span_id).execute(&mut *tx).await?;
    }
    Ok(())
}

pub(crate) async fn read_links(
    tx: &mut PgConnection,
    run_id: &[u8; 16],
) -> Result<Vec<Link>, PostgresTerminalError> {
    let rows = sqlx::query(
        "SELECT kind,role,source_outbox_id,status_run_id,run_row_id,event_row_id,finish_row_id,
                pause_run_id,pause_step_id,rtrim(trace_run_id::text) AS trace_run_id,trace_id,span_id
         FROM native_terminal_links WHERE receipt_run_id=$1 ORDER BY kind,role")
        .bind(run_id.as_slice()).fetch_all(&mut *tx).await?;
    rows.into_iter()
        .map(|row| {
            Ok(Link {
                kind: row.try_get("kind")?,
                role: row.try_get("role")?,
                source_outbox_id: row.try_get("source_outbox_id")?,
                status_run_id: row.try_get("status_run_id")?,
                run_row_id: row.try_get("run_row_id")?,
                event_row_id: row.try_get("event_row_id")?,
                finish_row_id: row.try_get("finish_row_id")?,
                pause_run_id: row.try_get("pause_run_id")?,
                pause_step_id: row.try_get("pause_step_id")?,
                trace_run_id: row.try_get("trace_run_id")?,
                trace_id: row.try_get("trace_id")?,
                span_id: row.try_get("span_id")?,
            })
        })
        .collect()
}

async fn validate_sealed_receipt(
    tx: &mut PgConnection,
    validation: &SealedReceiptValidation<'_>,
) -> Result<(), PostgresTerminalError> {
    let terminal = validation.terminal;
    let parent = validation.parent;
    let pauses = validation.pauses;
    let receipt_id = validation.receipt_id;
    let evidence = validation.evidence;
    let binding = validation.binding;
    let links = validation.links;
    let row = sqlx::query(
        "SELECT f.receipt_id,f.payload,f.payload_sha256,f.match_evidence,f.match_evidence_sha256,
                f.receipt_binding,f.receipt_binding_sha256,a.sealed,a.legacy_unknown,
                a.source_outbox_id,a.source_sha256,a.schedule_sha256,a.terminal_sha256,a.evidence_sha256
         FROM native_finalizations f JOIN native_terminal_anchors a
           ON a.run_id=f.run_id AND a.receipt_id=f.receipt_id WHERE f.run_id=$1")
        .bind(parent.facts.run_id.as_slice()).fetch_optional(&mut *tx).await?
        .ok_or(PostgresTerminalError::Conflict)?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let match_evidence: Option<Vec<u8>> = row.try_get("match_evidence")?;
    let stored_binding: Option<Vec<u8>> = row.try_get("receipt_binding")?;
    let stored_binding_sha: Option<String> = row.try_get("receipt_binding_sha256")?;
    let evidence_sha =
        digest(&serde_json::to_vec(evidence).map_err(|_| PostgresTerminalError::InvalidSource)?);
    if row.try_get::<i64, _>("receipt_id")? != receipt_id
        || payload != terminal.as_bytes()
        || row.try_get::<String, _>("payload_sha256")? != terminal.digest()
        || match_evidence.as_deref()
            != Some(
                serde_json::to_vec(evidence)
                    .map_err(|_| PostgresTerminalError::InvalidSource)?
                    .as_slice(),
            )
        || row.try_get::<String, _>("match_evidence_sha256")? != evidence_sha
        || stored_binding.as_deref() != Some(binding.as_bytes())
        || stored_binding_sha.as_deref() != Some(binding.digest())
        || !row.try_get::<bool, _>("sealed")?
        || row.try_get::<bool, _>("legacy_unknown")?
        || row.try_get::<i64, _>("source_outbox_id")? != evidence.outbox_id
        || row.try_get::<String, _>("source_sha256")? != parent.facts.source_sha256
        || row.try_get::<String, _>("schedule_sha256")? != parent.facts.schedule_sha256
        || row.try_get::<String, _>("terminal_sha256")? != terminal.digest()
        || row.try_get::<String, _>("evidence_sha256")? != evidence_sha
        || pauses != evidence.cancel_pauses
        || read_links(tx, &parent.facts.run_id).await? != links
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

async fn verify_replay(
    tx: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    pauses: &[CancelPauseEvidence],
    row: sqlx::postgres::PgRow,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    let receipt_id: i64 = row.try_get("receipt_id")?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let payload_sha: String = row.try_get("payload_sha256")?;
    let evidence_bytes: Vec<u8> = row.try_get("match_evidence")?;
    let evidence_sha: String = row.try_get("match_evidence_sha256")?;
    let proof_bytes: Vec<u8> = row.try_get("receipt_binding")?;
    let proof_sha: String = row.try_get("receipt_binding_sha256")?;
    if payload != terminal.as_bytes()
        || payload_sha != terminal.digest()
        || digest(&evidence_bytes) != evidence_sha
        || digest(&proof_bytes) != proof_sha
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let evidence: TerminalProjectionEvidenceV1 =
        serde_json::from_slice(&evidence_bytes).map_err(|_| PostgresTerminalError::Conflict)?;
    if serde_json::to_vec(&evidence).map_err(|_| PostgresTerminalError::Conflict)? != evidence_bytes
        || evidence.v != 1
        || evidence.terminal_sha256 != terminal.digest()
        || evidence.source_sha256 != parent.facts.source_sha256
        || evidence.schedule_sha256 != parent.facts.schedule_sha256
        || evidence.run_id != parent.source.identity().run_id
        || evidence.outbox_id != source_outbox_id(&parent.facts)?
        || evidence.function_run_row_id != parent.run_row_id
        || evidence.event_row_id != parent.event_row_id
        || evidence.cancel_pauses != pauses
        || evidence.trace_id != crate::run_trace::trace_id(&evidence.run_id)
        || evidence.root_span_id != crate::run_trace::root_span_id(&evidence.run_id)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let binding = TerminalReceiptBinding::from_bytes(&proof_bytes, &proof_sha)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    if binding.data().receipt_rowid != receipt_id
        || binding.data().parent_run_id != evidence.run_id
        || binding.data().parent_outbox_id != evidence.outbox_id
        || binding.data().source_sha256 != evidence.source_sha256
        || binding.data().schedule_sha256 != evidence.schedule_sha256
        || binding.data().terminal_sha256 != terminal.digest()
        || binding.data().finished_at_ms != terminal.payload().finished_at_ms
        || binding.data().evidence_sha256 != evidence_sha
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let trace = TraceRef {
        trace_id: evidence.trace_id.clone(),
        root_span_id: evidence.root_span_id.clone(),
        output_span_id: evidence.trace_output_span_id.clone(),
    };
    if terminal.payload().status == TerminalStatus::Cancelled {
        if pauses.is_empty() {
            return Err(PostgresTerminalError::Conflict);
        }
        verify_cancelled_trace(tx, parent, terminal, &trace).await?;
    } else {
        if !pauses.is_empty() || !evidence.cancel_pauses.is_empty() {
            return Err(PostgresTerminalError::Conflict);
        }
        verify_finished_trace(tx, parent, terminal, &trace).await?;
    }
    let finish_row_id = evidence.finish_row_id;
    let links = expected_links(parent, finish_row_id, pauses, &trace);
    validate_sealed_receipt(
        tx,
        &SealedReceiptValidation {
            terminal,
            parent,
            pauses,
            receipt_id,
            evidence: &evidence,
            binding: &binding,
            links: &links,
        },
    )
    .await?;
    PostgresHistoryTerminalRepository
        .write_terminal(
            tx,
            &terminal_write(&parent.source, &parent.witness, terminal)?,
        )
        .await?;
    Ok(PostgresConfirmedTerminal {
        terminal: terminal.clone(),
        receipt_id,
        binding,
        replayed: true,
    })
}

pub(crate) async fn verify_finished_trace(
    tx: &mut PgConnection,
    parent: &RetainedParent,
    terminal: &TerminalPayload,
    trace: &TraceRef,
) -> Result<(), PostgresTerminalError> {
    let identity = parent.source.identity();
    let (run_status, span_status) = match terminal.payload().status {
        TerminalStatus::Completed => (crate::run_trace::RUN_COMPLETED, "Completed"),
        TerminalStatus::Failed => (crate::run_trace::RUN_FAILED, "Failed"),
        TerminalStatus::Cancelled => return Err(PostgresTerminalError::Conflict),
    };
    let run = sqlx::query(
        "SELECT account_id,workspace_id,app_id,function_id,trace_id,status,output,queued_at,ended_at,trigger_ids
         FROM trace_runs WHERE run_id=$1",
    )
    .bind(&identity.run_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let output: Option<Vec<u8>> = run.try_get("output")?;
    if run.try_get::<String, _>("account_id")? != identity.account_id
        || run.try_get::<String, _>("workspace_id")? != identity.env_id
        || run.try_get::<String, _>("app_id")? != identity.app_id
        || run.try_get::<String, _>("function_id")? != identity.function_id
        || run.try_get::<Vec<u8>, _>("trace_id")? != trace.trace_id.as_bytes()
        || run.try_get::<i32, _>("status")? != run_status as i32
        || output.as_deref() != Some(terminal.payload().finish_output.as_bytes())
        || run.try_get::<i64, _>("queued_at")? != parent.source.scheduled_at_ms()
        || run.try_get::<i64, _>("ended_at")? != terminal.payload().finished_at_ms
        || run.try_get::<Vec<u8>, _>("trigger_ids")? != parent.source.internal_event_id().as_bytes()
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let span = sqlx::query(
        "SELECT span_id,trace_id,parent_span_id,name,dynamic_span_id,account_id,app_id,function_id,
                run_id,env_id,status,output::text AS output_json,attributes::text AS attributes_json,
                round(EXTRACT(EPOCH FROM end_time)*1000)::bigint AS end_time_ms
         FROM spans WHERE trace_id=$1 AND span_id=$2",
    )
    .bind(&trace.trace_id)
    .bind(&trace.root_span_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let output_json: Option<String> = span.try_get("output_json")?;
    let stored_output = output_json
        .map(|value| serde_json::from_str::<serde_json::Value>(&value))
        .transpose()
        .map_err(|_| PostgresTerminalError::Conflict)?;
    let expected_output: serde_json::Value =
        serde_json::from_str(&terminal.payload().finish_output).unwrap_or_else(|_| {
            serde_json::Value::String(terminal.payload().finish_output.clone())
        });
    let attrs_json: Option<String> = span.try_get("attributes_json")?;
    let attrs = attrs_json
        .map(|value| serde_json::from_str::<serde_json::Value>(&value))
        .transpose()
        .map_err(|_| PostgresTerminalError::Conflict)?
        .ok_or(PostgresTerminalError::Conflict)?;
    let expected_output_id =
        crate::run_trace::span_output_id(&identity.run_id, &trace.trace_id, &trace.root_span_id);
    if span.try_get::<String, _>("span_id")? != trace.root_span_id
        || span.try_get::<String, _>("trace_id")? != trace.trace_id
        || span
            .try_get::<Option<String>, _>("parent_span_id")?
            .is_some()
        || span.try_get::<String, _>("name")? != "executor.run"
        || span
            .try_get::<Option<String>, _>("dynamic_span_id")?
            .as_deref()
            != Some(trace.root_span_id.as_str())
        || span.try_get::<String, _>("account_id")? != identity.account_id
        || span.try_get::<String, _>("app_id")? != identity.app_id
        || span.try_get::<String, _>("function_id")? != identity.function_id
        || span.try_get::<String, _>("run_id")? != identity.run_id
        || span.try_get::<String, _>("env_id")? != identity.env_id
        || span.try_get::<Option<String>, _>("status")?.as_deref() != Some(span_status)
        || stored_output.as_ref() != Some(&expected_output)
        || span.try_get::<i64, _>("end_time_ms")? != terminal.payload().finished_at_ms
        || attrs
            .get("dynamic.status")
            .and_then(serde_json::Value::as_str)
            != Some(span_status)
        || attrs.get("run.id").and_then(serde_json::Value::as_str) != Some(identity.run_id.as_str())
        || attrs.get("output.id").and_then(serde_json::Value::as_str)
            != Some(expected_output_id.as_str())
        || attrs.get("ended_at").and_then(serde_json::Value::as_i64)
            != Some(terminal.payload().finished_at_ms)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let output_span_id = trace
        .output_span_id
        .as_deref()
        .ok_or(PostgresTerminalError::Conflict)?;
    let final_output = crate::run_trace::finalization_output(
        run_status,
        terminal.payload().finish_output.as_bytes(),
        terminal.payload().error_json.as_deref().map(str::as_bytes),
    )?;
    let expected_final_output: serde_json::Value =
        serde_json::from_str(&final_output).map_err(|_| PostgresTerminalError::InvalidSource)?;
    let execution_proof = ExecutionOutputSpanProof {
        parent,
        terminal,
        trace_id: &trace.trace_id,
        root_span_id: &trace.root_span_id,
        span_status,
        expected_output: &expected_final_output,
    };
    let finalization_proof = FinalizationSpanProof {
        parent,
        trace_id: &trace.trace_id,
        root_span_id: &trace.root_span_id,
        span_status,
        queued_at: parent.source.scheduled_at_ms(),
        ended_at: terminal.payload().finished_at_ms,
        expected_output: &expected_final_output,
    };
    let current_execution_span = terminal
        .payload()
        .group_id
        .as_deref()
        .map(|group_id| {
            u32::try_from(terminal.payload().attempt)
                .map(|attempt| crate::run_trace::execution_attempt_span_id(group_id, attempt))
                .map_err(|_| PostgresTerminalError::Conflict)
        })
        .transpose()?;
    let canonical_finalization_span = crate::run_trace::finalization_span_id(&identity.run_id);
    if Some(output_span_id) == current_execution_span.as_deref() {
        if !verify_execution_output_span(tx, &execution_proof, output_span_id).await? {
            return Err(PostgresTerminalError::Conflict);
        }
        let has_finalization: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM spans WHERE run_id=$1 AND trace_id=$2 AND name='Finalization')",
        )
        .bind(&identity.run_id)
        .bind(&trace.trace_id)
        .fetch_one(&mut *tx)
        .await?;
        if has_finalization {
            return Err(PostgresTerminalError::Conflict);
        }
    } else if output_span_id == canonical_finalization_span {
        if let Some(execution_span_id) = current_execution_span
            && verify_execution_output_span(tx, &execution_proof, &execution_span_id).await?
        {
            return Err(PostgresTerminalError::Conflict);
        }
        let other_finalization: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM spans WHERE run_id=$1 AND trace_id=$2 AND name='Finalization' AND span_id<>$3)",
        )
        .bind(&identity.run_id)
        .bind(&trace.trace_id)
        .bind(&canonical_finalization_span)
        .fetch_one(&mut *tx)
        .await?;
        if other_finalization {
            return Err(PostgresTerminalError::Conflict);
        }
        verify_finalization_output_span(tx, &finalization_proof, &canonical_finalization_span)
            .await?;
    } else {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

async fn verify_cancelled_trace(
    tx: &mut PgConnection,
    parent: &RetainedParent,
    terminal: &TerminalPayload,
    trace: &TraceRef,
) -> Result<(), PostgresTerminalError> {
    let identity = parent.source.identity();
    let run = sqlx::query(
        "SELECT account_id,workspace_id,app_id,function_id,trace_id,status,output,queued_at,ended_at,trigger_ids
         FROM trace_runs WHERE run_id=$1",
    )
    .bind(&identity.run_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let output: Option<Vec<u8>> = run.try_get("output")?;
    if run.try_get::<String, _>("account_id")? != identity.account_id
        || run.try_get::<String, _>("workspace_id")? != identity.env_id
        || run.try_get::<String, _>("app_id")? != identity.app_id
        || run.try_get::<String, _>("function_id")? != identity.function_id
        || run.try_get::<Vec<u8>, _>("trace_id")? != trace.trace_id.as_bytes()
        || run.try_get::<i32, _>("status")? != crate::run_trace::RUN_CANCELLED as i32
        || output.as_deref() != Some(terminal.payload().finish_output.as_bytes())
        || run.try_get::<i64, _>("queued_at")? != parent.source.scheduled_at_ms()
        || run.try_get::<i64, _>("ended_at")? != terminal.payload().finished_at_ms
        || run.try_get::<Vec<u8>, _>("trigger_ids")? != parent.source.internal_event_id().as_bytes()
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let span = sqlx::query(
        "SELECT span_id,trace_id,parent_span_id,name,dynamic_span_id,account_id,
         app_id,function_id,run_id,env_id,status,output::text AS output_json,
         round(EXTRACT(EPOCH FROM end_time)*1000)::bigint AS end_time_ms,attributes::text AS attributes_json
         FROM spans WHERE trace_id=$1 AND span_id=$2",
    )
    .bind(&trace.trace_id)
    .bind(&trace.root_span_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let status: Option<String> = span.try_get("status")?;
    let output_json: Option<String> = span.try_get("output_json")?;
    let expected_output: serde_json::Value =
        serde_json::from_str(&terminal.payload().finish_output).unwrap_or_else(|_| {
            serde_json::Value::String(terminal.payload().finish_output.clone())
        });
    let expected_attributes =
        cancelled_trace_attributes(parent, terminal, &trace.trace_id, &trace.root_span_id);
    let stored_attributes: Option<String> = span.try_get("attributes_json")?;
    let stored_attributes = stored_attributes
        .map(|value| {
            serde_json::from_str::<serde_json::Value>(&value)
                .map_err(|_| PostgresTerminalError::Conflict)
        })
        .transpose()?;
    let stored_output = output_json
        .map(|value| {
            serde_json::from_str::<serde_json::Value>(&value)
                .map_err(|_| PostgresTerminalError::Conflict)
        })
        .transpose()?;
    if span.try_get::<String, _>("span_id")? != trace.root_span_id
        || span.try_get::<String, _>("trace_id")? != trace.trace_id
        || span
            .try_get::<Option<String>, _>("parent_span_id")?
            .is_some()
        || span.try_get::<String, _>("name")? != "executor.run"
        || span
            .try_get::<Option<String>, _>("dynamic_span_id")?
            .as_deref()
            != Some(trace.root_span_id.as_str())
        || span.try_get::<String, _>("account_id")? != identity.account_id
        || span.try_get::<String, _>("app_id")? != identity.app_id
        || span.try_get::<String, _>("function_id")? != identity.function_id
        || span.try_get::<String, _>("run_id")? != identity.run_id
        || span.try_get::<String, _>("env_id")? != identity.env_id
        || status.as_deref() != Some("Cancelled")
        || stored_output.as_ref() != Some(&expected_output)
        || span.try_get::<i64, _>("end_time_ms")? != terminal.payload().finished_at_ms
        || stored_attributes.as_ref() != Some(&expected_attributes)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        event_run_store::{EventRunSchedulingRepository, ScheduledRunRow},
        history_store::{HistoryFact, HistoryType},
        postgres_event_run_store::PostgresEventRunRepository,
        postgres_schedule_store::PostgresScheduleStore,
        schedule_authority::{PersistedScheduleWitness, PreparedWitness},
    };
    use native_step_state::{
        schedule::{ScheduleSourceV1, prepare_source},
        terminal::{PinnedEventIdentityV1, TerminalInputV1, TerminalOutputV1},
    };
    use sqlx::{
        Connection,
        postgres::{PgPool, PgPoolOptions},
    };
    use std::{collections::BTreeMap, env, time::Duration};
    use uuid::Uuid;

    pub(crate) async fn database(uri: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(5))
            .connect(uri)
            .await
            .unwrap()
    }

    pub(crate) async fn require_pg17(pool: &PgPool) {
        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(pool)
            .await
            .unwrap();
        assert!(
            (170_000..180_000).contains(&version),
            "terminal tests require PostgreSQL 17, got {version}"
        );
    }

    async fn terminal_projection_snapshot(pool: &PgPool) -> BTreeMap<&'static str, String> {
        let mut snapshot = BTreeMap::new();
        macro_rules! snapshot_table {
            ($table:literal) => {{
                let query = concat!(
                    "SELECT COALESCE(jsonb_agg(row_json ORDER BY row_json::text), ",
                    "'[]'::jsonb)::text FROM (SELECT to_jsonb(table_row) AS row_json FROM ",
                    $table,
                    " AS table_row) AS ordered_rows"
                );
                let rows: String = sqlx::query_scalar(query).fetch_one(pool).await.unwrap();
                snapshot.insert($table, rows);
            }};
        }
        snapshot_table!("events");
        snapshot_table!("function_runs");
        snapshot_table!("native_run_status");
        snapshot_table!("native_finalizations");
        snapshot_table!("native_terminal_anchors");
        snapshot_table!("native_terminal_links");
        snapshot_table!("native_function_event_dedupe");
        snapshot_table!("native_outbox");
        snapshot_table!("history");
        snapshot_table!("function_finishes");
        snapshot_table!("native_pauses");
        snapshot_table!("trace_runs");
        snapshot_table!("spans");
        snapshot
    }

    async fn install_terminal_v1_only(pool: &PgPool) {
        crate::postgres_schedule_store::PostgresScheduleStore::new(pool.clone())
            .migrate()
            .await
            .unwrap();
        crate::postgres_history::migrate(pool).await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE inngest_rust_terminal_migrations (
                version BIGINT PRIMARY KEY,
                checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::raw_sql(MIGRATION_V1_SQL).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO inngest_rust_terminal_migrations(version,checksum) VALUES (1,$1)")
            .bind(Sha256::digest(MIGRATION_V1_SQL.as_bytes()).to_vec())
            .execute(pool)
            .await
            .unwrap();
    }

    pub(crate) struct InvokeCallerDraft {
        pub(crate) event: crate::event_run_store::EventRow,
        pub(crate) reservation: crate::event_run_store::FunctionEventReservation,
        pub(crate) run: ScheduledRunRow,
        pub(crate) source: ScheduleSource,
    }

    pub(crate) fn invoke_caller_draft() -> InvokeCallerDraft {
        let (mut event, reservation, mut run) = crate::event_run_store::tests::fixture();
        let mut public: ScheduleSourceV1 = serde_json::from_str(&run.source_payload).unwrap();
        public.event.name = "sample/caller".to_owned();
        event.event_name = public.event.name.clone();
        run.source_payload =
            String::from_utf8(ScheduleSource::PublicV1(public.clone()).to_bytes().unwrap())
                .unwrap();
        let source = ScheduleSource::PublicV1(public);
        event.event_data = source.event().unwrap().data.to_string();
        InvokeCallerDraft {
            event,
            reservation,
            run,
            source,
        }
    }

    pub(crate) async fn persist_invoke_caller_draft(
        pool: &PgPool,
        draft: InvokeCallerDraft,
        direct_owner: bool,
    ) -> ScheduleSource {
        let repository = PostgresEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        repository
            .insert_event(&mut transaction, &draft.event)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url,method)
             VALUES($1,$2,'go','test','ACTIVE','test-checksum','http://127.0.0.1:9999','serve')",
        )
        .bind(&draft.source.identity().app_id)
        .bind(format!("invoke-caller-app-{}", Uuid::new_v4()))
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES ($1,$2,$3,$4,'{}')",
        )
        .bind(&draft.source.identity().function_id)
        .bind(&draft.source.identity().app_id)
        .bind(&draft.source.function().name)
        .bind(&draft.source.function().slug)
        .execute(&mut *transaction)
        .await
        .unwrap();
        assert!(
            repository
                .reserve_function_event(&mut transaction, &draft.reservation)
                .await
                .unwrap()
        );
        repository
            .persist_scheduled_run(&mut transaction, &draft.run)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);

        if direct_owner {
            let store = PostgresScheduleStore::new(pool.clone());
            let sampled = draft.source.scheduled_at_ms() + 1_000;
            let claim = store.claim_next_direct(sampled).await.unwrap().unwrap();
            let prepared = prepare_source(&draft.source, sampled).unwrap();
            let candidate =
                PreparedWitness::new(String::from_utf8(prepared.as_bytes().to_vec()).unwrap());
            let saved = store
                .persist_prepared(&claim, sampled, &candidate)
                .await
                .unwrap()
                .unwrap();
            let witness = match saved {
                PersistedScheduleWitness::Inserted(value)
                | PersistedScheduleWitness::Existing(value) => value,
            };
            store
                .settle_receipt(
                    &claim,
                    sampled + 1,
                    witness.sha256(),
                    &draft.source,
                    false,
                    Some(&scheduled_history(&draft.source)),
                )
                .await
                .unwrap();
        } else {
            sqlx::query("UPDATE native_run_status SET status='running' WHERE run_id=$1")
                .bind(draft.run.run_id.as_slice())
                .execute(pool)
                .await
                .unwrap();
            let affected = sqlx::query(
                "UPDATE native_outbox AS outbox
                 SET available_at=clock_timestamp() + INTERVAL '100 years'
                 FROM native_run_owners AS owner
                 WHERE owner.outbox_id=outbox.id AND owner.run_id=$1 AND owner.owner='legacy'",
            )
            .bind(&draft.source.identity().run_id)
            .execute(pool)
            .await
            .unwrap()
            .rows_affected();
            assert_eq!(affected, 1);
        }
        seed_running_trace(pool, &draft.source).await;
        draft.source
    }

    pub(crate) async fn generated_invoke_terminal_fixture(
        pool: &PgPool,
        correlation_id: &str,
        finished_after_schedule_ms: i64,
    ) -> (TerminalPayload, ScheduleSource) {
        let (mut event, reservation, mut run) = crate::event_run_store::tests::fixture();
        let mut public: ScheduleSourceV1 = serde_json::from_str(&run.source_payload).unwrap();
        public.event.name = native_step_state::schedule::INVOKE_EVENT_NAME.to_owned();
        public.event.data = serde_json::json!({
            "_inngest": { "correlation_id": correlation_id },
            "value": 1
        });
        event.event_name = public.event.name.clone();
        event.event_data = public.event.data.to_string();
        let source = ScheduleSource::PublicV1(public);
        run.source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();

        let repository = PostgresEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        repository
            .insert_event(&mut transaction, &event)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES ($1,$2,$3,$4,'{}')",
        )
        .bind(&source.identity().function_id)
        .bind(&source.identity().app_id)
        .bind(&source.function().name)
        .bind(&source.function().slug)
        .execute(&mut *transaction)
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
        drop(connection);

        let finished_at_ms = source.scheduled_at_ms() + finished_after_schedule_ms;
        let random_part = Uuid::new_v4().as_u128() & ((1_u128 << 80) - 1);
        let pins = vec![PinnedEventIdentityV1 {
            external_id: Ulid::from_parts(finished_at_ms as u64, random_part).to_string(),
            internal_id: Ulid::new().to_string(),
        }];
        let terminal = settle_and_build_terminal_with_pins_at(
            pool,
            &source,
            &run,
            TerminalStatus::Completed,
            false,
            pins,
            finished_at_ms,
        )
        .await;
        (terminal, source)
    }

    async fn seed_cancellable_run(pool: &PgPool) -> (ScheduleSource, ScheduledRunRow) {
        seed_run_with_event_name(pool, "inngest/function.finished").await
    }

    async fn seed_run_with_event_name(
        pool: &PgPool,
        event_name: &str,
    ) -> (ScheduleSource, ScheduledRunRow) {
        let (mut event, reservation, mut run) = crate::event_run_store::tests::fixture();
        let mut public: ScheduleSourceV1 = serde_json::from_str(&run.source_payload).unwrap();
        public.event.name = event_name.to_owned();
        event.event_name = public.event.name.clone();
        let source = ScheduleSource::PublicV1(public);
        run.source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let repository = PostgresEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin().await.unwrap();
        repository.insert_event(&mut tx, &event).await.unwrap();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES ($1,$2,$3,$4,'{}')",
        )
        .bind(&source.identity().function_id)
        .bind(&source.identity().app_id)
        .bind(&source.function().name)
        .bind(&source.function().slug)
        .execute(&mut *tx)
        .await
        .unwrap();
        assert!(
            repository
                .reserve_function_event(&mut tx, &reservation)
                .await
                .unwrap()
        );
        repository
            .persist_scheduled_run(&mut tx, &run)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        (source, run)
    }

    fn scheduled_history(source: &ScheduleSource) -> HistoryFact {
        let identity = source.identity();
        let id = native_step_state::run_state::Identifier {
            run_id: identity.run_id.clone(),
            function_id: identity.function_id.clone(),
            function_version: i64::from(source.function().version),
            event_id: source.internal_event_id().clone(),
            account_id: identity.account_id.clone(),
            env_id: identity.env_id.clone(),
            app_id: identity.app_id.clone(),
            ..Default::default()
        };
        crate::history_store::fact_from_source_item(
            source,
            &id,
            0,
            None,
            HistoryType::FunctionScheduled,
        )
        .unwrap()
    }

    async fn settle_and_build_terminal(
        pool: &PgPool,
        source: &ScheduleSource,
        run: &ScheduledRunRow,
        status: TerminalStatus,
        add_cancel_pause: bool,
    ) -> TerminalPayload {
        settle_and_build_terminal_with_pins(pool, source, run, status, add_cancel_pause, vec![])
            .await
    }

    async fn settle_and_build_terminal_with_pins(
        pool: &PgPool,
        source: &ScheduleSource,
        run: &ScheduledRunRow,
        status: TerminalStatus,
        add_cancel_pause: bool,
        pinned_ids: Vec<PinnedEventIdentityV1>,
    ) -> TerminalPayload {
        settle_and_build_terminal_with_pins_at(
            pool,
            source,
            run,
            status,
            add_cancel_pause,
            pinned_ids,
            source.scheduled_at_ms() + 3_000,
        )
        .await
    }

    async fn settle_and_build_terminal_with_pins_at(
        pool: &PgPool,
        source: &ScheduleSource,
        run: &ScheduledRunRow,
        status: TerminalStatus,
        add_cancel_pause: bool,
        pinned_ids: Vec<PinnedEventIdentityV1>,
        finished_at_ms: i64,
    ) -> TerminalPayload {
        let store = PostgresScheduleStore::new(pool.clone());
        let sampled = source.scheduled_at_ms() + 1_000;
        let claim = store.claim_next_direct(sampled).await.unwrap().unwrap();
        let prepared = prepare_source(source, sampled).unwrap();
        let candidate =
            PreparedWitness::new(String::from_utf8(prepared.as_bytes().to_vec()).unwrap());
        let saved = store
            .persist_prepared(&claim, sampled, &candidate)
            .await
            .unwrap()
            .unwrap();
        let witness = match saved {
            PersistedScheduleWitness::Inserted(value)
            | PersistedScheduleWitness::Existing(value) => value,
        };
        store
            .settle_receipt(
                &claim,
                sampled + 1,
                witness.sha256(),
                source,
                false,
                Some(&scheduled_history(source)),
            )
            .await
            .unwrap();
        if add_cancel_pause {
            sqlx::query("INSERT INTO native_pauses
                (run_id,step_id,function_id,account_id,workspace_id,event_name,expression,trigger_event,
                 created_at_ms,expires_at_ms,state,resume_data,opcode,cancel)
                VALUES ($1,'cancel:0',$2,$3,$4,'app/cancel',NULL,'{}',$5,$6,'consumed',$7,'WaitForEvent',TRUE)")
                .bind(&source.identity().run_id).bind(&source.identity().function_id)
                .bind(&source.identity().account_id).bind(&source.identity().env_id)
                .bind(sampled).bind(sampled + 60_000)
                .bind(r#"{"id":"cancel-event","name":"app/cancel","data":{},"ts":1}"#)
                .execute(pool).await.unwrap();
        }

        let terminal_witness =
            PreparedScheduleV1::from_bytes(witness.payload().as_bytes(), witness.sha256()).unwrap();
        let facts = SourceFacts {
            authority: SourceAuthority::Schedule {
                outbox_id: claim.id,
            },
            run_id: Ulid::from_string(&source.identity().run_id)
                .unwrap()
                .to_bytes(),
            source_payload: run.source_payload.clone(),
            source_sha256: digest(run.source_payload.as_bytes()),
            schedule_sha256: witness.sha256().to_owned(),
        };
        let binding = TerminalBinding::from_data(
            facts,
            terminal_witness.metadata().get("id").unwrap().clone(),
        )
        .unwrap();
        let finished_at = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(finished_at_ms)
            .unwrap()
            .format("%Y-%m-%dT%H:%M:%S%.3fZ")
            .to_string();
        TerminalPayload::new(
            &binding,
            TerminalInputV1 {
                status,
                finished_at_ms,
                finished_at,
                output: TerminalOutputV1::Absent,
                error_json: None,
                pinned_ids,
                attempt: 0,
                group_id: Some(uuid::Uuid::new_v4().to_string()),
                history_result: None,
            },
        )
        .unwrap()
    }

    pub(crate) async fn generated_event_delivery_terminal_fixture(
        pool: &PgPool,
    ) -> TerminalPayload {
        let (source, run) = seed_run_with_event_name(pool, "sample/input").await;
        let finished_at_ms = source.scheduled_at_ms() + 3_000;
        let pins = vec![
            PinnedEventIdentityV1 {
                external_id: Ulid::from_parts(finished_at_ms as u64, 101).to_string(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 102).to_string(),
            },
            PinnedEventIdentityV1 {
                external_id: source.identity().run_id.clone(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 103).to_string(),
            },
        ];
        settle_and_build_terminal_with_pins(
            pool,
            &source,
            &run,
            TerminalStatus::Failed,
            false,
            pins,
        )
        .await
    }

    pub(crate) async fn generated_single_event_terminal_fixture(pool: &PgPool) -> TerminalPayload {
        let (source, run) = seed_run_with_event_name(pool, "sample/input").await;
        let finished_at_ms = source.scheduled_at_ms() + 3_000;
        let pins = vec![PinnedEventIdentityV1 {
            external_id: Ulid::from_parts(finished_at_ms as u64, 101).to_string(),
            internal_id: Ulid::from_parts(finished_at_ms as u64, 102).to_string(),
        }];
        settle_and_build_terminal_with_pins(
            pool,
            &source,
            &run,
            TerminalStatus::Completed,
            false,
            pins,
        )
        .await
    }

    pub(crate) async fn seed_running_trace(pool: &PgPool, source: &ScheduleSource) {
        sqlx::query("UPDATE native_run_status SET status='running' WHERE run_id=$1")
            .bind(
                Ulid::from_string(&source.identity().run_id)
                    .unwrap()
                    .to_bytes()
                    .as_slice(),
            )
            .execute(pool)
            .await
            .unwrap();
        let identity = source.identity();
        let queued_at = source.scheduled_at_ms();
        let started_at = queued_at + 1_500;
        let trace_id = crate::run_trace::trace_id(&identity.run_id);
        let root_span_id = crate::run_trace::root_span_id(&identity.run_id);
        let output_id =
            crate::run_trace::span_output_id(&identity.run_id, &trace_id, &root_span_id);
        let attrs = serde_json::json!({
            "dynamic.status":"Running",
            "run.id":identity.run_id,
            "function.id":identity.function_id,
            "app.id":identity.app_id,
            "account.id":identity.account_id,
            "env.id":identity.env_id,
            "queued_at":queued_at,
            "started_at":started_at,
            "output.id":output_id,
        });
        sqlx::query(
            "INSERT INTO trace_runs
             (run_id,account_id,workspace_id,app_id,function_id,trace_id,queued_at,started_at,ended_at,
              status,source_id,trigger_ids,output,is_debounce,batch_id,cron_schedule,has_ai)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8,$9,'',$10,NULL,FALSE,NULL,NULL,FALSE)",
        )
        .bind(&identity.run_id)
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(trace_id.as_bytes())
        .bind(queued_at)
        .bind(started_at)
        .bind(crate::run_trace::RUN_RUNNING)
        .bind(source.internal_event_id().as_bytes())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO spans
             (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,dynamic_span_id,
              account_id,app_id,function_id,run_id,env_id,output,status,input,event_ids,is_deferred)
             VALUES ($1,$2,NULL,'executor.run',
               TIMESTAMP WITH TIME ZONE 'epoch' + ($3::double precision * INTERVAL '1 millisecond'),
               TIMESTAMP WITH TIME ZONE 'epoch' + ($3::double precision * INTERVAL '1 millisecond'),
               $4::jsonb,NULL,$1,$5,$6,$7,$8,$9,NULL,'Running',NULL,NULL,FALSE)",
        )
        .bind(&root_span_id)
        .bind(&trace_id)
        .bind(started_at)
        .bind(attrs.to_string())
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(&identity.run_id)
        .bind(&identity.env_id)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn seed_sdk_terminal_output_span(
        pool: &PgPool,
        source: &ScheduleSource,
        terminal: &TerminalPayload,
        is_function_output: bool,
    ) -> String {
        let identity = source.identity();
        let trace_id = crate::run_trace::trace_id(&identity.run_id);
        let root_span_id = crate::run_trace::root_span_id(&identity.run_id);
        let group_id = terminal.payload().group_id.as_deref().unwrap();
        let attempt = u32::try_from(terminal.payload().attempt).unwrap();
        let execution_span_id = crate::run_trace::execution_attempt_span_id(group_id, attempt);
        let discovery_span_id = uuid::Uuid::new_v4().simple().to_string()[..16].to_owned();
        let started_at = source.scheduled_at_ms() + 1_600;
        let ended_at = terminal.payload().finished_at_ms - 100;
        let output = if is_function_output {
            crate::run_trace::finalization_output(
                crate::run_trace::RUN_COMPLETED,
                terminal.payload().finish_output.as_bytes(),
                None,
            )
            .unwrap()
        } else {
            r#"{"data":{"step":"intermediate result"}}"#.to_owned()
        };
        let output_id =
            crate::run_trace::span_output_id(&identity.run_id, &trace_id, &execution_span_id);
        let discovery_attributes = serde_json::json!({
            "dynamic.status":"Queued",
            "run.id":identity.run_id,
            "function.id":identity.function_id,
            "app.id":identity.app_id,
            "account.id":identity.account_id,
            "env.id":identity.env_id,
            "group.id":group_id,
            "queued_at":started_at,
            "direct.execution.group":true,
        });
        sqlx::query(
            "INSERT INTO spans
             (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,dynamic_span_id,
              account_id,app_id,function_id,run_id,env_id,output,status,input,event_ids,is_deferred)
             VALUES ($1,$2,$3,'executor.step.discovery',
               TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
               TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
               $5::jsonb,NULL,$1,$6,$7,$8,$9,$10,NULL,'Queued',NULL,NULL,FALSE)",
        )
        .bind(&discovery_span_id)
        .bind(&trace_id)
        .bind(&root_span_id)
        .bind(started_at)
        .bind(discovery_attributes.to_string())
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(&identity.run_id)
        .bind(&identity.env_id)
        .execute(pool)
        .await
        .unwrap();
        let mut output_attributes = serde_json::json!({
            "dynamic.status":"Completed",
            "run.id":identity.run_id,
            "function.id":identity.function_id,
            "app.id":identity.app_id,
            "account.id":identity.account_id,
            "env.id":identity.env_id,
            "group.id":group_id,
            "step.attempt":terminal.payload().attempt,
            "started_at":started_at,
            "ended_at":ended_at,
            "response.status_code":200,
            "response.output_size":output.len(),
            "output.id":output_id,
        });
        if is_function_output {
            output_attributes["is.function.output"] = true.into();
        }
        sqlx::query(
            "INSERT INTO spans
             (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,dynamic_span_id,
              account_id,app_id,function_id,run_id,env_id,output,status,input,event_ids,is_deferred)
             VALUES ($1,$2,$3,'executor.execution',
               TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
               TIMESTAMP WITH TIME ZONE 'epoch' + ($5::double precision * INTERVAL '1 millisecond'),
               $6::jsonb,NULL,$1,$7,$8,$9,$10,$11,$12::jsonb,'Completed',NULL,NULL,FALSE)",
        )
        .bind(&execution_span_id)
        .bind(&trace_id)
        .bind(&discovery_span_id)
        .bind(started_at)
        .bind(ended_at)
        .bind(output_attributes.to_string())
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(&identity.run_id)
        .bind(&identity.env_id)
        .bind(output)
        .execute(pool)
        .await
        .unwrap();
        execution_span_id
    }

    #[tokio::test]
    async fn postgres_00_generated_terminal_fanout_fails_closed_before_writes() {
        let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL generated terminal contract; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        require_pg17(&pool).await;
        let store = PostgresTerminalStore::new(pool.clone());
        store.migrate().await.unwrap();

        let (source, run) = seed_run_with_event_name(&pool, "sample/input").await;
        let finished_at_ms = source.scheduled_at_ms() + 3_000;
        let pins = vec![
            PinnedEventIdentityV1 {
                external_id: Ulid::from_parts(finished_at_ms as u64, 101).to_string(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 102).to_string(),
            },
            PinnedEventIdentityV1 {
                external_id: source.identity().run_id.clone(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 103).to_string(),
            },
        ];
        let terminal = settle_and_build_terminal_with_pins(
            &pool,
            &source,
            &run,
            TerminalStatus::Failed,
            true,
            pins,
        )
        .await;
        let generated_names: Vec<String> = terminal
            .payload()
            .all_generated_events()
            .map(|event| {
                native_step_state::terminal::ProjectionEventV1::from_json(
                    &event.delivery_event_json,
                )
                .unwrap()
                .name
            })
            .collect();
        assert_eq!(
            generated_names,
            ["inngest/function.finished", "inngest/function.failed"]
        );

        for (event_name, registration_suffix) in [
            ("inngest/function.finished", "finished"),
            ("inngest/function.failed", "failed"),
        ] {
            let config = serde_json::json!({
                "fv": 1,
                "triggers": [{"event": event_name}],
            });
            sqlx::query(
                "INSERT INTO functions(id,app_id,name,slug,config)
                 VALUES ($1,$2,$3,$3,$4)",
            )
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(&source.identity().app_id)
            .bind(format!("generated-{registration_suffix}"))
            .bind(config.to_string())
            .execute(&pool)
            .await
            .unwrap();
        }

        // Seed a supported terminal projection so the snapshot compares real
        // existing rows in the history, finish, trace, and native ledgers.
        let (baseline_source, baseline_run) = seed_cancellable_run(&pool).await;
        let baseline_terminal = settle_and_build_terminal(
            &pool,
            &baseline_source,
            &baseline_run,
            TerminalStatus::Completed,
            false,
        )
        .await;
        seed_running_trace(&pool, &baseline_source).await;
        store
            .project_non_cancelled(&baseline_terminal)
            .await
            .unwrap();

        let run_id = Ulid::from_string(&source.identity().run_id)
            .unwrap()
            .to_bytes();
        let before = terminal_projection_snapshot(&pool).await;
        for (table, rows) in &before {
            assert_ne!(rows, "[]", "fixture should populate {table}");
        }
        assert!(matches!(
            store.project_non_cancelled(&terminal).await,
            Err(PostgresTerminalError::GeneratedFanoutUnavailable)
        ));
        let after = terminal_projection_snapshot(&pool).await;
        assert_eq!(
            before, after,
            "unsupported fanout must preserve every ordered row in terminal projection tables"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM native_run_status WHERE run_id=$1")
                .bind(run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap(),
            "queued"
        );
    }

    #[tokio::test]
    async fn postgres_cancel_projection_seals_exact_parent_pause_trace_and_finish_links() {
        let Some(fresh_uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL terminal projection; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let Some(go_uri) = env::var("RUST_TERMINAL_TEST_GO_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL terminal projection; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        for (database_index, uri) in [fresh_uri, go_uri].into_iter().enumerate() {
            let pool = database(&uri).await;
            require_pg17(&pool).await;
            let store = PostgresTerminalStore::new(pool.clone());
            store.migrate().await.unwrap();
            let terminal_versions: Vec<i64> = sqlx::query_scalar(
                "SELECT version FROM inngest_rust_terminal_migrations ORDER BY version",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(terminal_versions, [1, 2, 3]);
            if database_index == 0 {
                sqlx::query("DELETE FROM inngest_rust_terminal_migrations WHERE version IN (2,3)")
                    .execute(&pool)
                    .await
                    .unwrap();
                store.migrate().await.unwrap();
                let upgraded_versions: Vec<i64> = sqlx::query_scalar(
                    "SELECT version FROM inngest_rust_terminal_migrations ORDER BY version",
                )
                .fetch_all(&pool)
                .await
                .unwrap();
                assert_eq!(upgraded_versions, [1, 2, 3]);
            }
            let (uncancelled_source, uncancelled_run) = seed_cancellable_run(&pool).await;
            let uncancelled_terminal = settle_and_build_terminal(
                &pool,
                &uncancelled_source,
                &uncancelled_run,
                TerminalStatus::Cancelled,
                false,
            )
            .await;
            assert!(matches!(
                store.project_cancelled(&uncancelled_terminal).await,
                Err(PostgresTerminalError::MissingConsumedCancel)
            ));
            let (status, receipts): (String, i64) = sqlx::query_as(
                "SELECT n.status,
                        (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=n.run_id)
                 FROM native_run_status n WHERE n.run_id=$1",
            )
            .bind(
                Ulid::from_string(&uncancelled_source.identity().run_id)
                    .unwrap()
                    .to_bytes()
                    .as_slice(),
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(status, "queued");
            assert_eq!(receipts, 0);

            let (source, run) = seed_cancellable_run(&pool).await;
            let terminal =
                settle_and_build_terminal(&pool, &source, &run, TerminalStatus::Cancelled, true)
                    .await;
            let confirmed = store.project_cancelled(&terminal).await.unwrap();
            assert!(!confirmed.replayed);
            assert_eq!(confirmed.terminal.as_bytes(), terminal.as_bytes());
            let replay = store.project_cancelled(&terminal).await.unwrap();
            assert!(replay.replayed);
            assert_eq!(replay.receipt_id, confirmed.receipt_id);
            assert_eq!(replay.binding.as_bytes(), confirmed.binding.as_bytes());

            let (status, receipts, anchors, links, finishes, histories): (String,i64,i64,i64,i64,i64) =
                sqlx::query_as("SELECT n.status,
                    (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=n.run_id),
                    (SELECT count(*)::bigint FROM native_terminal_anchors WHERE run_id=n.run_id AND sealed),
                    (SELECT count(*)::bigint FROM native_terminal_links WHERE receipt_run_id=n.run_id),
                    (SELECT count(*)::bigint FROM function_finishes WHERE run_id=n.run_id),
                    (SELECT count(*)::bigint FROM history WHERE run_id=n.run_id AND type='FunctionCancelled')
                  FROM native_run_status n WHERE n.run_id=$1")
                    .bind(Ulid::from_string(&source.identity().run_id).unwrap().to_bytes().as_slice())
                    .fetch_one(&pool).await.unwrap();
            assert_eq!(status, "cancelled");
            assert_eq!(
                (receipts, anchors, links, finishes, histories),
                (1, 1, 8, 1, 1)
            );

            for terminal_status in [TerminalStatus::Completed, TerminalStatus::Failed] {
                let (finished_source, finished_run) = seed_cancellable_run(&pool).await;
                let finished_terminal = settle_and_build_terminal(
                    &pool,
                    &finished_source,
                    &finished_run,
                    terminal_status,
                    false,
                )
                .await;
                assert!(
                    finished_terminal
                        .payload()
                        .all_generated_events()
                        .next()
                        .is_none()
                );
                assert!(matches!(
                    store.project_non_cancelled(&finished_terminal).await,
                    Err(PostgresTerminalError::Conflict)
                ));
                seed_running_trace(&pool, &finished_source).await;
                let projected = store
                    .project_non_cancelled(&finished_terminal)
                    .await
                    .unwrap();
                assert!(!projected.replayed);
                let replay = store
                    .project_non_cancelled(&finished_terminal)
                    .await
                    .unwrap();
                assert!(replay.replayed);
                assert_eq!(replay.receipt_id, projected.receipt_id);
                assert_eq!(replay.binding.as_bytes(), projected.binding.as_bytes());

                let run_id = Ulid::from_string(&finished_source.identity().run_id)
                    .unwrap()
                    .to_bytes();
                let (status, receipt_count, sealed, link_count, finish_status, history_type):
                    (String, i64, bool, i64, String, String) = sqlx::query_as(
                    "SELECT n.status,
                            (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=n.run_id),
                            (SELECT sealed FROM native_terminal_anchors WHERE run_id=n.run_id),
                            (SELECT count(*)::bigint FROM native_terminal_links WHERE receipt_run_id=n.run_id),
                            (SELECT status FROM function_finishes WHERE run_id=n.run_id),
                            (SELECT type FROM history WHERE run_id=n.run_id AND type=$2)
                     FROM native_run_status n WHERE n.run_id=$1",
                )
                .bind(run_id.as_slice())
                .bind(match terminal_status {
                    TerminalStatus::Completed => "FunctionCompleted",
                    TerminalStatus::Failed => "FunctionFailed",
                    TerminalStatus::Cancelled => unreachable!(),
                })
                .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(status, terminal_status.native_status());
                assert_eq!((receipt_count, sealed, link_count), (1, true, 7));
                assert_eq!(finish_status, terminal_status.as_str());
                assert_eq!(
                    history_type,
                    match terminal_status {
                        TerminalStatus::Completed => "FunctionCompleted",
                        TerminalStatus::Failed => "FunctionFailed",
                        TerminalStatus::Cancelled => unreachable!(),
                    }
                );
                let pause_count: i64 = sqlx::query_scalar(
                    "SELECT count(*)::bigint FROM native_pauses WHERE run_id=$1",
                )
                .bind(&finished_source.identity().run_id)
                .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(pause_count, 0);
            }

            let (sdk_output_source, sdk_output_run) = seed_cancellable_run(&pool).await;
            let sdk_output_terminal = settle_and_build_terminal(
                &pool,
                &sdk_output_source,
                &sdk_output_run,
                TerminalStatus::Completed,
                false,
            )
            .await;
            seed_running_trace(&pool, &sdk_output_source).await;
            let sdk_output_span_id = seed_sdk_terminal_output_span(
                &pool,
                &sdk_output_source,
                &sdk_output_terminal,
                true,
            )
            .await;
            let sdk_output_projection = store
                .project_non_cancelled(&sdk_output_terminal)
                .await
                .unwrap();
            assert!(!sdk_output_projection.replayed);
            let sdk_output_replay = store
                .project_non_cancelled(&sdk_output_terminal)
                .await
                .unwrap();
            assert!(sdk_output_replay.replayed);
            let evidence: TerminalProjectionEvidenceV1 = serde_json::from_slice(
                &sqlx::query_scalar::<_, Vec<u8>>(
                    "SELECT match_evidence FROM native_finalizations WHERE run_id=$1",
                )
                .bind(
                    Ulid::from_string(&sdk_output_source.identity().run_id)
                        .unwrap()
                        .to_bytes()
                        .as_slice(),
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
            )
            .unwrap();
            assert_eq!(
                evidence.trace_output_span_id.as_deref(),
                Some(sdk_output_span_id.as_str())
            );
            let sdk_output_trace_id =
                crate::run_trace::trace_id(&sdk_output_source.identity().run_id);
            sqlx::query("UPDATE spans SET output='{}'::jsonb WHERE trace_id=$1 AND span_id=$2")
                .bind(&sdk_output_trace_id)
                .bind(&sdk_output_span_id)
                .execute(&pool)
                .await
                .unwrap();
            assert!(matches!(
                store.project_non_cancelled(&sdk_output_terminal).await,
                Err(PostgresTerminalError::Conflict)
            ));

            let (step_output_source, step_output_run) = seed_cancellable_run(&pool).await;
            let step_output_terminal = settle_and_build_terminal(
                &pool,
                &step_output_source,
                &step_output_run,
                TerminalStatus::Completed,
                false,
            )
            .await;
            seed_running_trace(&pool, &step_output_source).await;
            let step_attempt_span_id = seed_sdk_terminal_output_span(
                &pool,
                &step_output_source,
                &step_output_terminal,
                false,
            )
            .await;
            let step_output_projection = store
                .project_non_cancelled(&step_output_terminal)
                .await
                .unwrap();
            assert!(!step_output_projection.replayed);
            let step_output_replay = store
                .project_non_cancelled(&step_output_terminal)
                .await
                .unwrap();
            assert!(step_output_replay.replayed);
            let step_output_evidence: TerminalProjectionEvidenceV1 = serde_json::from_slice(
                &sqlx::query_scalar::<_, Vec<u8>>(
                    "SELECT match_evidence FROM native_finalizations WHERE run_id=$1",
                )
                .bind(
                    Ulid::from_string(&step_output_source.identity().run_id)
                        .unwrap()
                        .to_bytes()
                        .as_slice(),
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
            )
            .unwrap();
            let expected_finalization_span =
                crate::run_trace::finalization_span_id(&step_output_source.identity().run_id);
            assert_eq!(
                step_output_evidence.trace_output_span_id.as_deref(),
                Some(expected_finalization_span.as_str())
            );
            assert_ne!(
                step_output_evidence.trace_output_span_id.as_deref(),
                Some(step_attempt_span_id.as_str()),
                "an ordinary step output must not become the function's terminal output"
            );

            let (cancel_race_source, cancel_race_run) = seed_cancellable_run(&pool).await;
            let cancel_race_terminal = settle_and_build_terminal(
                &pool,
                &cancel_race_source,
                &cancel_race_run,
                TerminalStatus::Completed,
                true,
            )
            .await;
            seed_running_trace(&pool, &cancel_race_source).await;
            assert!(matches!(
                store.project_non_cancelled(&cancel_race_terminal).await,
                Err(PostgresTerminalError::Conflict)
            ));
            let (cancel_race_status, cancel_race_receipts): (String, i64) = sqlx::query_as(
                "SELECT status,
                        (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=native_run_status.run_id)
                 FROM native_run_status WHERE run_id=$1",
            )
            .bind(
                Ulid::from_string(&cancel_race_source.identity().run_id)
                    .unwrap()
                    .to_bytes()
                    .as_slice(),
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                (cancel_race_status.as_str(), cancel_race_receipts),
                ("running", 0)
            );

            let (queued_root_source, queued_root_run) = seed_cancellable_run(&pool).await;
            let queued_root_terminal = settle_and_build_terminal(
                &pool,
                &queued_root_source,
                &queued_root_run,
                TerminalStatus::Completed,
                false,
            )
            .await;
            seed_running_trace(&pool, &queued_root_source).await;
            sqlx::query("UPDATE spans SET status='Queued' WHERE span_id=$1")
                .bind(crate::run_trace::root_span_id(
                    &queued_root_source.identity().run_id,
                ))
                .execute(&pool)
                .await
                .unwrap();
            assert!(matches!(
                store.project_non_cancelled(&queued_root_terminal).await,
                Err(PostgresTerminalError::Conflict)
            ));
            let (queued_root_status, queued_root_receipts): (String, i64) = sqlx::query_as(
                "SELECT status,
                        (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=native_run_status.run_id)
                 FROM native_run_status WHERE run_id=$1",
            )
            .bind(
                Ulid::from_string(&queued_root_source.identity().run_id)
                    .unwrap()
                    .to_bytes()
                    .as_slice(),
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                (queued_root_status.as_str(), queued_root_receipts),
                ("running", 0)
            );

            let (missing_trace_source, missing_trace_run) = seed_cancellable_run(&pool).await;
            let missing_trace_terminal = settle_and_build_terminal(
                &pool,
                &missing_trace_source,
                &missing_trace_run,
                TerminalStatus::Completed,
                false,
            )
            .await;
            sqlx::query("UPDATE native_run_status SET status='running' WHERE run_id=$1")
                .bind(
                    Ulid::from_string(&missing_trace_source.identity().run_id)
                        .unwrap()
                        .to_bytes()
                        .as_slice(),
                )
                .execute(&pool)
                .await
                .unwrap();
            assert!(matches!(
                store.project_non_cancelled(&missing_trace_terminal).await,
                Err(PostgresTerminalError::Conflict)
            ));
            let (
                missing_trace_status,
                missing_trace_receipts,
                missing_trace_finishes,
                missing_trace_history,
            ): (String, i64, i64, i64) = sqlx::query_as(
                "SELECT status,
                        (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=native_run_status.run_id),
                        (SELECT count(*)::bigint FROM function_finishes WHERE run_id=native_run_status.run_id),
                        (SELECT count(*)::bigint FROM history WHERE run_id=native_run_status.run_id AND type='FunctionCompleted')
                 FROM native_run_status WHERE run_id=$1",
            )
            .bind(
                Ulid::from_string(&missing_trace_source.identity().run_id)
                    .unwrap()
                    .to_bytes()
                    .as_slice(),
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                (
                    missing_trace_status.as_str(),
                    missing_trace_receipts,
                    missing_trace_finishes,
                    missing_trace_history
                ),
                ("running", 0, 0, 0)
            );
            let delete = sqlx::query("DELETE FROM events WHERE rust_row_id=(SELECT event_row_id FROM native_terminal_links WHERE receipt_run_id=$1 AND kind='event')")
                .bind(Ulid::from_string(&source.identity().run_id).unwrap().to_bytes().as_slice())
                .execute(&pool).await;
            assert!(delete.is_err(), "sealed parent event must remain retained");
            let retarget = sqlx::query("UPDATE events SET source='tampered' WHERE rust_row_id=(SELECT event_row_id FROM native_terminal_links WHERE receipt_run_id=$1 AND kind='event')")
                .bind(Ulid::from_string(&source.identity().run_id).unwrap().to_bytes().as_slice())
                .execute(&pool).await;
            assert!(
                retarget.is_err(),
                "sealed parent event tenant/source binding must remain retained"
            );
            if database_index == 0 {
                sqlx::query(
                    "ALTER TABLE native_terminal_anchors ALTER COLUMN sealed DROP NOT NULL",
                )
                .execute(&pool)
                .await
                .unwrap();
                assert!(
                    store.migrate().await.is_err(),
                    "terminal migration must reject nullable sealed anchors"
                );
                sqlx::query("ALTER TABLE native_terminal_anchors ALTER COLUMN sealed SET NOT NULL")
                    .execute(&pool)
                    .await
                    .unwrap();
                sqlx::query(
                    "ALTER TABLE native_terminal_anchors
                     DROP CONSTRAINT native_terminal_anchors_legacy_unknown_check",
                )
                .execute(&pool)
                .await
                .unwrap();
                sqlx::query(
                    "ALTER TABLE native_terminal_anchors
                     ADD CONSTRAINT native_terminal_anchors_legacy_unknown_check
                     CHECK (legacy_unknown IN (FALSE, TRUE))",
                )
                .execute(&pool)
                .await
                .unwrap();
            } else {
                sqlx::query("DROP TRIGGER native_terminal_event_retention ON events")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            assert!(
                store.migrate().await.is_err(),
                "terminal migration must reject constraint or trigger drift"
            );
        }
    }

    #[tokio::test]
    async fn postgres_v1_cancel_receipt_replays_after_terminal_migration_upgrade() {
        let Some(uri) = env::var("RUST_TERMINAL_V1_UPGRADE_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL v1 receipt replay test; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        require_pg17(&pool).await;
        install_terminal_v1_only(&pool).await;
        crate::postgres_pause_store::PostgresPauseStore::new(pool.clone())
            .migrate()
            .await
            .unwrap();

        let store = PostgresTerminalStore::new(pool.clone());
        let (source, run) = seed_cancellable_run(&pool).await;
        let terminal =
            settle_and_build_terminal(&pool, &source, &run, TerminalStatus::Cancelled, true).await;
        let projected = store.project_cancelled(&terminal).await.unwrap();
        assert!(!projected.replayed);

        let stored_evidence: Vec<u8> = sqlx::query_scalar(
            "SELECT match_evidence FROM native_finalizations WHERE receipt_id=$1",
        )
        .bind(projected.receipt_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let evidence: serde_json::Value = serde_json::from_slice(&stored_evidence).unwrap();
        assert!(
            evidence.get("trace_output_span_id").is_none(),
            "v1 evidence omits the optional output span field"
        );

        let v1_versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM inngest_rust_terminal_migrations ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(v1_versions, [1]);

        store.migrate().await.unwrap();
        let replay = store.project_cancelled(&terminal).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt_id, projected.receipt_id);
        assert_eq!(replay.binding.as_bytes(), projected.binding.as_bytes());
        let replayed_evidence: Vec<u8> = sqlx::query_scalar(
            "SELECT match_evidence FROM native_finalizations WHERE receipt_id=$1",
        )
        .bind(projected.receipt_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(replayed_evidence, stored_evidence);
    }
    #[path = "finish_arbitration.rs"]
    mod finish_arbitration;
}
