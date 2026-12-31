//! Durable, ordered receipts for generated events emitted by direct-owned runs.
//!
//! This repository only records delivery intent. PostgreSQL service selection
//! and terminal fanout remain disabled until a consumer is implemented.

use sha2::{Digest, Sha256};
use sqlx::{
    Row,
    postgres::{PgConnection, PgPool},
};
use std::fmt;

use crate::postgres_terminal_store::GeneratedEventParent;
use native_step_state::terminal::{ProjectionEventV1, TerminalPayload};

const MIGRATION_V1_VERSION: i64 = 1;
const MIGRATION_V1_SQL: &str =
    include_str!("../postgres_migrations/000009_native_generated_event_delivery.sql");
const MIGRATION_V2_VERSION: i64 = 2;
const MIGRATION_V2_SQL: &str =
    include_str!("../postgres_migrations/000012_native_generated_event_delivery_lease.sql");
const MIGRATIONS: [(i64, &str); 2] = [
    (MIGRATION_V1_VERSION, MIGRATION_V1_SQL),
    (MIGRATION_V2_VERSION, MIGRATION_V2_SQL),
];
const MAX_EXACT_MS: i64 = (1_i64 << 53) - 1;
const MAX_DISCOVERY_PAGE_SIZE: i64 = 128;
const ENQUEUE_SAVEPOINT: &str = "native_generated_event_delivery_enqueue_v1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EnqueueOutcome {
    Inserted,
    Replayed,
}

/// A non-authorizing hint returned by bounded generated-event discovery.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct GeneratedEventDeliveryCandidate {
    pub(crate) receipt_id: i64,
    pub(crate) parent_run_id: [u8; 16],
    pub(crate) generated_index: i32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct GeneratedEventDeliveryCandidatePage {
    pub(crate) candidates: Vec<GeneratedEventDeliveryCandidate>,
    pub(crate) next_cursor: i64,
}

#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct GeneratedEventDeliveryReceipt {
    pub(crate) generated_index: i32,
    pub(crate) event_row_id: i64,
    pub(crate) event_internal_id: [u8; 16],
    pub(crate) event_external_id: String,
    pub(crate) delivery_sha256: String,
}

#[derive(Debug)]
pub(crate) enum GeneratedEventDeliveryError {
    Sql(sqlx::Error),
    Invalid(&'static str),
    ParentValidation(String),
    EventIdentityConflict,
    ReplayMismatch,
}

impl fmt::Display for GeneratedEventDeliveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(error) => write!(formatter, "generated event delivery SQL failed: {error}"),
            Self::Invalid(message) => formatter.write_str(message),
            Self::ParentValidation(message) => {
                write!(
                    formatter,
                    "generated event parent validation failed: {message}"
                )
            }
            Self::EventIdentityConflict => formatter
                .write_str("generated event identity already exists outside its delivery set"),
            Self::ReplayMismatch => formatter.write_str(
                "generated event delivery replay changed its set, identity, timestamp, or payload",
            ),
        }
    }
}

impl std::error::Error for GeneratedEventDeliveryError {}

impl From<sqlx::Error> for GeneratedEventDeliveryError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PostgresGeneratedEventDeliveryRepository;

#[derive(Clone, Debug)]
struct DeliveryIntent {
    account_id: String,
    workspace_id: String,
    parent_run_id: [u8; 16],
    parent_outbox_id: i64,
    parent_event_internal_id: [u8; 16],
    terminal_sha256: String,
    terminal_finished_at_ms: i64,
    generated_index: i32,
    event_internal_id: [u8; 16],
    event_external_id: String,
    event_ts_ms: i64,
    delivery_payload: String,
    delivery_sha256: String,
    event_name: String,
    event_data: String,
    event_user: String,
    event_v: Option<String>,
}

#[derive(Debug, Eq, PartialEq)]
struct EventRowSnapshot {
    internal_id: Vec<u8>,
    account_id: Option<String>,
    workspace_id: Option<String>,
    source: Option<String>,
    source_id: Option<String>,
    received_at_us: i64,
    event_id: String,
    event_name: String,
    event_data: String,
    event_user: String,
    event_v: Option<String>,
    event_ts_us: i64,
}

type DeliveryIndexRow = (
    String,
    bool,
    bool,
    bool,
    bool,
    bool,
    bool,
    i16,
    i16,
    Vec<String>,
);
type DeliveryLeaseColumnRow = (
    String,
    String,
    Option<i32>,
    String,
    Option<String>,
    String,
    Option<String>,
    String,
    Option<String>,
);

impl PostgresGeneratedEventDeliveryRepository {
    /// Applies the checksummed delivery schema after the Go and event/run schemas.
    /// This migration is deliberately separate from runtime service startup.
    pub(crate) async fn migrate(pool: &PgPool) -> Result<(), String> {
        crate::postgres_event_run_store::migrate(pool).await?;
        let mut transaction = pool.begin().await.map_err(|error| {
            format!("could not begin generated event delivery migration: {error}")
        })?;
        sqlx::query("SELECT pg_advisory_xact_lock(1229866567, 1163156819)")
            .fetch_one(&mut *transaction)
            .await
            .map_err(|error| {
                format!("could not lock generated event delivery migration: {error}")
            })?;

        let result = migrate_event_delivery_schema(&mut transaction).await;
        match result {
            Ok(()) => transaction
                .commit()
                .await
                .map_err(|error| format!("could not commit event delivery migration: {error}")),
            Err(error) => {
                transaction.rollback().await.map_err(|rollback_error| {
                    format!(
                        "{error}; could not roll back generated event delivery migration: {rollback_error}"
                    )
                })?;
                Err(error)
            }
        }
    }

    /// Returns one page of advisory candidates in tenant-scoped keyset order.
    /// Pages scan IDs after the exclusive cursor and wrap to ID 0 only when
    /// that query returns no candidates; a page never mixes the tail and head.
    /// A wrapped page can revisit earlier IDs and leave the cursor unchanged
    /// when it reaches the old cursor. An empty tenant returns no candidates
    /// and leaves the cursor unchanged; a singleton ready receipt can be
    /// returned again on wrap with the same cursor. Discovery never takes row
    /// locks, and candidates still require source-first claim authorization.
    pub(crate) async fn discover_ready_in(
        connection: &mut PgConnection,
        account_id: &str,
        workspace_id: &str,
        cursor: i64,
        now_ms: i64,
        limit: u16,
    ) -> Result<GeneratedEventDeliveryCandidatePage, GeneratedEventDeliveryError> {
        if cursor < 0 {
            return Err(GeneratedEventDeliveryError::Invalid(
                "generated event delivery discovery cursor is invalid",
            ));
        }
        if !(0..=MAX_EXACT_MS).contains(&now_ms) {
            return Err(GeneratedEventDeliveryError::Invalid(
                "generated event delivery discovery timestamp is invalid",
            ));
        }
        let limit = i64::from(limit);
        if !(1..=MAX_DISCOVERY_PAGE_SIZE).contains(&limit) {
            return Err(GeneratedEventDeliveryError::Invalid(
                "generated event delivery discovery limit is out of range",
            ));
        }

        let mut candidates = load_ready_candidates_after(
            connection,
            account_id,
            workspace_id,
            cursor,
            now_ms,
            limit,
        )
        .await?;
        if candidates.is_empty() && cursor > 0 {
            candidates =
                load_ready_candidates_after(connection, account_id, workspace_id, 0, now_ms, limit)
                    .await?;
        }
        let next_cursor = candidates
            .last()
            .map_or(cursor, |candidate| candidate.receipt_id);
        Ok(GeneratedEventDeliveryCandidatePage {
            candidates,
            next_cursor,
        })
    }

    /// Enqueues the complete generated-event set from a validated terminal in
    /// the caller's transaction. No event fields or terminal digest are
    /// accepted independently from the terminal payload.
    pub(crate) async fn enqueue_terminal_in(
        connection: &mut PgConnection,
        terminal: &TerminalPayload,
    ) -> Result<EnqueueOutcome, GeneratedEventDeliveryError> {
        sqlx::query("SAVEPOINT native_generated_event_delivery_enqueue_v1")
            .execute(&mut *connection)
            .await?;

        let result = enqueue_terminal_set(connection, terminal).await;
        finish_enqueue_savepoint(connection, result).await
    }

    /// Verifies an existing complete delivery set without inserting or repairing rows.
    #[cfg(test)]
    pub(crate) async fn verify_terminal_in(
        connection: &mut PgConnection,
        terminal: &TerminalPayload,
    ) -> Result<Vec<GeneratedEventDeliveryReceipt>, GeneratedEventDeliveryError> {
        let parent =
            crate::postgres_terminal_store::load_generated_event_parent(connection, terminal)
                .await
                .map_err(|error| {
                    GeneratedEventDeliveryError::ParentValidation(error.to_string())
                })?;
        let intents = derive_intents(terminal, &parent)?;
        verify_delivery_intents(connection, &intents).await
    }
}

async fn migrate_event_delivery_schema(connection: &mut PgConnection) -> Result<(), String> {
    let ambiguous_legacy_test_state: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_class relation
             JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
             WHERE namespace.nspname = current_schema()
               AND relation.relname IN (
                   'native_no_match_delivery_lease_test',
                   'inngest_rust_no_match_delivery_lease_test_migrations'
               )
         )",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not inspect legacy delivery lease state: {error}"))?;
    if ambiguous_legacy_test_state {
        return Err(
            "legacy no-match delivery lease test state exists; refusing ambiguous upgrade".into(),
        );
    }

    let ledger_exists: bool = sqlx::query_scalar(
        "SELECT to_regclass('inngest_rust_event_delivery_migrations') IS NOT NULL",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not inspect event delivery migration ledger: {error}"))?;
    if !ledger_exists {
        if delivery_schema_artifacts_exist(connection).await? {
            return Err(
                "unversioned generated event delivery schema exists; refusing to adopt it".into(),
            );
        }
        sqlx::raw_sql(
            "CREATE TABLE inngest_rust_event_delivery_migrations (
                version BIGINT PRIMARY KEY,
                checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
        )
        .execute(&mut *connection)
        .await
        .map_err(|error| format!("could not create event delivery migration ledger: {error}"))?;
    }

    let migrations: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT version, checksum FROM inngest_rust_event_delivery_migrations ORDER BY version",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not read event delivery migration ledger: {error}"))?;
    if migrations
        .iter()
        .any(|(version, _)| *version > MIGRATION_V2_VERSION)
    {
        return Err("generated event delivery schema is newer than this binary".into());
    }
    if migrations.len() > MIGRATIONS.len()
        || migrations
            .iter()
            .enumerate()
            .any(|(index, (version, _))| *version != index as i64 + 1)
    {
        return Err("generated event delivery migration ledger has a version gap".into());
    }
    if migrations.is_empty() && delivery_schema_artifacts_exist(connection).await? {
        return Err(
            "unversioned generated event delivery schema exists; refusing to adopt it".into(),
        );
    }

    for ((stored_version, stored_checksum), (expected_version, migration_sql)) in
        migrations.iter().zip(MIGRATIONS.iter())
    {
        let expected_checksum = Sha256::digest(migration_sql.as_bytes()).to_vec();
        if stored_version != expected_version {
            return Err("generated event delivery migration ledger is incomplete".into());
        }
        if stored_checksum != &expected_checksum {
            return Err(format!(
                "generated event delivery migration checksum changed for version {stored_version}"
            ));
        }
    }

    for (version, migration_sql) in MIGRATIONS.iter().skip(migrations.len()) {
        sqlx::raw_sql(sqlx::AssertSqlSafe(*migration_sql))
            .execute(&mut *connection)
            .await
            .map_err(|error| {
                format!("generated event delivery PostgreSQL migration {version} failed: {error}")
            })?;
        let checksum = Sha256::digest(migration_sql.as_bytes()).to_vec();
        sqlx::query(
            "INSERT INTO inngest_rust_event_delivery_migrations(version, checksum)
             VALUES ($1, $2)",
        )
        .bind(*version)
        .bind(checksum)
        .execute(&mut *connection)
        .await
        .map_err(|error| format!("could not record event delivery migration {version}: {error}"))?;
    }

    validate_schema(connection).await?;
    Ok(())
}

async fn finish_enqueue_savepoint(
    connection: &mut PgConnection,
    result: Result<EnqueueOutcome, GeneratedEventDeliveryError>,
) -> Result<EnqueueOutcome, GeneratedEventDeliveryError> {
    match result {
        Ok(outcome) => {
            sqlx::query("RELEASE SAVEPOINT native_generated_event_delivery_enqueue_v1")
                .execute(&mut *connection)
                .await?;
            Ok(outcome)
        }
        Err(error) => {
            sqlx::query("ROLLBACK TO SAVEPOINT native_generated_event_delivery_enqueue_v1")
                .execute(&mut *connection)
                .await?;
            sqlx::query("RELEASE SAVEPOINT native_generated_event_delivery_enqueue_v1")
                .execute(&mut *connection)
                .await?;
            Err(error)
        }
    }
}

async fn enqueue_terminal_set(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<EnqueueOutcome, GeneratedEventDeliveryError> {
    let parent = crate::postgres_terminal_store::load_generated_event_parent(connection, terminal)
        .await
        .map_err(|error| GeneratedEventDeliveryError::ParentValidation(error.to_string()))?;
    let intents = derive_intents(terminal, &parent)?;
    if intents.is_empty() {
        return Err(GeneratedEventDeliveryError::Invalid(
            "generated event terminal contains no generated events",
        ));
    }

    enqueue_delivery_intents(connection, &intents).await
}

async fn enqueue_delivery_intents(
    connection: &mut PgConnection,
    intents: &[DeliveryIntent],
) -> Result<EnqueueOutcome, GeneratedEventDeliveryError> {
    if intents.is_empty() {
        return Err(GeneratedEventDeliveryError::Invalid(
            "generated event terminal contains no generated events",
        ));
    }
    if intents.iter().any(|intent| {
        !(0..=MAX_EXACT_MS).contains(&intent.terminal_finished_at_ms)
            || !(0..=MAX_EXACT_MS).contains(&intent.event_ts_ms)
    }) {
        return Err(GeneratedEventDeliveryError::Invalid(
            "generated event timestamp is invalid",
        ));
    }

    let existing = sqlx::query(
        "SELECT account_id::text AS account_id, workspace_id::text AS workspace_id,
                parent_run_id, parent_outbox_id, parent_event_internal_id, terminal_sha256,
                terminal_finished_at_ms, generated_index, event_row_id, event_internal_id,
                event_external_id, event_ts_ms, delivery_payload, delivery_sha256
         FROM native_generated_event_deliveries
         WHERE parent_run_id = $1
         ORDER BY generated_index
         FOR UPDATE",
    )
    .bind(intents[0].parent_run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;

    if !existing.is_empty() {
        verify_loaded_delivery_intents(connection, &existing, intents).await?;
        return Ok(EnqueueOutcome::Replayed);
    }

    for intent in intents {
        let conflicting_event: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM events
                 WHERE internal_id = $1 OR event_id = $2
             )",
        )
        .bind(intent.event_internal_id.as_slice())
        .bind(&intent.event_external_id)
        .fetch_one(&mut *connection)
        .await?;
        if conflicting_event {
            return Err(GeneratedEventDeliveryError::EventIdentityConflict);
        }
    }

    let mut event_row_ids = Vec::with_capacity(intents.len());
    for intent in intents {
        let event_row_id: i64 = sqlx::query_scalar(
            "INSERT INTO events
             (internal_id, account_id, workspace_id, received_at, event_id, event_name,
              event_data, event_user, event_v, event_ts)
             VALUES ($1, $2, $3,
                     TIMESTAMP 'epoch'
                         + (INTERVAL '1 day' * (($4::bigint / 86400000)::integer))
                         + (INTERVAL '1 millisecond' * (($4::bigint % 86400000)::integer)),
                     $5, $6, $7, $8, $9,
                     TIMESTAMP 'epoch'
                         + (INTERVAL '1 day' * (($10::bigint / 86400000)::integer))
                         + (INTERVAL '1 millisecond' * (($10::bigint % 86400000)::integer)))
             RETURNING rust_row_id",
        )
        .bind(intent.event_internal_id.as_slice())
        .bind(&intent.account_id)
        .bind(&intent.workspace_id)
        .bind(intent.terminal_finished_at_ms)
        .bind(&intent.event_external_id)
        .bind(&intent.event_name)
        .bind(&intent.event_data)
        .bind(&intent.event_user)
        .bind(&intent.event_v)
        .bind(intent.event_ts_ms)
        .fetch_one(&mut *connection)
        .await?;
        event_row_ids.push(event_row_id);
    }

    for (intent, event_row_id) in intents.iter().zip(&event_row_ids) {
        verify_event_row(connection, *event_row_id, intent).await?;
    }

    for (intent, event_row_id) in intents.iter().zip(event_row_ids) {
        let inserted = sqlx::query(
            "INSERT INTO native_generated_event_deliveries
             (account_id, workspace_id, parent_run_id, parent_outbox_id,
              parent_event_internal_id, terminal_sha256, terminal_finished_at_ms,
              generated_index, event_row_id, event_internal_id, event_external_id,
              event_ts_ms, delivery_payload, delivery_sha256)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
             ON CONFLICT DO NOTHING",
        )
        .bind(&intent.account_id)
        .bind(&intent.workspace_id)
        .bind(intent.parent_run_id.as_slice())
        .bind(intent.parent_outbox_id)
        .bind(intent.parent_event_internal_id.as_slice())
        .bind(&intent.terminal_sha256)
        .bind(intent.terminal_finished_at_ms)
        .bind(intent.generated_index)
        .bind(event_row_id)
        .bind(intent.event_internal_id.as_slice())
        .bind(&intent.event_external_id)
        .bind(intent.event_ts_ms)
        .bind(&intent.delivery_payload)
        .bind(&intent.delivery_sha256)
        .execute(&mut *connection)
        .await?;
        if inserted.rows_affected() != 1 {
            return Err(GeneratedEventDeliveryError::ReplayMismatch);
        }
    }

    Ok(EnqueueOutcome::Inserted)
}

#[cfg(test)]
async fn verify_delivery_intents(
    connection: &mut PgConnection,
    intents: &[DeliveryIntent],
) -> Result<Vec<GeneratedEventDeliveryReceipt>, GeneratedEventDeliveryError> {
    if intents.is_empty() {
        return Err(GeneratedEventDeliveryError::ReplayMismatch);
    }
    let existing = sqlx::query(
        "SELECT account_id::text AS account_id, workspace_id::text AS workspace_id,
                parent_run_id, parent_outbox_id, parent_event_internal_id, terminal_sha256,
                terminal_finished_at_ms, generated_index, event_row_id, event_internal_id,
                event_external_id, event_ts_ms, delivery_payload, delivery_sha256
         FROM native_generated_event_deliveries
         WHERE parent_run_id = $1
         ORDER BY generated_index
         FOR UPDATE",
    )
    .bind(intents[0].parent_run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    let event_row_ids = verify_loaded_delivery_intents(connection, &existing, intents).await?;
    Ok(intents
        .iter()
        .zip(event_row_ids)
        .map(|(intent, event_row_id)| GeneratedEventDeliveryReceipt {
            generated_index: intent.generated_index,
            event_row_id,
            event_internal_id: intent.event_internal_id,
            event_external_id: intent.event_external_id.clone(),
            delivery_sha256: intent.delivery_sha256.clone(),
        })
        .collect())
}

async fn verify_loaded_delivery_intents(
    connection: &mut PgConnection,
    existing: &[sqlx::postgres::PgRow],
    intents: &[DeliveryIntent],
) -> Result<Vec<i64>, GeneratedEventDeliveryError> {
    if existing.len() != intents.len() {
        return Err(GeneratedEventDeliveryError::ReplayMismatch);
    }
    let mut event_row_ids = Vec::with_capacity(intents.len());
    for (row, intent) in existing.iter().zip(intents) {
        if !delivery_row_matches(row, intent)? {
            return Err(GeneratedEventDeliveryError::ReplayMismatch);
        }
        let event_row_id: i64 = row.try_get("event_row_id")?;
        verify_event_row(connection, event_row_id, intent).await?;
        event_row_ids.push(event_row_id);
    }
    Ok(event_row_ids)
}

fn derive_intents(
    terminal: &TerminalPayload,
    parent: &GeneratedEventParent,
) -> Result<Vec<DeliveryIntent>, GeneratedEventDeliveryError> {
    let terminal_finished_at_ms = terminal.payload().finished_at_ms;
    if !(0..=MAX_EXACT_MS).contains(&terminal_finished_at_ms) {
        return Err(GeneratedEventDeliveryError::Invalid(
            "generated event terminal timestamp is invalid",
        ));
    }

    terminal
        .payload()
        .all_generated_events()
        .enumerate()
        .map(|(index, generated)| {
            if usize::from(generated.generated_index) != index {
                return Err(GeneratedEventDeliveryError::Invalid(
                    "generated event indices are not contiguous and ordered",
                ));
            }
            let generated_index = i32::try_from(index).map_err(|_| {
                GeneratedEventDeliveryError::Invalid("generated event index is out of range")
            })?;
            let event_internal_id =
                ulid::Ulid::from_string(&generated.internal_id).map_err(|_| {
                    GeneratedEventDeliveryError::Invalid(
                        "generated event internal ID is not a canonical ULID",
                    )
                })?;
            let event_external_id =
                ulid::Ulid::from_string(&generated.external_id).map_err(|_| {
                    GeneratedEventDeliveryError::Invalid(
                        "generated event external ID is not a canonical ULID",
                    )
                })?;
            if event_internal_id.to_string() != generated.internal_id
                || event_external_id.to_string() != generated.external_id
            {
                return Err(GeneratedEventDeliveryError::Invalid(
                    "generated event IDs are not canonical ULIDs",
                ));
            }

            let event =
                ProjectionEventV1::from_json(&generated.delivery_event_json).map_err(|_| {
                    GeneratedEventDeliveryError::Invalid(
                        "generated event delivery payload is not a supported event",
                    )
                })?;
            let event_data: serde_json::Value = serde_json::from_str(&generated.sql_data_json)
                .map_err(|_| {
                    GeneratedEventDeliveryError::Invalid("generated event SQL data is invalid JSON")
                })?;
            let event_user: serde_json::Value = serde_json::from_str(&generated.sql_user_json)
                .map_err(|_| {
                    GeneratedEventDeliveryError::Invalid("generated event SQL user is invalid JSON")
                })?;
            let expected_data = event.data.clone().unwrap_or_else(|| serde_json::json!({}));
            let expected_user = event.user.clone().unwrap_or(serde_json::Value::Null);
            if event.id != generated.external_id
                || event.id != event_external_id.to_string()
                || generated.internal_id != event_internal_id.to_string()
                || event_data != expected_data
                || event_user != expected_user
                || event.ts < 0
                || event.ts > MAX_EXACT_MS
            {
                return Err(GeneratedEventDeliveryError::Invalid(
                    "generated event projections do not match the validated terminal payload",
                ));
            }

            Ok(DeliveryIntent {
                account_id: parent.account_id.clone(),
                workspace_id: parent.workspace_id.clone(),
                parent_run_id: parent.parent_run_id,
                parent_outbox_id: parent.parent_outbox_id,
                parent_event_internal_id: parent.parent_event_internal_id,
                terminal_sha256: terminal.digest().to_owned(),
                terminal_finished_at_ms,
                generated_index,
                event_internal_id: event_internal_id.to_bytes(),
                event_external_id: generated.external_id.clone(),
                event_ts_ms: event.ts,
                delivery_payload: generated.delivery_event_json.clone(),
                delivery_sha256: hex_digest(generated.delivery_event_json.as_bytes()),
                event_name: event.name,
                event_data: generated.sql_data_json.clone(),
                event_user: generated.sql_user_json.clone(),
                event_v: (!event.v.is_empty()).then_some(event.v),
            })
        })
        .collect()
}

fn delivery_row_matches(
    row: &sqlx::postgres::PgRow,
    intent: &DeliveryIntent,
) -> Result<bool, sqlx::Error> {
    Ok(row.try_get::<String, _>("account_id")? == intent.account_id
        && row.try_get::<String, _>("workspace_id")? == intent.workspace_id
        && row.try_get::<Vec<u8>, _>("parent_run_id")?.as_slice()
            == intent.parent_run_id.as_slice()
        && row.try_get::<i64, _>("parent_outbox_id")? == intent.parent_outbox_id
        && row
            .try_get::<Vec<u8>, _>("parent_event_internal_id")?
            .as_slice()
            == intent.parent_event_internal_id.as_slice()
        && row.try_get::<String, _>("terminal_sha256")? == intent.terminal_sha256
        && row.try_get::<i64, _>("terminal_finished_at_ms")? == intent.terminal_finished_at_ms
        && row.try_get::<i32, _>("generated_index")? == intent.generated_index
        && row.try_get::<Vec<u8>, _>("event_internal_id")?.as_slice()
            == intent.event_internal_id.as_slice()
        && row.try_get::<String, _>("event_external_id")? == intent.event_external_id
        && row.try_get::<i64, _>("event_ts_ms")? == intent.event_ts_ms
        && row.try_get::<String, _>("delivery_payload")? == intent.delivery_payload
        && row.try_get::<String, _>("delivery_sha256")? == intent.delivery_sha256)
}

async fn verify_event_row(
    connection: &mut PgConnection,
    event_row_id: i64,
    intent: &DeliveryIntent,
) -> Result<(), GeneratedEventDeliveryError> {
    let row = sqlx::query(
        "SELECT internal_id, account_id::text AS account_id, workspace_id::text AS workspace_id,
                source, source_id,
                (EXTRACT(EPOCH FROM received_at) * 1000000)::bigint AS received_at_us,
                event_id, event_name, event_data, event_user, event_v,
                (EXTRACT(EPOCH FROM event_ts) * 1000000)::bigint AS event_ts_us
         FROM events WHERE rust_row_id = $1",
    )
    .bind(event_row_id)
    .fetch_optional(&mut *connection)
    .await?;
    let Some(row) = row else {
        return Err(GeneratedEventDeliveryError::ReplayMismatch);
    };
    let snapshot = EventRowSnapshot {
        internal_id: row.try_get("internal_id")?,
        account_id: row.try_get("account_id")?,
        workspace_id: row.try_get("workspace_id")?,
        source: row.try_get("source")?,
        source_id: row.try_get("source_id")?,
        received_at_us: row.try_get("received_at_us")?,
        event_id: row.try_get("event_id")?,
        event_name: row.try_get("event_name")?,
        event_data: row.try_get("event_data")?,
        event_user: row.try_get("event_user")?,
        event_v: row.try_get("event_v")?,
        event_ts_us: row.try_get("event_ts_us")?,
    };
    let expected = EventRowSnapshot {
        internal_id: intent.event_internal_id.to_vec(),
        account_id: Some(intent.account_id.clone()),
        workspace_id: Some(intent.workspace_id.clone()),
        source: None,
        source_id: None,
        received_at_us: exact_millis_as_micros(intent.terminal_finished_at_ms)?,
        event_id: intent.event_external_id.clone(),
        event_name: intent.event_name.clone(),
        event_data: intent.event_data.clone(),
        event_user: intent.event_user.clone(),
        event_v: intent.event_v.clone(),
        event_ts_us: exact_millis_as_micros(intent.event_ts_ms)?,
    };
    if snapshot != expected {
        return Err(GeneratedEventDeliveryError::ReplayMismatch);
    }
    Ok(())
}

fn is_canonical_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|parsed| parsed.hyphenated().to_string() == value)
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn hex_digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn exact_millis_as_micros(timestamp_ms: i64) -> Result<i64, GeneratedEventDeliveryError> {
    if !(0..=MAX_EXACT_MS).contains(&timestamp_ms) {
        return Err(GeneratedEventDeliveryError::Invalid(
            "generated event timestamp is invalid",
        ));
    }
    timestamp_ms
        .checked_mul(1_000)
        .ok_or(GeneratedEventDeliveryError::Invalid(
            "generated event timestamp is invalid",
        ))
}

async fn validate_schema(connection: &mut PgConnection) -> Result<(), String> {
    let table_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('native_generated_event_deliveries') IS NOT NULL")
            .fetch_one(&mut *connection)
            .await
            .map_err(|error| {
                format!("could not validate generated event delivery schema: {error}")
            })?;
    if !table_exists {
        return Err("generated event delivery schema does not match its migration".into());
    }

    let constraints: Vec<(String, String, String, bool, bool, bool)> = sqlx::query_as(
        "SELECT conname, contype::text, pg_get_constraintdef(oid),
                condeferrable, condeferred, convalidated
         FROM pg_constraint
         WHERE conrelid = 'native_generated_event_deliveries'::regclass
         ORDER BY conname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate generated event delivery constraints: {error}"))?;
    if !delivery_constraints_match(&constraints) {
        return Err("generated event delivery schema does not match its migration".into());
    }

    let valid_trigger: bool = sqlx::query_scalar(
        "SELECT EXISTS (
                 SELECT 1 FROM pg_trigger
                 WHERE tgrelid = 'native_generated_event_deliveries'::regclass
                   AND tgname = 'native_generated_event_delivery_immutable'
                   AND NOT tgisinternal AND tgenabled <> 'D'
                   AND (tgtype & 24) = 24
             )
             AND to_regprocedure('native_generated_event_delivery_immutable()') IS NOT NULL",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate generated event delivery trigger: {error}"))?;
    if !valid_trigger {
        return Err("generated event delivery schema does not match its migration".into());
    }
    validate_delivery_indexes(connection).await?;
    validate_delivery_lease_schema(connection).await?;
    Ok(())
}

async fn delivery_schema_artifacts_exist(connection: &mut PgConnection) -> Result<bool, String> {
    sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_class relation
             JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
             WHERE namespace.nspname = current_schema()
               AND relation.relname IN (
                   'native_generated_event_deliveries',
                   'native_generated_event_delivery_leases',
                   'native_generated_event_deliveries_tenant_id_idx'
               )
         )
         OR to_regprocedure('native_generated_event_delivery_immutable()') IS NOT NULL",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not inspect event delivery schema artifacts: {error}"))
}

const READY_CANDIDATES_AFTER_SQL: &str =
    "SELECT delivery.id, delivery.parent_run_id, delivery.generated_index
    FROM native_generated_event_deliveries delivery
    LEFT JOIN native_generated_event_delivery_leases lease
      ON lease.receipt_id = delivery.id
    WHERE delivery.account_id = $1 AND delivery.workspace_id = $2
      AND delivery.id > $3
      AND (lease.receipt_id IS NULL OR
           (lease.acknowledged_at_ms IS NULL AND
            (lease.lease_until_ms IS NULL OR lease.lease_until_ms <= $4)))
    ORDER BY delivery.id
    LIMIT $5";
async fn load_ready_candidates_after(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    cursor: i64,
    now_ms: i64,
    limit: i64,
) -> Result<Vec<GeneratedEventDeliveryCandidate>, GeneratedEventDeliveryError> {
    load_ready_candidates(
        connection,
        READY_CANDIDATES_AFTER_SQL,
        account_id,
        workspace_id,
        cursor,
        now_ms,
        limit,
    )
    .await
}

async fn load_ready_candidates(
    connection: &mut PgConnection,
    query: &'static str,
    account_id: &str,
    workspace_id: &str,
    cursor: i64,
    now_ms: i64,
    limit: i64,
) -> Result<Vec<GeneratedEventDeliveryCandidate>, GeneratedEventDeliveryError> {
    let rows = sqlx::query(query)
        .bind(account_id)
        .bind(workspace_id)
        .bind(cursor)
        .bind(now_ms)
        .bind(limit)
        .fetch_all(&mut *connection)
        .await?;
    rows.into_iter()
        .map(|row| {
            let parent_run_id: Vec<u8> = row.try_get("parent_run_id")?;
            let parent_run_id: [u8; 16] = parent_run_id.try_into().map_err(|_| {
                GeneratedEventDeliveryError::Invalid(
                    "generated event delivery parent run ID is invalid",
                )
            })?;
            Ok(GeneratedEventDeliveryCandidate {
                receipt_id: row.try_get("id")?,
                parent_run_id,
                generated_index: row.try_get("generated_index")?,
            })
        })
        .collect()
}

async fn validate_delivery_indexes(connection: &mut PgConnection) -> Result<(), String> {
    let indexes: Vec<DeliveryIndexRow> = sqlx::query_as(
        "SELECT index_relation.relname, index_row.indisunique, index_row.indisprimary,
                index_row.indisvalid, index_row.indisready, index_row.indpred IS NULL,
                index_row.indexprs IS NULL, index_row.indnkeyatts, index_row.indnatts,
                ARRAY(
                    SELECT COALESCE(attribute.attname::text, '<expression>')
                    FROM unnest(index_row.indkey::smallint[]) WITH ORDINALITY
                        AS index_key(attnum, ordinal)
                    LEFT JOIN pg_attribute attribute
                      ON attribute.attrelid = index_row.indrelid
                     AND attribute.attnum = index_key.attnum
                    WHERE index_key.ordinal <= index_row.indnatts
                    ORDER BY index_key.ordinal
                )
         FROM pg_index index_row
         JOIN pg_class table_relation ON table_relation.oid = index_row.indrelid
         JOIN pg_namespace namespace ON namespace.oid = table_relation.relnamespace
         JOIN pg_class index_relation ON index_relation.oid = index_row.indexrelid
         WHERE namespace.nspname = current_schema()
           AND table_relation.relname = 'native_generated_event_deliveries'
         ORDER BY index_relation.relname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate generated event delivery indexes: {error}"))?;
    let expected_indexes = [
        (
            "native_generated_event_deliveries_event_external_id_key",
            true,
            false,
            vec!["event_external_id"],
        ),
        (
            "native_generated_event_deliveries_event_internal_id_key",
            true,
            false,
            vec!["event_internal_id"],
        ),
        (
            "native_generated_event_deliveries_event_row_id_key",
            true,
            false,
            vec!["event_row_id"],
        ),
        (
            "native_generated_event_deliveries_parent_order_key",
            true,
            false,
            vec![
                "account_id",
                "workspace_id",
                "parent_run_id",
                "generated_index",
            ],
        ),
        (
            "native_generated_event_deliveries_pkey",
            true,
            true,
            vec!["id"],
        ),
        (
            "native_generated_event_deliveries_tenant_id_idx",
            false,
            false,
            vec!["account_id", "workspace_id", "id"],
        ),
    ];
    let indexes_match = indexes.len() == expected_indexes.len()
        && indexes.iter().all(
            |(
                name,
                unique,
                primary,
                valid,
                ready,
                no_predicate,
                no_expressions,
                key_count,
                attr_count,
                keys,
            )| {
                *valid
                    && *ready
                    && *no_predicate
                    && *no_expressions
                    && *key_count == *attr_count
                    && expected_indexes.iter().any(
                        |(expected_name, expected_unique, expected_primary, expected_keys)| {
                            name == expected_name
                                && unique == expected_unique
                                && primary == expected_primary
                                && keys
                                    .iter()
                                    .map(String::as_str)
                                    .eq(expected_keys.iter().copied())
                        },
                    )
            },
        );
    if !indexes_match {
        return Err(format!(
            "generated event delivery schema does not match its migration (indexes: {indexes:?})"
        ));
    }
    Ok(())
}

async fn validate_delivery_lease_schema(connection: &mut PgConnection) -> Result<(), String> {
    let table_matches: bool = sqlx::query_scalar(
        "SELECT COALESCE((
             SELECT relkind = 'r' AND relpersistence = 'p'
             FROM pg_class
             WHERE oid = to_regclass('native_generated_event_delivery_leases')
         ), FALSE)",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate generated event delivery lease table: {error}"))?;
    if !table_matches {
        return Err("generated event delivery lease schema does not match its migration".into());
    }

    let columns: Vec<DeliveryLeaseColumnRow> = sqlx::query_as(
        "SELECT column_name, data_type, character_maximum_length, is_nullable,
                column_default, is_identity, identity_generation, is_generated,
                generation_expression
         FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND table_name = 'native_generated_event_delivery_leases'
         ORDER BY ordinal_position",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| {
        format!("could not validate generated event delivery lease columns: {error}")
    })?;
    let expected_columns = [
        ("receipt_id", "bigint", None, "NO", None),
        ("account_id", "character", Some(36), "NO", None),
        ("workspace_id", "character", Some(36), "NO", None),
        ("parent_run_id", "bytea", None, "NO", None),
        ("generated_index", "integer", None, "NO", None),
        ("generation", "bigint", None, "NO", Some("0")),
        ("lease_token", "uuid", None, "YES", None),
        ("lease_until_ms", "bigint", None, "YES", None),
        ("acknowledged_at_ms", "bigint", None, "YES", None),
    ];
    let columns_match = columns.len() == expected_columns.len()
        && columns.iter().zip(expected_columns).all(
            |(
                (
                    name,
                    data_type,
                    length,
                    nullable,
                    default,
                    identity,
                    identity_generation,
                    generated,
                    generation_expression,
                ),
                (
                    expected_name,
                    expected_type,
                    expected_length,
                    expected_nullable,
                    expected_default,
                ),
            )| {
                name == expected_name
                    && data_type == expected_type
                    && *length == expected_length
                    && nullable == expected_nullable
                    && default.as_deref() == expected_default
                    && identity == "NO"
                    && identity_generation.is_none()
                    && generated == "NEVER"
                    && generation_expression.is_none()
            },
        );
    if !columns_match {
        return Err(format!(
            "generated event delivery lease schema does not match its migration (columns: {columns:?})"
        ));
    }

    let constraints: Vec<(String, String, String, bool, bool, bool)> = sqlx::query_as(
        "SELECT constraint_row.conname, constraint_row.contype::text,
                pg_get_constraintdef(constraint_row.oid), constraint_row.condeferrable,
                constraint_row.condeferred, constraint_row.convalidated
         FROM pg_constraint constraint_row
         JOIN pg_class relation ON relation.oid = constraint_row.conrelid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         WHERE namespace.nspname = current_schema()
           AND relation.relname = 'native_generated_event_delivery_leases'
         ORDER BY constraint_row.conname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| {
        format!("could not validate generated event delivery lease constraints: {error}")
    })?;
    let expected_constraints = [
        (
            "native_generated_event_delivery_leases_generated_index_check",
            "c",
            "check((generated_index>=0))",
        ),
        (
            "native_generated_event_delivery_leases_generation_check",
            "c",
            "check((generation>=0))",
        ),
        (
            "native_generated_event_delivery_leases_identity_key",
            "u",
            "unique(account_id,workspace_id,parent_run_id,generated_index)",
        ),
        (
            "native_generated_event_delivery_leases_lease_token_key",
            "u",
            "unique(lease_token)",
        ),
        (
            "native_generated_event_delivery_leases_parent_run_id_check",
            "c",
            "check((octet_length(parent_run_id)=16))",
        ),
        (
            "native_generated_event_delivery_leases_pkey",
            "p",
            "primarykey(receipt_id)",
        ),
        (
            "native_generated_event_delivery_leases_receipt_id_fkey",
            "f",
            "foreignkey(receipt_id)referencesnative_generated_event_deliveries(id)ondeleterestrict",
        ),
        (
            "native_generated_event_delivery_leases_receipt_identity_fkey",
            "f",
            "foreignkey(account_id,workspace_id,parent_run_id,generated_index)referencesnative_generated_event_deliveries(account_id,workspace_id,parent_run_id,generated_index)ondeleterestrict",
        ),
        (
            "native_generated_event_delivery_leases_state_check",
            "c",
            "check((((generation=0)and(lease_tokenisnull)and(lease_until_msisnull)and(acknowledged_at_msisnull))or((generation>0)and(lease_tokenisnotnull)and(lease_until_msisnotnull)and((lease_until_ms>=0)and(lease_until_ms<='9007199254740991'::bigint))and((acknowledged_at_msisnull)or((acknowledged_at_ms>=0)and(acknowledged_at_ms<=(lease_until_ms-1)))))))",
        ),
    ];
    let constraints_match = constraints.len() == expected_constraints.len()
        && constraints.iter().all(
            |(name, kind, definition, deferrable, deferred, validated)| {
                !deferrable
                    && !deferred
                    && *validated
                    && expected_constraints.iter().any(
                        |(expected_name, expected_kind, expected_definition)| {
                            name == expected_name
                                && kind == expected_kind
                                && normalize_constraint_definition(definition)
                                    == *expected_definition
                        },
                    )
            },
        );
    if !constraints_match {
        return Err(format!(
            "generated event delivery lease schema does not match its migration (constraints: {constraints:?})"
        ));
    }

    let indexes: Vec<DeliveryIndexRow> = sqlx::query_as(
        "SELECT index_relation.relname, index_row.indisunique, index_row.indisprimary,
                index_row.indisvalid, index_row.indisready, index_row.indpred IS NULL,
                index_row.indexprs IS NULL, index_row.indnkeyatts, index_row.indnatts,
                ARRAY(
                    SELECT COALESCE(attribute.attname::text, '<expression>')
                    FROM unnest(index_row.indkey::smallint[]) WITH ORDINALITY
                        AS index_key(attnum, ordinal)
                    LEFT JOIN pg_attribute attribute
                      ON attribute.attrelid = index_row.indrelid
                     AND attribute.attnum = index_key.attnum
                    WHERE index_key.ordinal <= index_row.indnatts
                    ORDER BY index_key.ordinal
                )
         FROM pg_index index_row
         JOIN pg_class table_relation ON table_relation.oid = index_row.indrelid
         JOIN pg_namespace namespace ON namespace.oid = table_relation.relnamespace
         JOIN pg_class index_relation ON index_relation.oid = index_row.indexrelid
         WHERE namespace.nspname = current_schema()
           AND table_relation.relname = 'native_generated_event_delivery_leases'
         ORDER BY index_relation.relname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| {
        format!("could not validate generated event delivery lease indexes: {error}")
    })?;
    let expected_indexes = [
        (
            "native_generated_event_delivery_leases_identity_key",
            false,
            vec![
                "account_id",
                "workspace_id",
                "parent_run_id",
                "generated_index",
            ],
        ),
        (
            "native_generated_event_delivery_leases_lease_token_key",
            false,
            vec!["lease_token"],
        ),
        (
            "native_generated_event_delivery_leases_pkey",
            true,
            vec!["receipt_id"],
        ),
    ];
    let indexes_match = indexes.len() == expected_indexes.len()
        && indexes.iter().all(
            |(
                name,
                unique,
                primary,
                valid,
                ready,
                no_predicate,
                no_expressions,
                key_count,
                attr_count,
                keys,
            )| {
                *unique
                    && *valid
                    && *ready
                    && *no_predicate
                    && *no_expressions
                    && *key_count == *attr_count
                    && expected_indexes.iter().any(
                        |(expected_name, expected_primary, expected_keys)| {
                            name == expected_name
                                && *primary == *expected_primary
                                && keys
                                    .iter()
                                    .map(String::as_str)
                                    .eq(expected_keys.iter().copied())
                        },
                    )
            },
        );
    if !indexes_match {
        return Err(format!(
            "generated event delivery lease schema does not match its migration (indexes: {indexes:?})"
        ));
    }
    Ok(())
}

fn delivery_constraints_match(actual: &[(String, String, String, bool, bool, bool)]) -> bool {
    let expected = [
        (
            "native_generated_event_deliveries_delivery_sha256_check",
            "c",
            "check((delivery_sha256~'^[0-9a-f]{64}$'::text))",
        ),
        (
            "native_generated_event_deliveries_event_external_id_check",
            "c",
            "check((length((event_external_id)::text)>0))",
        ),
        (
            "native_generated_event_deliveries_event_external_id_key",
            "u",
            "unique(event_external_id)",
        ),
        (
            "native_generated_event_deliveries_event_internal_id_check",
            "c",
            "check((octet_length(event_internal_id)=16))",
        ),
        (
            "native_generated_event_deliveries_event_internal_id_key",
            "u",
            "unique(event_internal_id)",
        ),
        (
            "native_generated_event_deliveries_event_row_id_fkey",
            "f",
            "foreignkey(event_row_id)referencesevents(rust_row_id)ondeleterestrict",
        ),
        (
            "native_generated_event_deliveries_event_row_id_key",
            "u",
            "unique(event_row_id)",
        ),
        (
            "native_generated_event_deliveries_event_ts_ms_check",
            "c",
            "check(((event_ts_ms>=0)and(event_ts_ms<='9007199254740991'::bigint)))",
        ),
        (
            "native_generated_event_deliverie_parent_event_internal_id_check",
            "c",
            "check((octet_length(parent_event_internal_id)=16))",
        ),
        (
            "native_generated_event_deliveries_parent_order_key",
            "u",
            "unique(account_id,workspace_id,parent_run_id,generated_index)",
        ),
        (
            "native_generated_event_deliveries_parent_outbox_id_fkey",
            "f",
            "foreignkey(parent_outbox_id)referencesnative_outbox(id)ondeleterestrict",
        ),
        (
            "native_generated_event_deliveries_parent_run_id_check",
            "c",
            "check((octet_length(parent_run_id)=16))",
        ),
        (
            "native_generated_event_deliveries_payload_identity_check",
            "c",
            "check(((jsonb_typeof((delivery_payload)::jsonb)='object'::text)and(coalesce(((delivery_payload)::jsonb->>'id'::text),''::text)=(event_external_id)::text)))",
        ),
        (
            "native_generated_event_deliveries_pkey",
            "p",
            "primarykey(id)",
        ),
        (
            "native_generated_event_deliveries_terminal_finished_at_ms_check",
            "c",
            "check(((terminal_finished_at_ms>=0)and(terminal_finished_at_ms<='9007199254740991'::bigint)))",
        ),
        (
            "native_generated_event_deliveries_terminal_sha256_check",
            "c",
            "check((terminal_sha256~'^[0-9a-f]{64}$'::text))",
        ),
        (
            "native_generated_event_deliveries_generated_index_check",
            "c",
            "check((generated_index>=0))",
        ),
    ];
    actual.len() == expected.len()
        && actual.iter().all(
            |(name, kind, definition, deferrable, deferred, validated)| {
                !deferrable
                    && !deferred
                    && *validated
                    && expected
                        .iter()
                        .any(|(expected_name, expected_kind, expected_definition)| {
                            name == expected_name
                                && kind == expected_kind
                                && normalize_constraint_definition(definition)
                                    == *expected_definition
                        })
            },
        )
}

fn normalize_constraint_definition(definition: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres_terminal_store::{
        PostgresTerminalStore, tests::generated_event_delivery_terminal_fixture,
    };
    use sqlx::{Acquire, postgres::PgPoolOptions};
    use std::{env, time::Duration};

    type StoredEventRow = (
        Vec<u8>,
        Option<String>,
        Option<String>,
        i64,
        String,
        String,
        String,
        String,
        Option<String>,
        i64,
    );

    async fn database(uri: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(5))
            .connect(uri)
            .await
            .unwrap()
    }

    async fn migrate(pool: &PgPool) {
        PostgresTerminalStore::new(pool.clone())
            .migrate()
            .await
            .unwrap();
        PostgresGeneratedEventDeliveryRepository::migrate(pool)
            .await
            .unwrap();
    }

    async fn assert_timestamp_constraint_drift_rejected(
        pool: &PgPool,
        constraint: &str,
        valid_expression: &str,
        replacement: Option<(&str, bool)>,
    ) {
        let ledger_checksum_before: Vec<u8> = sqlx::query_scalar(
            "SELECT checksum FROM inngest_rust_event_delivery_migrations WHERE version=1",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE native_generated_event_deliveries DROP CONSTRAINT {constraint}"
        )))
        .execute(pool)
        .await
        .unwrap();
        if let Some((expression, not_valid)) = replacement {
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE native_generated_event_deliveries
                 ADD CONSTRAINT {constraint} CHECK ({expression}){}",
                if not_valid { " NOT VALID" } else { "" }
            )))
            .execute(pool)
            .await
            .unwrap();
        }

        let error = PostgresGeneratedEventDeliveryRepository::migrate(pool)
            .await
            .unwrap_err();
        assert!(
            error.contains("schema does not match"),
            "timestamp constraint drift must be rejected for {constraint}: {error}"
        );
        let ledger_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM inngest_rust_event_delivery_migrations WHERE version=1",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(
            ledger_count, 1,
            "drift must leave the migration ledger intact"
        );
        let ledger_checksum_after: Vec<u8> = sqlx::query_scalar(
            "SELECT checksum FROM inngest_rust_event_delivery_migrations WHERE version=1",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(
            ledger_checksum_after, ledger_checksum_before,
            "drift must not change the migration checksum"
        );

        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE native_generated_event_deliveries DROP CONSTRAINT IF EXISTS {constraint}"
        )))
        .execute(pool)
        .await
        .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE native_generated_event_deliveries
             ADD CONSTRAINT {constraint} CHECK ({valid_expression})"
        )))
        .execute(pool)
        .await
        .unwrap();
        PostgresGeneratedEventDeliveryRepository::migrate(pool)
            .await
            .unwrap();
    }

    fn set_intent_timestamps(
        intents: &mut [DeliveryIntent],
        received_at_ms: i64,
        event_ts_ms: i64,
    ) {
        for intent in intents {
            intent.terminal_finished_at_ms = received_at_ms;
            intent.event_ts_ms = event_ts_ms;
            let mut payload: serde_json::Value =
                serde_json::from_str(&intent.delivery_payload).unwrap();
            payload["ts"] = serde_json::json!(event_ts_ms);
            intent.delivery_payload = serde_json::to_string(&payload).unwrap();
            intent.delivery_sha256 = hex_digest(intent.delivery_payload.as_bytes());
        }
    }

    async fn enqueue_intents_in_savepoint(
        connection: &mut PgConnection,
        intents: &[DeliveryIntent],
    ) -> Result<EnqueueOutcome, GeneratedEventDeliveryError> {
        sqlx::query("SAVEPOINT native_generated_event_delivery_enqueue_v1")
            .execute(&mut *connection)
            .await?;
        let result = enqueue_delivery_intents(connection, intents).await;
        finish_enqueue_savepoint(connection, result).await
    }

    #[tokio::test]
    async fn postgres_generated_event_delivery_lease_upgrade_preserves_populated_receipts_and_rolls_back()
     {
        let Some(uri) = env::var("RUST_EVENT_DELIVERY_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL generated event delivery; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        migrate(&pool).await;

        let terminal = generated_event_delivery_terminal_fixture(&pool).await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                &mut transaction,
                &terminal,
            )
            .await
            .unwrap(),
            EnqueueOutcome::Inserted
        );
        transaction.commit().await.unwrap();
        drop(connection);
        let parent = crate::postgres_terminal_store::load_generated_event_parent(
            &mut pool.acquire().await.unwrap(),
            &terminal,
        )
        .await
        .unwrap();
        let receipt_count_before: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(receipt_count_before > 0);
        let first_receipt_id: i64 = sqlx::query_scalar(
            "SELECT min(id) FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();

        let version_one_checksum: Vec<u8> = sqlx::query_scalar(
            "SELECT checksum FROM inngest_rust_event_delivery_migrations WHERE version=1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let version_one_checksum_hex: String = version_one_checksum
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            version_one_checksum_hex,
            "f604e56e6b6951d5aa33d35c07a9702b7737d041443aae5eede24b4f6303fc68",
            "migration 009 checksum must remain stable"
        );

        sqlx::query("DROP TABLE native_generated_event_delivery_leases")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX native_generated_event_deliveries_tenant_id_idx")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM inngest_rust_event_delivery_migrations WHERE version=2")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE native_generated_event_deliveries_tenant_id_idx (id BIGINT)")
            .execute(&pool)
            .await
            .unwrap();

        let error = PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap_err();
        assert!(
            error.contains("migration 2 failed"),
            "upgrade collision should fail inside version 2: {error}"
        );
        let lease_table_exists: bool = sqlx::query_scalar(
            "SELECT to_regclass('native_generated_event_delivery_leases') IS NOT NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            !lease_table_exists,
            "failed upgrade must roll back its table"
        );
        let version_two_entries: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM inngest_rust_event_delivery_migrations WHERE version=2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            version_two_entries, 0,
            "failed upgrade must not advance ledger"
        );
        let receipt_count_after_failure: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(receipt_count_after_failure, receipt_count_before);

        sqlx::query("DROP TABLE native_generated_event_deliveries_tenant_id_idx")
            .execute(&pool)
            .await
            .unwrap();
        PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap();
        let receipt_count_after_upgrade: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(receipt_count_after_upgrade, receipt_count_before);
        let lease_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_generated_event_delivery_leases lease
             JOIN native_generated_event_deliveries delivery ON delivery.id=lease.receipt_id
             WHERE delivery.parent_run_id=$1",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(lease_rows, 0, "upgrade must not invent prior claims");

        let candidates = PostgresGeneratedEventDeliveryRepository::discover_ready_in(
            &mut pool.acquire().await.unwrap(),
            &parent.account_id,
            &parent.workspace_id,
            first_receipt_id - 1,
            0,
            128,
        )
        .await
        .unwrap();
        assert_eq!(
            candidates
                .candidates
                .iter()
                .filter(|candidate| candidate.parent_run_id == parent.parent_run_id)
                .count() as i64,
            receipt_count_before,
            "pre-existing receipts must discover as never claimed after upgrade"
        );

        let version_two_checksum: Vec<u8> = sqlx::query_scalar(
            "SELECT checksum FROM inngest_rust_event_delivery_migrations WHERE version=2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE inngest_rust_event_delivery_migrations SET checksum=$1 WHERE version=2",
        )
        .bind(vec![0_u8; 32])
        .execute(&pool)
        .await
        .unwrap();
        let error = PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap_err();
        assert!(
            error.contains("checksum changed for version 2"),
            "a changed migration checksum must fail closed: {error}"
        );
        sqlx::query(
            "UPDATE inngest_rust_event_delivery_migrations SET checksum=$1 WHERE version=2",
        )
        .bind(version_two_checksum)
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query("DELETE FROM inngest_rust_event_delivery_migrations WHERE version=1")
            .execute(&pool)
            .await
            .unwrap();
        let error = PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap_err();
        assert!(
            error.contains("version gap"),
            "a missing migration ledger version must fail closed: {error}"
        );
        sqlx::query(
            "INSERT INTO inngest_rust_event_delivery_migrations(version, checksum)
             VALUES (1, $1)",
        )
        .bind(version_one_checksum)
        .execute(&pool)
        .await
        .unwrap();
        PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn postgres_generated_event_delivery_preserves_exact_timestamp_boundaries() {
        let Some(uri) = env::var("RUST_EVENT_DELIVERY_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL generated event delivery; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        let server_version: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(
            (170_000..180_000).contains(&server_version),
            "requires PostgreSQL 17, got {server_version}"
        );
        migrate(&pool).await;

        for timestamp_ms in [0, 1, 9_007_199_254_740_928, MAX_EXACT_MS - 1, MAX_EXACT_MS] {
            let terminal = generated_event_delivery_terminal_fixture(&pool).await;
            let parent = crate::postgres_terminal_store::load_generated_event_parent(
                &mut pool.acquire().await.unwrap(),
                &terminal,
            )
            .await
            .unwrap();
            let mut intents = derive_intents(&terminal, &parent).unwrap();
            set_intent_timestamps(&mut intents, timestamp_ms, timestamp_ms);

            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            assert_eq!(
                enqueue_intents_in_savepoint(&mut transaction, &intents)
                    .await
                    .unwrap(),
                EnqueueOutcome::Inserted,
                "timestamp {timestamp_ms} must insert exactly"
            );
            let persisted: Vec<(i64, i64)> = sqlx::query_as(
                "SELECT (EXTRACT(EPOCH FROM e.received_at) * 1000000)::bigint,
                        (EXTRACT(EPOCH FROM e.event_ts) * 1000000)::bigint
                 FROM events e
                 JOIN native_generated_event_deliveries d ON d.event_row_id=e.rust_row_id
                 WHERE d.parent_run_id=$1 ORDER BY d.generated_index",
            )
            .bind(parent.parent_run_id.as_slice())
            .fetch_all(&mut *transaction)
            .await
            .unwrap();
            assert_eq!(persisted.len(), intents.len());
            let expected_us = exact_millis_as_micros(timestamp_ms).unwrap();
            assert!(persisted.iter().all(|(received_at_us, event_ts_us)| {
                *received_at_us == expected_us && *event_ts_us == expected_us
            }));
            transaction.commit().await.unwrap();
            drop(connection);

            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            assert_eq!(
                enqueue_intents_in_savepoint(&mut transaction, &intents)
                    .await
                    .unwrap(),
                EnqueueOutcome::Replayed,
                "timestamp {timestamp_ms} must replay exactly"
            );
            transaction.commit().await.unwrap();
        }

        let terminal = generated_event_delivery_terminal_fixture(&pool).await;
        let parent = crate::postgres_terminal_store::load_generated_event_parent(
            &mut pool.acquire().await.unwrap(),
            &terminal,
        )
        .await
        .unwrap();
        let mut intents = derive_intents(&terminal, &parent).unwrap();
        set_intent_timestamps(&mut intents, MAX_EXACT_MS + 1, MAX_EXACT_MS + 1);
        let internal_ids = intents
            .iter()
            .map(|intent| intent.event_internal_id.to_vec())
            .collect::<Vec<_>>();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            enqueue_intents_in_savepoint(&mut transaction, &intents).await,
            Err(GeneratedEventDeliveryError::Invalid(_))
        ));
        let inserted_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events WHERE internal_id = ANY($1)")
                .bind(&internal_ids)
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_eq!(inserted_count, 0, "out-of-range timestamps must roll back");
        transaction.commit().await.unwrap();
        drop(connection);
        pool.close().await;
    }

    #[tokio::test]
    async fn postgres_generated_event_delivery_is_complete_ordered_and_replay_safe() {
        let Some(uri) = env::var("RUST_EVENT_DELIVERY_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL generated event delivery; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        let server_version: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(
            (170_000..180_000).contains(&server_version),
            "requires PostgreSQL 17, got {server_version}"
        );
        migrate(&pool).await;

        let terminal = generated_event_delivery_terminal_fixture(&pool).await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                &mut transaction,
                &terminal
            )
            .await
            .unwrap(),
            EnqueueOutcome::Inserted
        );
        transaction.commit().await.unwrap();
        drop(connection);

        let expected = terminal
            .payload()
            .all_generated_events()
            .enumerate()
            .map(|(index, generated)| {
                let event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
                (index as i32, generated, event)
            })
            .collect::<Vec<_>>();
        let parent = crate::postgres_terminal_store::load_generated_event_parent(
            &mut pool.acquire().await.unwrap(),
            &terminal,
        )
        .await
        .unwrap();
        let receipts: Vec<(i32, Vec<u8>, String, i64, String, String)> = sqlx::query_as(
            "SELECT generated_index, event_internal_id, event_external_id, event_ts_ms,
                    delivery_payload, delivery_sha256
             FROM native_generated_event_deliveries
             WHERE parent_run_id=$1 ORDER BY generated_index",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(receipts.len(), expected.len());
        for ((index, generated, event), receipt) in expected.iter().zip(receipts) {
            assert_eq!(receipt.0, *index);
            assert_eq!(
                receipt.1,
                ulid::Ulid::from_string(&generated.internal_id)
                    .unwrap()
                    .to_bytes()
            );
            assert_eq!(receipt.2, generated.external_id);
            assert_eq!(receipt.3, event.ts);
            assert_eq!(receipt.4, generated.delivery_event_json);
            assert_eq!(
                receipt.5,
                hex_digest(generated.delivery_event_json.as_bytes())
            );
        }

        let event_rows: Vec<StoredEventRow> = sqlx::query_as(
            "SELECT e.internal_id, e.account_id::text, e.workspace_id::text,
                        (EXTRACT(EPOCH FROM e.received_at)*1000000)::bigint,
                        e.event_id, e.event_name, e.event_data, e.event_user, e.event_v,
                        (EXTRACT(EPOCH FROM e.event_ts)*1000000)::bigint
                 FROM events e
                 JOIN native_generated_event_deliveries d ON d.event_row_id=e.rust_row_id
                 WHERE d.parent_run_id=$1 ORDER BY d.generated_index",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(event_rows.len(), expected.len());
        for ((_, generated, event), row) in expected.iter().zip(event_rows) {
            assert_eq!(
                row.0,
                ulid::Ulid::from_string(&generated.internal_id)
                    .unwrap()
                    .to_bytes()
            );
            assert_eq!(row.1.as_deref(), Some(parent.account_id.as_str()));
            assert_eq!(row.2.as_deref(), Some(parent.workspace_id.as_str()));
            assert_eq!(
                row.3,
                exact_millis_as_micros(terminal.payload().finished_at_ms).unwrap()
            );
            assert_eq!(row.4, generated.external_id);
            assert_eq!(row.5, event.name);
            assert_eq!(row.6, generated.sql_data_json);
            assert_eq!(row.7, generated.sql_user_json);
            assert_eq!(row.8, None);
            assert_eq!(row.9, exact_millis_as_micros(event.ts).unwrap());
        }

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                &mut transaction,
                &terminal
            )
            .await
            .unwrap(),
            EnqueueOutcome::Replayed
        );
        transaction.commit().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        sqlx::query("ALTER TABLE native_generated_event_deliveries DISABLE TRIGGER native_generated_event_delivery_immutable")
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query(
            "DELETE FROM native_generated_event_deliveries
             WHERE parent_run_id=$1 AND generated_index=1",
        )
        .bind(parent.parent_run_id.as_slice())
        .execute(&mut *transaction)
        .await
        .unwrap();
        assert!(matches!(
            PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                &mut transaction,
                &terminal
            )
            .await,
            Err(GeneratedEventDeliveryError::ReplayMismatch)
        ));
        transaction.rollback().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        sqlx::query("ALTER TABLE native_generated_event_deliveries DISABLE TRIGGER native_generated_event_delivery_immutable")
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_generated_event_deliveries SET terminal_sha256=$1
             WHERE parent_run_id=$2 AND generated_index=0",
        )
        .bind("b".repeat(64))
        .bind(parent.parent_run_id.as_slice())
        .execute(&mut *transaction)
        .await
        .unwrap();
        assert!(matches!(
            PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                &mut transaction,
                &terminal
            )
            .await,
            Err(GeneratedEventDeliveryError::ReplayMismatch)
        ));
        transaction.rollback().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(
            sqlx::query(
                "UPDATE native_generated_event_deliveries SET terminal_sha256=$1
                 WHERE parent_run_id=$2 AND generated_index=0",
            )
            .bind("c".repeat(64))
            .bind(parent.parent_run_id.as_slice())
            .execute(&mut *transaction)
            .await
            .is_err(),
            "delivery receipts must be immutable"
        );
        transaction.rollback().await.unwrap();
        drop(connection);

        pool.close().await;
    }

    #[tokio::test]
    async fn postgres_generated_event_delivery_rejects_wrong_parent_and_tenant() {
        let Some(uri) = env::var("RUST_EVENT_DELIVERY_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL generated event delivery; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        migrate(&pool).await;
        let terminal = generated_event_delivery_terminal_fixture(&pool).await;
        let parent = crate::postgres_terminal_store::load_generated_event_parent(
            &mut pool.acquire().await.unwrap(),
            &terminal,
        )
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        sqlx::query("ALTER TABLE native_run_owners DISABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        let run_id = ulid::Ulid::from_bytes(parent.parent_run_id).to_string();
        sqlx::query("UPDATE native_run_owners SET owner='legacy' WHERE run_id=$1")
            .bind(&run_id)
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE native_run_owners ENABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        assert!(matches!(
            PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                &mut transaction,
                &terminal
            )
            .await,
            Err(GeneratedEventDeliveryError::ParentValidation(_))
        ));
        transaction.rollback().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        sqlx::query("ALTER TABLE native_outbox DISABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET account_id=$1 WHERE id=$2")
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(parent.parent_outbox_id)
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE native_outbox ENABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        assert!(matches!(
            PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                &mut transaction,
                &terminal
            )
            .await,
            Err(GeneratedEventDeliveryError::ParentValidation(_))
        ));
        transaction.rollback().await.unwrap();
        drop(connection);
        pool.close().await;
    }

    #[tokio::test]
    async fn postgres_generated_event_delivery_rolls_back_the_whole_set_on_late_failure() {
        let Some(uri) = env::var("RUST_EVENT_DELIVERY_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL generated event delivery; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        migrate(&pool).await;
        let terminal = generated_event_delivery_terminal_fixture(&pool).await;
        let parent = crate::postgres_terminal_store::load_generated_event_parent(
            &mut pool.acquire().await.unwrap(),
            &terminal,
        )
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        sqlx::raw_sql(
            "CREATE FUNCTION native_generated_event_delivery_test_fail_second()
             RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF NEW.generated_index = 1 THEN
                     RAISE EXCEPTION 'test rejection of second generated delivery';
                 END IF;
                 RETURN NEW;
             END;
             $$;
             CREATE TRIGGER native_generated_event_delivery_test_fail_second
                 BEFORE INSERT ON native_generated_event_deliveries
                 FOR EACH ROW EXECUTE FUNCTION native_generated_event_delivery_test_fail_second();",
        )
        .execute(&mut *transaction)
        .await
        .unwrap();
        assert!(matches!(
            PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                &mut transaction,
                &terminal
            )
            .await,
            Err(GeneratedEventDeliveryError::Sql(_))
        ));
        let delivery_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        let generated_ids = terminal
            .payload()
            .all_generated_events()
            .map(|event| {
                ulid::Ulid::from_string(&event.internal_id)
                    .unwrap()
                    .to_bytes()
            })
            .collect::<Vec<_>>();
        let event_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events WHERE internal_id = ANY($1)")
                .bind(&generated_ids)
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_eq!(
            delivery_count, 0,
            "savepoint must roll back earlier intents"
        );
        assert_eq!(
            event_count, 0,
            "savepoint must roll back all inserted event rows"
        );
        transaction.rollback().await.unwrap();
        drop(connection);
        pool.close().await;
    }

    #[tokio::test]
    async fn postgres_generated_event_delivery_concurrent_duplicate_enqueue_is_single_set() {
        let Some(uri) = env::var("RUST_EVENT_DELIVERY_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL generated event delivery; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        migrate(&pool).await;
        let terminal = generated_event_delivery_terminal_fixture(&pool).await;
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));

        let first = {
            let pool = pool.clone();
            let terminal = terminal.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                let mut connection = pool.acquire().await.unwrap();
                let mut transaction = connection.begin().await.unwrap();
                barrier.wait().await;
                let outcome = PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                    &mut transaction,
                    &terminal,
                )
                .await
                .unwrap();
                transaction.commit().await.unwrap();
                outcome
            })
        };
        let second = {
            let pool = pool.clone();
            let terminal = terminal.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                let mut connection = pool.acquire().await.unwrap();
                let mut transaction = connection.begin().await.unwrap();
                barrier.wait().await;
                let outcome = PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(
                    &mut transaction,
                    &terminal,
                )
                .await
                .unwrap();
                transaction.commit().await.unwrap();
                outcome
            })
        };

        let outcomes = [first.await.unwrap(), second.await.unwrap()];
        assert!(
            outcomes.contains(&EnqueueOutcome::Inserted),
            "one racing enqueue must insert the set"
        );
        assert!(
            outcomes.contains(&EnqueueOutcome::Replayed),
            "the concurrent duplicate must replay the complete set"
        );
        let parent = crate::postgres_terminal_store::load_generated_event_parent(
            &mut pool.acquire().await.unwrap(),
            &terminal,
        )
        .await
        .unwrap();
        let receipt_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(parent.parent_run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            receipt_count,
            terminal.payload().all_generated_events().count() as i64
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn postgres_generated_event_delivery_migration_rejects_schema_drift_with_ledger() {
        let Some(uri) = env::var("RUST_EVENT_DELIVERY_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL generated event delivery; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        migrate(&pool).await;

        sqlx::query(
            "ALTER TABLE native_generated_event_deliveries
             DROP CONSTRAINT native_generated_event_deliveries_event_internal_id_key",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap_err();
        assert!(
            error.contains("schema does not match"),
            "event identity constraint drift must be rejected: {error}"
        );
        let ledger_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM inngest_rust_event_delivery_migrations WHERE version=1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(ledger_count, 1);
        sqlx::query(
            "ALTER TABLE native_generated_event_deliveries
             ADD CONSTRAINT native_generated_event_deliveries_event_internal_id_key
             UNIQUE (event_internal_id)",
        )
        .execute(&pool)
        .await
        .unwrap();
        PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap();

        sqlx::query(
            "ALTER TABLE native_generated_event_deliveries
             DROP CONSTRAINT native_generated_event_deliveries_payload_identity_check",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap_err();
        assert!(
            error.contains("schema does not match"),
            "payload identity constraint drift must be rejected: {error}"
        );
        let ledger_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM inngest_rust_event_delivery_migrations WHERE version=1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(ledger_count, 1);
        sqlx::query(
            "ALTER TABLE native_generated_event_deliveries
             ADD CONSTRAINT native_generated_event_deliveries_payload_identity_check
             CHECK (jsonb_typeof(delivery_payload::jsonb) = 'object'
                    AND COALESCE(delivery_payload::jsonb ->> 'id', '') = event_external_id)",
        )
        .execute(&pool)
        .await
        .unwrap();
        PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap();

        for (constraint, valid_expression, weakened_expression) in [
            (
                "native_generated_event_deliveries_terminal_finished_at_ms_check",
                "terminal_finished_at_ms BETWEEN 0 AND 9007199254740991",
                "terminal_finished_at_ms BETWEEN 0 AND 9007199254740992",
            ),
            (
                "native_generated_event_deliveries_event_ts_ms_check",
                "event_ts_ms BETWEEN 0 AND 9007199254740991",
                "event_ts_ms BETWEEN 0 AND 9007199254740992",
            ),
        ] {
            assert_timestamp_constraint_drift_rejected(&pool, constraint, valid_expression, None)
                .await;
            assert_timestamp_constraint_drift_rejected(
                &pool,
                constraint,
                valid_expression,
                Some((valid_expression, true)),
            )
            .await;
            assert_timestamp_constraint_drift_rejected(
                &pool,
                constraint,
                valid_expression,
                Some((weakened_expression, false)),
            )
            .await;
        }
        pool.close().await;
    }
}
