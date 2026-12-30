//! PostgreSQL adapter for transaction-scoped event and scheduled-run writes.
//!
//! This extension is additive over the Go PostgreSQL schema. It is exercised
//! by contract tests but is not selected by service startup yet.

use sha2::{Digest, Sha256};
use sqlx::{
    Row,
    postgres::{PgConnection, PgPool},
};

use crate::event_run_store::{
    EventBatchRow, EventRow, EventRunRepositoryError, EventRunSchedulingRepository,
    FunctionEventReservation, ScheduledRunRow,
};
#[cfg(test)]
use crate::internal_child::PreparedVersionedInternalChild;
#[cfg(test)]
use native_step_state::terminal::{InternalSourceVersionedV2, TerminalProvenanceWire};

type EventRunColumnRow = (String, String, String, Option<i32>, String, String);
type EventRunIndexRow = (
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
type EventRunFunctionRow = (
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

const MIGRATION_VERSION: i64 = 1;
const MIGRATION_SQL: &str =
    include_str!("../postgres_migrations/000002_event_run_scheduling_repository.sql");
const GO_POSTGRES_MIGRATION_VERSION: i64 = 10;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PostgresEventRunRepository;

impl EventRunSchedulingRepository for PostgresEventRunRepository {
    type Connection = PgConnection;

    async fn insert_event(
        &self,
        connection: &mut Self::Connection,
        row: &EventRow,
    ) -> Result<i64, EventRunRepositoryError> {
        sqlx::query_scalar(
            "INSERT INTO events
             (internal_id, received_at, event_id, event_name, event_data, event_user, event_v, event_ts)
             VALUES ($1, TIMESTAMP 'epoch' + ($2::double precision * INTERVAL '1 millisecond'),
                     $3, $4, $5, $6, $7,
                     TIMESTAMP 'epoch' + ($8::double precision * INTERVAL '1 millisecond'))
             RETURNING rust_row_id",
        )
        .bind(row.internal_id.as_slice())
        .bind(row.received_at_ms)
        .bind(&row.event_id)
        .bind(&row.event_name)
        .bind(&row.event_data)
        .bind(&row.event_user)
        .bind(&row.event_v)
        .bind(row.event_ts_ms)
        .fetch_one(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("insert accepted event", error))
    }

    async fn prune_expired_function_events(
        &self,
        connection: &mut Self::Connection,
        now_ms: i64,
    ) -> Result<(), EventRunRepositoryError> {
        sqlx::query(
            "WITH expired AS (
                 SELECT ctid FROM native_function_event_dedupe
                 WHERE expires_at_ms < $1 ORDER BY expires_at_ms LIMIT 256
             )
             DELETE FROM native_function_event_dedupe
             WHERE ctid IN (SELECT ctid FROM expired)",
        )
        .bind(now_ms)
        .execute(&mut *connection)
        .await
        .map_err(|error| {
            EventRunRepositoryError::sql("prune function event reservations", error)
        })?;
        Ok(())
    }

    async fn reserve_function_event(
        &self,
        connection: &mut Self::Connection,
        reservation: &FunctionEventReservation,
    ) -> Result<bool, EventRunRepositoryError> {
        let result = sqlx::query(
            "INSERT INTO native_function_event_dedupe
             (account_id, workspace_id, function_id, event_id, run_id, created_at_ms, expires_at_ms)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (account_id, workspace_id, function_id, event_id) DO UPDATE SET
               run_id = EXCLUDED.run_id,
               created_at_ms = EXCLUDED.created_at_ms,
               expires_at_ms = EXCLUDED.expires_at_ms
             WHERE native_function_event_dedupe.expires_at_ms < EXCLUDED.created_at_ms",
        )
        .bind(&reservation.account_id)
        .bind(&reservation.workspace_id)
        .bind(&reservation.function_id)
        .bind(&reservation.event_id)
        .bind(reservation.run_id.as_slice())
        .bind(reservation.created_at_ms)
        .bind(reservation.expires_at_ms)
        .execute(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("reserve function event", error))?;
        Ok(result.rows_affected() == 1)
    }

    async fn release_function_event(
        &self,
        connection: &mut Self::Connection,
        account_id: &str,
        workspace_id: &str,
        function_id: &str,
        event_id: &str,
    ) -> Result<(), EventRunRepositoryError> {
        sqlx::query(
            "DELETE FROM native_function_event_dedupe
             WHERE account_id = $1 AND workspace_id = $2 AND function_id = $3 AND event_id = $4",
        )
        .bind(account_id)
        .bind(workspace_id)
        .bind(function_id)
        .bind(event_id)
        .execute(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("release function event", error))?;
        Ok(())
    }

    async fn persist_scheduled_run(
        &self,
        connection: &mut Self::Connection,
        run: &ScheduledRunRow,
    ) -> Result<(), EventRunRepositoryError> {
        crate::event_run_store::validate_scheduled_run(run)?;
        persist_postgres_run(connection, run).await
    }
}

async fn persist_postgres_run(
    connection: &mut PgConnection,
    run: &ScheduledRunRow,
) -> Result<(), EventRunRepositoryError> {
    let workspace_id = uuid::Uuid::parse_str(&run.workspace_id)
        .map_err(|_| EventRunRepositoryError::InvalidSource("workspace ID is not a UUID"))?;
    sqlx::query(
        "INSERT INTO function_runs
         (run_id, function_id, function_version, trigger_type, event_id, batch_id, original_run_id, workspace_id, cron)
         VALUES ($1, $2, $3, 'event', $4, $5, $6, $7, $8)",
    )
    .bind(run.run_id.as_slice())
    .bind(&run.function_id)
    .bind(run.function_version)
    .bind(run.event_internal_id.as_slice())
    .bind(run.batch_id.map(|id| id.to_vec()))
    .bind(run.original_run_id.map(|id| id.to_vec()))
    .bind(workspace_id)
    .bind(&run.cron)
    .execute(&mut *connection)
    .await
    .map_err(|error| EventRunRepositoryError::sql("insert scheduled function run", error))?;

    if let Some(batch) = &run.batch {
        persist_postgres_batch(connection, batch).await?;
    }

    sqlx::query(
        "INSERT INTO native_run_status (run_id, function_id, event_internal_id, status)
         VALUES ($1, $2, $3, 'queued')",
    )
    .bind(run.run_id.as_slice())
    .bind(&run.function_id)
    .bind(run.event_internal_id.as_slice())
    .execute(&mut *connection)
    .await
    .map_err(|error| EventRunRepositoryError::sql("insert native run status", error))?;

    let run_id = ulid::Ulid::from_bytes(run.run_id).to_string();
    let outbox_id: i64 = sqlx::query_scalar(
        "INSERT INTO native_outbox
         (account_id, workspace_id, dedupe_key, kind, payload,
          prepared_payload, prepared_sha256, available_at)
         VALUES ($1, $2, $3, 'schedule_run', $4, $5, $6,
                 TIMESTAMP 'epoch' + ($7::double precision * INTERVAL '1 millisecond'))
         RETURNING id",
    )
    .bind(&run.account_id)
    .bind(&run.workspace_id)
    .bind(format!("schedule:{run_id}"))
    .bind(&run.source_payload)
    .bind(&run.prepared_payload)
    .bind(&run.prepared_sha256)
    .bind(run.available_at_ms)
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| EventRunRepositoryError::sql("insert native schedule source", error))?;

    let owner = sqlx::query("SELECT run_id, owner FROM native_run_owners WHERE outbox_id = $1")
        .bind(outbox_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("verify schedule source owner", error))?;
    if !owner.is_some_and(|row| {
        row.try_get::<String, _>("run_id").ok().as_deref() == Some(run_id.as_str())
            && row.try_get::<String, _>("owner").ok().as_deref() == Some("legacy")
    }) {
        return Err(EventRunRepositoryError::InvalidSource(
            "schedule outbox owner is missing or mismatched",
        ));
    }
    Ok(())
}

/// Test-only PostgreSQL writer for an already prepared versioned internal child.
/// Production intake remains on the existing V1/V4 validation path.
#[cfg(test)]
pub(crate) async fn persist_postgres_versioned_child_for_test(
    connection: &mut PgConnection,
    source: &InternalSourceVersionedV2,
    prepared: &PreparedVersionedInternalChild,
    available_at_ms: i64,
) -> Result<(), EventRunRepositoryError> {
    let source_bytes = source.to_bytes().map_err(|_| {
        EventRunRepositoryError::InvalidSource("versioned child source does not validate")
    })?;
    if source.v != 2 || !matches!(&source.provenance, TerminalProvenanceWire::V2(_)) {
        return Err(EventRunRepositoryError::InvalidSource(
            "versioned child source requires outer V2 and terminal provenance V2",
        ));
    }
    let source_payload = std::str::from_utf8(&source_bytes).map_err(|_| {
        EventRunRepositoryError::InvalidSource("versioned child source is not UTF-8")
    })?;
    if prepared.source_payload() != source_payload
        || prepared.source_sha256() != format!("{:x}", Sha256::digest(&source_bytes))
    {
        return Err(EventRunRepositoryError::InvalidSource(
            "prepared child does not retain exact source bytes",
        ));
    }
    let versioned = native_step_state::schedule::VersionedScheduleSource::from_bytes(&source_bytes)
        .map_err(|_| {
            EventRunRepositoryError::InvalidSource("versioned child source is not canonical")
        })?;
    let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared.witness().as_bytes(),
        prepared.witness().digest(),
    )
    .map_err(|_| {
        EventRunRepositoryError::InvalidSource("versioned child witness does not validate")
    })?;
    let run_id = ulid::Ulid::from_string(&source.identity.run_id).map_err(|_| {
        EventRunRepositoryError::InvalidSource("versioned child run ID is not a ULID")
    })?;
    let event_id = ulid::Ulid::from_string(&source.internal_event_id).map_err(|_| {
        EventRunRepositoryError::InvalidSource("versioned child event ID is not a ULID")
    })?;
    if versioned.to_bytes().map_err(|_| {
        EventRunRepositoryError::InvalidSource("versioned child source cannot be serialized")
    })? != source_bytes
        || versioned.identity().run_id != source.identity.run_id
        || versioned.identity().function_id != source.identity.function_id
        || versioned.identity().app_id != source.identity.app_id
        || versioned.identity().account_id != source.identity.account_id
        || versioned.identity().env_id != source.identity.env_id
        || versioned.internal_event_id() != source.internal_event_id
        || versioned.function().version != source.function.version
        || witness.source_digest()
            != versioned.source_digest().map_err(|_| {
                EventRunRepositoryError::InvalidSource("versioned child source digest is invalid")
            })?
        || witness.run_id() != source.identity.run_id
    {
        return Err(EventRunRepositoryError::InvalidSource(
            "versioned child witness does not bind exact source identity",
        ));
    }

    let run = ScheduledRunRow {
        account_id: source.identity.account_id.clone(),
        workspace_id: source.identity.env_id.clone(),
        app_id: source.identity.app_id.clone(),
        function_id: source.identity.function_id.clone(),
        function_version: i64::from(source.function.version),
        run_id: run_id.to_bytes(),
        event_internal_id: event_id.to_bytes(),
        batch_id: None,
        original_run_id: None,
        cron: None,
        available_at_ms,
        source_payload: source_payload.to_owned(),
        prepared_payload: Some(
            std::str::from_utf8(witness.as_bytes())
                .map_err(|_| {
                    EventRunRepositoryError::InvalidSource("versioned child witness is not UTF-8")
                })?
                .to_owned(),
        ),
        prepared_sha256: Some(witness.digest().to_owned()),
        batch: None,
    };
    persist_postgres_run(connection, &run).await
}

async fn persist_postgres_batch(
    connection: &mut PgConnection,
    batch: &EventBatchRow,
) -> Result<(), EventRunRepositoryError> {
    let account_id = uuid::Uuid::parse_str(&batch.account_id)
        .map_err(|_| EventRunRepositoryError::InvalidSource("batch account ID is not a UUID"))?;
    let workspace_id = uuid::Uuid::parse_str(&batch.workspace_id)
        .map_err(|_| EventRunRepositoryError::InvalidSource("batch workspace ID is not a UUID"))?;
    let app_id = uuid::Uuid::parse_str(&batch.app_id)
        .map_err(|_| EventRunRepositoryError::InvalidSource("batch app ID is not a UUID"))?;
    let function_id = uuid::Uuid::parse_str(&batch.function_id)
        .map_err(|_| EventRunRepositoryError::InvalidSource("batch function ID is not a UUID"))?;
    let inserted = sqlx::query(
        "INSERT INTO event_batches
         (id, account_id, workspace_id, app_id, workflow_id, run_id,
          started_at, executed_at, event_ids)
         VALUES ($1, $2, $3, $4, $5, $6,
                 TIMESTAMP 'epoch' + ($7::double precision * INTERVAL '1 millisecond'),
                 TIMESTAMP 'epoch' + ($8::double precision * INTERVAL '1 millisecond'), $9)
         ON CONFLICT(id) DO NOTHING",
    )
    .bind(&batch.id)
    .bind(account_id)
    .bind(workspace_id)
    .bind(app_id)
    .bind(function_id)
    .bind(&batch.run_id)
    .bind(batch.started_at_ms)
    .bind(batch.executed_at_ms)
    .bind(&batch.event_ids)
    .execute(&mut *connection)
    .await
    .map_err(|error| EventRunRepositoryError::sql("insert event batch association", error))?;
    if inserted.rows_affected() == 1 {
        return Ok(());
    }
    let existing = sqlx::query(
        "SELECT account_id::text AS account_id, workspace_id::text AS workspace_id,
                app_id::text AS app_id, workflow_id::text AS function_id,
                run_id, event_ids
         FROM event_batches WHERE id = $1",
    )
    .bind(&batch.id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| EventRunRepositoryError::sql("read existing event batch", error))?;
    let matches = existing.is_some_and(|row| {
        row.try_get::<String, _>("account_id").ok().as_deref() == Some(batch.account_id.as_str())
            && row.try_get::<String, _>("workspace_id").ok().as_deref()
                == Some(batch.workspace_id.as_str())
            && row.try_get::<String, _>("app_id").ok().as_deref() == Some(batch.app_id.as_str())
            && row.try_get::<String, _>("function_id").ok().as_deref()
                == Some(batch.function_id.as_str())
            && row.try_get::<String, _>("run_id").ok().as_deref() == Some(batch.run_id.as_str())
            && row.try_get::<Vec<u8>, _>("event_ids").ok().as_deref()
                == Some(batch.event_ids.as_slice())
    });
    if !matches {
        return Err(EventRunRepositoryError::InvalidSource(
            "batch ID belongs to a different association",
        ));
    }
    Ok(())
}

/// Applies the checksummed additive extension to a Go-created PostgreSQL
/// schema. This is intentionally not called by service startup until every
/// persistence and native-authority repository has a PostgreSQL adapter.
pub(crate) async fn migrate(pool: &PgPool) -> Result<(), String> {
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| format!("could not begin PostgreSQL event/run migration: {error}"))?;
    sqlx::query("SELECT pg_advisory_xact_lock(1229866567, 1163156818)")
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| format!("could not lock PostgreSQL event/run migration: {error}"))?;

    let go_schema: bool = sqlx::query_scalar(
        "SELECT to_regclass('goose_db_version') IS NOT NULL
             AND to_regclass('events') IS NOT NULL
             AND to_regclass('function_runs') IS NOT NULL
             AND to_regclass('event_batches') IS NOT NULL",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| format!("could not inspect Go PostgreSQL event/run schema: {error}"))?;
    if !go_schema {
        return Err("Go PostgreSQL migrations must run before Rust event/run migration".to_owned());
    }
    let latest_go_migration: Option<(i64, bool)> = sqlx::query_as(
        "SELECT version_id, is_applied FROM goose_db_version ORDER BY id DESC LIMIT 1",
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| format!("could not read Go PostgreSQL migration ledger: {error}"))?;
    if latest_go_migration
        .is_none_or(|(version, applied)| version < GO_POSTGRES_MIGRATION_VERSION || !applied)
    {
        return Err(format!(
            "Go PostgreSQL schema must be migrated through version {GO_POSTGRES_MIGRATION_VERSION}"
        ));
    }

    let ledger_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('inngest_rust_event_run_migrations') IS NOT NULL")
            .fetch_one(&mut *transaction)
            .await
            .map_err(|error| {
                format!("could not inspect Rust event/run migration ledger: {error}")
            })?;
    if !ledger_exists {
        if has_extension_artifacts(&mut transaction).await? {
            return Err(
                "unversioned Rust event/run extension exists; refusing to adopt it".to_owned(),
            );
        }
        sqlx::raw_sql(
            "CREATE TABLE inngest_rust_event_run_migrations (
                version BIGINT PRIMARY KEY,
                checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
        )
        .execute(&mut *transaction)
        .await
        .map_err(|error| format!("could not create Rust event/run migration ledger: {error}"))?;
    }

    let migrations: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT version, checksum FROM inngest_rust_event_run_migrations ORDER BY version",
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| format!("could not read Rust event/run migration ledger: {error}"))?;
    if migrations
        .iter()
        .any(|(version, _)| *version > MIGRATION_VERSION)
    {
        return Err("Rust event/run schema is newer than this binary".to_owned());
    }
    if migrations
        .iter()
        .any(|(version, _)| *version != MIGRATION_VERSION)
    {
        return Err("Rust event/run migration ledger has a version gap".to_owned());
    }
    let checksum = Sha256::digest(MIGRATION_SQL.as_bytes()).to_vec();
    match migrations.as_slice() {
        [] => {
            sqlx::raw_sql(sqlx::AssertSqlSafe(MIGRATION_SQL))
                .execute(&mut *transaction)
                .await
                .map_err(|error| format!("Rust PostgreSQL event/run migration failed: {error}"))?;
            sqlx::query(
                "INSERT INTO inngest_rust_event_run_migrations(version, checksum)
                 VALUES ($1, $2)",
            )
            .bind(MIGRATION_VERSION)
            .bind(checksum)
            .execute(&mut *transaction)
            .await
            .map_err(|error| {
                format!("could not record Rust PostgreSQL event/run migration: {error}")
            })?;
        }
        [(version, stored_checksum)]
            if *version == MIGRATION_VERSION && *stored_checksum == checksum => {}
        [(version, _)] if *version == MIGRATION_VERSION => {
            return Err("Rust PostgreSQL event/run migration checksum changed".to_owned());
        }
        _ => return Err("Rust event/run migration ledger is incomplete".to_owned()),
    }
    validate_schema(&mut transaction).await?;
    transaction
        .commit()
        .await
        .map_err(|error| format!("could not commit Rust PostgreSQL event/run migration: {error}"))
}

async fn has_extension_artifacts(connection: &mut PgConnection) -> Result<bool, String> {
    sqlx::query_scalar(
        "SELECT to_regclass('native_outbox') IS NOT NULL
             OR to_regclass('native_run_status') IS NOT NULL
             OR to_regclass('native_run_owners') IS NOT NULL
             OR to_regclass('native_function_event_dedupe') IS NOT NULL
             OR EXISTS (SELECT 1 FROM information_schema.columns
                        WHERE table_schema = current_schema()
                          AND ((table_name IN ('events', 'function_runs')
                                AND column_name = 'rust_row_id')
                            OR (table_name = 'function_runs'
                                AND column_name = 'workspace_id'))) ",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not inspect Rust event/run extension: {error}"))
}

async fn validate_schema(connection: &mut PgConnection) -> Result<(), String> {
    let columns: Vec<EventRunColumnRow> = sqlx::query_as(
        "SELECT table_name, column_name, data_type, character_maximum_length,
                is_nullable, is_identity
         FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND (table_name IN ('native_run_status', 'native_outbox', 'native_run_owners',
                               'native_function_event_dedupe')
                OR (table_name = 'function_runs' AND column_name = 'workspace_id')
                OR (table_name IN ('events', 'function_runs') AND column_name = 'rust_row_id'))
         ORDER BY table_name, column_name",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate native event/run columns: {error}"))?;
    let identity_modes: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT table_name, column_name, identity_generation
         FROM information_schema.columns
         WHERE table_schema = current_schema() AND is_identity = 'YES'
           AND ((table_name IN ('events', 'function_runs') AND column_name = 'rust_row_id')
             OR (table_name = 'native_outbox' AND column_name = 'id'))
         ORDER BY table_name, column_name",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate native event/run identity modes: {error}"))?;
    let defaults: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT table_name, column_name, column_default
         FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND ((table_name = 'native_run_status'
                 AND column_name IN ('created_at', 'updated_at'))
             OR (table_name = 'native_outbox'
                 AND column_name IN ('available_at', 'attempts', 'had_unknown')))
         ORDER BY table_name, column_name",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate native event/run defaults: {error}"))?;
    let constraints: Vec<(String, String, String, bool, bool, bool)> = sqlx::query_as(
        "SELECT conname, contype::text, pg_get_constraintdef(oid),
                condeferrable, condeferred, convalidated
         FROM pg_constraint
         WHERE conrelid IN (to_regclass('native_run_status'), to_regclass('native_outbox'),
                            to_regclass('native_run_owners'),
                            to_regclass('native_function_event_dedupe'))
           AND connamespace = current_schema()::regnamespace
         ORDER BY conrelid::regclass::text, conname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate native event/run constraints: {error}"))?;
    let indexes: Vec<EventRunIndexRow> = sqlx::query_as(
        "SELECT index_class.relname, table_class.relname, access_method.amname,
                    index_info.indisunique, index_info.indisvalid, index_info.indisready,
                    index_info.indnkeyatts, index_info.indnatts,
                    ARRAY(SELECT pg_get_indexdef(index_info.indexrelid, key.position, TRUE)
                          FROM generate_series(1, index_info.indnkeyatts::integer) AS key(position)
                          ORDER BY key.position),
                    pg_get_expr(index_info.indpred, index_info.indrelid)
             FROM pg_index AS index_info
             JOIN pg_class AS index_class ON index_class.oid = index_info.indexrelid
             JOIN pg_am AS access_method ON access_method.oid = index_class.relam
             JOIN pg_namespace AS namespace ON namespace.oid = index_class.relnamespace
             JOIN pg_class AS table_class ON table_class.oid = index_info.indrelid
             WHERE namespace.nspname = current_schema()
               AND index_class.relname IN
                   ('events_rust_row_id_unique', 'function_runs_rust_row_id_unique',
                    'function_runs_rust_workspace_run_idx', 'native_outbox_available_idx',
                    'native_outbox_recovery_available_idx',
                    'native_function_event_dedupe_expiry_idx')
             ORDER BY index_class.relname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate event/run indexes: {error}"))?;
    let triggers: Vec<(String, String, String, i16, String)> = sqlx::query_as(
        "SELECT trigger.tgname, relation.relname, trigger.tgenabled::text,
                trigger.tgtype, procedure.proname
         FROM pg_trigger AS trigger
         JOIN pg_class AS relation ON relation.oid = trigger.tgrelid
         JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
         JOIN pg_proc AS procedure ON procedure.oid = trigger.tgfoid
         WHERE namespace.nspname = current_schema() AND NOT trigger.tgisinternal
           AND relation.relname IN ('native_outbox', 'native_run_owners')
         ORDER BY trigger.tgname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate native event/run triggers: {error}"))?;
    let functions: Vec<EventRunFunctionRow> = sqlx::query_as(
        "SELECT procedure.proname, procedure.prosrc, language.lanname,
                pg_get_function_result(procedure.oid), procedure.pronargs,
                procedure.prosecdef, procedure.provolatile::text,
                procedure.proisstrict, procedure.proleakproof,
                procedure.proparallel::text, procedure.proconfig IS NULL
         FROM pg_proc AS procedure
         JOIN pg_namespace AS namespace ON namespace.oid = procedure.pronamespace
         JOIN pg_language AS language ON language.oid = procedure.prolang
         WHERE namespace.nspname = current_schema()
           AND procedure.proname IN ('native_outbox_preserve_source',
                                     'native_run_owner_guard',
                                     'native_schedule_owner_insert')
         ORDER BY procedure.proname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate native event/run trigger functions: {error}"))?;

    if !event_run_columns_match(&columns)
        || !event_run_identity_modes_match(&identity_modes)
        || !event_run_defaults_match(&defaults)
        || !event_run_constraints_match(&constraints)
        || !event_run_indexes_match(&indexes)
        || !event_run_triggers_match(&triggers)
        || !event_run_functions_match(&functions)
    {
        return Err(format!(
            "Rust PostgreSQL event/run schema does not match its migration \
             (columns={}, identity_modes={}, defaults={}, constraints={}, indexes={}, triggers={}, functions={})",
            columns.len(),
            identity_modes.len(),
            defaults.len(),
            constraints.len(),
            indexes.len(),
            triggers.len(),
            functions.len(),
        ));
    }
    Ok(())
}

fn event_run_identity_modes_match(actual: &[(String, String, String)]) -> bool {
    let mut expected = vec![
        ("events", "rust_row_id", "BY DEFAULT"),
        ("function_runs", "rust_row_id", "BY DEFAULT"),
        ("native_outbox", "id", "BY DEFAULT"),
    ]
    .into_iter()
    .map(|(table, column, generation)| (table.to_owned(), column.to_owned(), generation.to_owned()))
    .collect::<Vec<_>>();
    expected.sort();
    let mut actual = actual.to_vec();
    actual.sort();
    expected == actual
}

fn event_run_defaults_match(actual: &[(String, String, String)]) -> bool {
    let mut expected = vec![
        ("native_outbox", "attempts", "0"),
        ("native_outbox", "available_at", "CURRENT_TIMESTAMP"),
        ("native_outbox", "had_unknown", "0"),
        ("native_run_status", "created_at", "CURRENT_TIMESTAMP"),
        ("native_run_status", "updated_at", "CURRENT_TIMESTAMP"),
    ]
    .into_iter()
    .map(|(table, column, default)| (table.to_owned(), column.to_owned(), default.to_owned()))
    .collect::<Vec<_>>();
    expected.sort();
    let mut actual = actual.to_vec();
    actual.sort();
    expected == actual
}

fn event_run_columns_match(actual: &[EventRunColumnRow]) -> bool {
    let mut expected = vec![
        ("events", "rust_row_id", "bigint", None, "NO", "YES"),
        ("function_runs", "rust_row_id", "bigint", None, "NO", "YES"),
        ("function_runs", "workspace_id", "uuid", None, "YES", "NO"),
        (
            "native_function_event_dedupe",
            "account_id",
            "character",
            Some(36),
            "NO",
            "NO",
        ),
        (
            "native_function_event_dedupe",
            "created_at_ms",
            "bigint",
            None,
            "NO",
            "NO",
        ),
        (
            "native_function_event_dedupe",
            "event_id",
            "character varying",
            None,
            "NO",
            "NO",
        ),
        (
            "native_function_event_dedupe",
            "expires_at_ms",
            "bigint",
            None,
            "NO",
            "NO",
        ),
        (
            "native_function_event_dedupe",
            "function_id",
            "character",
            Some(36),
            "NO",
            "NO",
        ),
        (
            "native_function_event_dedupe",
            "run_id",
            "bytea",
            None,
            "NO",
            "NO",
        ),
        (
            "native_function_event_dedupe",
            "workspace_id",
            "character",
            Some(36),
            "NO",
            "NO",
        ),
        (
            "native_outbox",
            "account_id",
            "character",
            Some(36),
            "NO",
            "NO",
        ),
        ("native_outbox", "attempts", "integer", None, "NO", "NO"),
        (
            "native_outbox",
            "available_at",
            "timestamp without time zone",
            None,
            "NO",
            "NO",
        ),
        (
            "native_outbox",
            "claim_token",
            "character varying",
            None,
            "YES",
            "NO",
        ),
        (
            "native_outbox",
            "claim_until",
            "timestamp without time zone",
            None,
            "YES",
            "NO",
        ),
        (
            "native_outbox",
            "claim_until_ms",
            "bigint",
            None,
            "YES",
            "NO",
        ),
        (
            "native_outbox",
            "completed_at",
            "timestamp without time zone",
            None,
            "YES",
            "NO",
        ),
        (
            "native_outbox",
            "dedupe_key",
            "character varying",
            None,
            "NO",
            "NO",
        ),
        ("native_outbox", "had_unknown", "smallint", None, "NO", "NO"),
        ("native_outbox", "id", "bigint", None, "NO", "YES"),
        (
            "native_outbox",
            "kind",
            "character varying",
            None,
            "NO",
            "NO",
        ),
        ("native_outbox", "last_error", "text", None, "YES", "NO"),
        ("native_outbox", "outcome", "text", None, "YES", "NO"),
        ("native_outbox", "payload", "text", None, "NO", "NO"),
        (
            "native_outbox",
            "prepared_payload",
            "text",
            None,
            "YES",
            "NO",
        ),
        (
            "native_outbox",
            "prepared_sha256",
            "text",
            None,
            "YES",
            "NO",
        ),
        ("native_outbox", "recovery_halt", "text", None, "YES", "NO"),
        (
            "native_outbox",
            "workspace_id",
            "character",
            Some(36),
            "NO",
            "NO",
        ),
        ("native_run_owners", "outbox_id", "bigint", None, "NO", "NO"),
        ("native_run_owners", "owner", "text", None, "NO", "NO"),
        ("native_run_owners", "run_id", "text", None, "NO", "NO"),
        (
            "native_run_status",
            "blocked_reason",
            "text",
            None,
            "YES",
            "NO",
        ),
        (
            "native_run_status",
            "created_at",
            "timestamp without time zone",
            None,
            "NO",
            "NO",
        ),
        (
            "native_run_status",
            "event_internal_id",
            "bytea",
            None,
            "NO",
            "NO",
        ),
        (
            "native_run_status",
            "function_id",
            "character",
            Some(36),
            "NO",
            "NO",
        ),
        ("native_run_status", "run_id", "bytea", None, "NO", "NO"),
        (
            "native_run_status",
            "status",
            "character varying",
            None,
            "NO",
            "NO",
        ),
        (
            "native_run_status",
            "updated_at",
            "timestamp without time zone",
            None,
            "NO",
            "NO",
        ),
    ]
    .into_iter()
    .map(|(table, column, data_type, length, nullable, identity)| {
        (
            table.to_owned(),
            column.to_owned(),
            data_type.to_owned(),
            length,
            nullable.to_owned(),
            identity.to_owned(),
        )
    })
    .collect::<Vec<_>>();
    expected.sort();
    let mut actual = actual.to_vec();
    actual.sort();
    expected == actual
}

fn event_run_constraints_match(actual: &[(String, String, String, bool, bool, bool)]) -> bool {
    let expected = [
        (
            "native_function_event_dedupe_check",
            "c",
            "check((expires_at_ms>created_at_ms))",
        ),
        (
            "native_function_event_dedupe_pkey",
            "p",
            "primarykey(account_id,workspace_id,function_id,event_id)",
        ),
        (
            "native_function_event_dedupe_run_id_check",
            "c",
            "check((octet_length(run_id)=16))",
        ),
        ("native_outbox_attempts_check", "c", "check((attempts>=0))"),
        (
            "native_outbox_check",
            "c",
            "check((((prepared_payloadisnull)and(prepared_sha256isnull))or((prepared_payloadisnotnull)and(prepared_sha256~'^[0-9a-f]{64}$'::text))))",
        ),
        (
            "native_outbox_claim_until_ms_check",
            "c",
            "check(((claim_until_msisnull)or(claim_until_ms>=0)))",
        ),
        ("native_outbox_dedupe_key_key", "u", "unique(dedupe_key)"),
        (
            "native_outbox_had_unknown_check",
            "c",
            "check((had_unknown=any(array[0,1])))",
        ),
        (
            "native_outbox_outcome_check",
            "c",
            "check(((outcomeisnull)or(outcome=any(array['applied'::text,'skipped'::text,'blocked'::text]))))",
        ),
        ("native_outbox_pkey", "p", "primarykey(id)"),
        (
            "native_run_owners_outbox_id_fkey",
            "f",
            "foreignkey(outbox_id)referencesnative_outbox(id)ondeleterestrict",
        ),
        ("native_run_owners_outbox_id_key", "u", "unique(outbox_id)"),
        (
            "native_run_owners_owner_check",
            "c",
            "check((owner=any(array['legacy'::text,'direct'::text])))",
        ),
        ("native_run_owners_pkey", "p", "primarykey(run_id)"),
        (
            "native_run_owners_run_id_check",
            "c",
            "check(((length(run_id)>=1)and(length(run_id)<=128)))",
        ),
        (
            "native_run_status_event_internal_id_check",
            "c",
            "check((octet_length(event_internal_id)=16))",
        ),
        ("native_run_status_pkey", "p", "primarykey(run_id)"),
        (
            "native_run_status_run_id_check",
            "c",
            "check((octet_length(run_id)=16))",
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
                        .any(|(expected_name, expected_type, expected_definition)| {
                            name == expected_name
                                && kind == expected_type
                                && normalize_definition(definition) == *expected_definition
                        })
            },
        )
}

fn event_run_indexes_match(actual: &[EventRunIndexRow]) -> bool {
    let expected = [
        (
            "events_rust_row_id_unique",
            "events",
            true,
            vec!["rust_row_id"],
        ),
        (
            "function_runs_rust_row_id_unique",
            "function_runs",
            true,
            vec!["rust_row_id"],
        ),
        (
            "function_runs_rust_workspace_run_idx",
            "function_runs",
            false,
            vec!["workspace_id", "run_id"],
        ),
        (
            "native_function_event_dedupe_expiry_idx",
            "native_function_event_dedupe",
            false,
            vec!["expires_at_ms"],
        ),
        (
            "native_outbox_available_idx",
            "native_outbox",
            false,
            vec!["completed_at", "available_at", "claim_until", "id"],
        ),
        (
            "native_outbox_recovery_available_idx",
            "native_outbox",
            false,
            vec![
                "outcome",
                "recovery_halt",
                "available_at",
                "claim_until_ms",
                "id",
            ],
        ),
    ];
    actual.len() == expected.len()
        && expected.iter().all(
            |(expected_name, expected_table, expected_unique, expected_columns)| {
                actual.iter().any(
                    |(
                        name,
                        table,
                        access_method,
                        unique,
                        valid,
                        ready,
                        key_columns,
                        total_columns,
                        columns,
                        predicate,
                    )| {
                        name == expected_name
                            && table == expected_table
                            && access_method == "btree"
                            && unique == expected_unique
                            && *valid
                            && *ready
                            && usize::try_from(*key_columns).ok() == Some(expected_columns.len())
                            && usize::try_from(*total_columns).ok() == Some(expected_columns.len())
                            && columns
                                .iter()
                                .map(String::as_str)
                                .eq(expected_columns.iter().copied())
                            && predicate.is_none()
                    },
                )
            },
        )
}

fn event_run_triggers_match(actual: &[(String, String, String, i16, String)]) -> bool {
    let expected = [
        (
            "native_outbox_source_immutable",
            "native_outbox",
            "O",
            19,
            "native_outbox_preserve_source",
        ),
        (
            "native_run_owners_insert_guard",
            "native_run_owners",
            "O",
            7,
            "native_run_owner_guard",
        ),
        (
            "native_run_owners_no_delete",
            "native_run_owners",
            "O",
            11,
            "native_run_owner_guard",
        ),
        (
            "native_run_owners_update_guard",
            "native_run_owners",
            "O",
            19,
            "native_run_owner_guard",
        ),
        (
            "native_schedule_owner_insert",
            "native_outbox",
            "O",
            5,
            "native_schedule_owner_insert",
        ),
    ];
    actual.len() == expected.len()
        && expected.iter().all(
            |(
                expected_name,
                expected_table,
                expected_enabled,
                expected_type,
                expected_function,
            )| {
                actual
                    .iter()
                    .any(|(name, table, enabled, trigger_type, function)| {
                        name == expected_name
                            && table == expected_table
                            && enabled == expected_enabled
                            && trigger_type == expected_type
                            && function == expected_function
                    })
            },
        )
}

fn event_run_functions_match(actual: &[EventRunFunctionRow]) -> bool {
    let expected_names = [
        "native_outbox_preserve_source",
        "native_run_owner_guard",
        "native_schedule_owner_insert",
    ];
    actual.len() == expected_names.len()
        && expected_names.iter().all(|expected_name| {
            let Some(expected_body) = migration_function_body(expected_name) else {
                return false;
            };
            actual.iter().any(
                |(
                    name,
                    body,
                    language,
                    result,
                    argument_count,
                    security_definer,
                    volatility,
                    strict,
                    leakproof,
                    parallel,
                    has_no_config,
                )| {
                    name == expected_name
                        && body.trim() == expected_body.trim()
                        && language == "plpgsql"
                        && result == "trigger"
                        && *argument_count == 0
                        && !security_definer
                        && volatility == "v"
                        && !strict
                        && !leakproof
                        && parallel == "u"
                        && *has_no_config
                },
            )
        })
}

fn migration_function_body(name: &str) -> Option<&str> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_run_store::{EventRunSchedulingRepository, FunctionEventReservation};
    use native_step_state::schedule::{ScheduleBatch, ScheduleSource};
    use sqlx::{Acquire, postgres::PgPoolOptions};
    use std::{env, time::Duration};

    async fn database(uri: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(5))
            .connect(uri)
            .await
            .unwrap()
    }

    async fn reserve_once(
        pool: &PgPool,
        reservation: FunctionEventReservation,
    ) -> Result<bool, String> {
        let mut connection = pool.acquire().await.map_err(|error| error.to_string())?;
        let mut transaction = connection
            .begin()
            .await
            .map_err(|error| error.to_string())?;
        let reserved = PostgresEventRunRepository
            .reserve_function_event(&mut transaction, &reservation)
            .await
            .map_err(|error| error.to_string())?;
        transaction
            .commit()
            .await
            .map_err(|error| error.to_string())?;
        Ok(reserved)
    }

    async fn persist_once(pool: &PgPool, run: ScheduledRunRow) -> Result<(), String> {
        let mut connection = pool.acquire().await.map_err(|error| error.to_string())?;
        let mut transaction = connection
            .begin()
            .await
            .map_err(|error| error.to_string())?;
        match PostgresEventRunRepository
            .persist_scheduled_run(&mut transaction, &run)
            .await
        {
            Ok(()) => transaction
                .commit()
                .await
                .map_err(|error| error.to_string()),
            Err(error) => {
                transaction
                    .rollback()
                    .await
                    .map_err(|rollback| format!("{error}; rollback failed: {rollback}"))?;
                Err(error.to_string())
            }
        }
    }

    fn batch_fixture() -> (EventRow, ScheduledRunRow) {
        let (event, _, mut run) = crate::event_run_store::tests::fixture();
        let batch_id = ulid::Ulid::new();
        let mut source = ScheduleSource::from_bytes(run.source_payload.as_bytes()).unwrap();
        let ScheduleSource::PublicV1(source) = &mut source else {
            unreachable!("repository fixture is a public schedule")
        };
        source.batch = Some(ScheduleBatch {
            id: batch_id.to_string(),
            events: Vec::new(),
        });
        run.source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        run.batch_id = Some(batch_id.to_bytes());
        run.batch = Some(EventBatchRow {
            id: batch_id.to_string(),
            account_id: run.account_id.clone(),
            workspace_id: run.workspace_id.clone(),
            app_id: run.app_id.clone(),
            function_id: run.function_id.clone(),
            run_id: ulid::Ulid::from_bytes(run.run_id).to_string(),
            started_at_ms: batch_id.timestamp_ms() as i64,
            executed_at_ms: ulid::Ulid::from_bytes(run.run_id).timestamp_ms() as i64,
            event_ids: ulid::Ulid::from_bytes(run.event_internal_id)
                .to_string()
                .into_bytes(),
        });
        (event, run)
    }

    #[tokio::test]
    async fn postgres_event_run_repository_is_additive_atomic_and_race_safe() {
        let Some(fresh_uri) = env::var("RUST_EVENT_RUN_TEST_FRESH_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL event/run contract; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let Some(go_uri) = env::var("RUST_EVENT_RUN_TEST_GO_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL event/run contract; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };

        for (uri, go_seeded) in [(fresh_uri, false), (go_uri, true)] {
            let pool = database(&uri).await;
            let version: i32 =
                sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert!(
                (170_000..180_000).contains(&version),
                "requires PostgreSQL 17, got {version}"
            );
            let (migration, replay) = tokio::join!(migrate(&pool), migrate(&pool));
            migration.unwrap();
            replay.unwrap();
            let checksum: Vec<u8> = sqlx::query_scalar(
                "SELECT checksum FROM inngest_rust_event_run_migrations WHERE version = $1",
            )
            .bind(MIGRATION_VERSION)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(checksum, Sha256::digest(MIGRATION_SQL.as_bytes()).to_vec());

            if go_seeded {
                let preserved: (String, i32, Option<String>, Option<Vec<u8>>) = sqlx::query_as(
                    "SELECT e.event_data, r.function_version, r.workspace_id::text, r.batch_id
                     FROM events e JOIN function_runs r ON r.event_id = e.internal_id
                     WHERE e.event_id = 'go-seeded-event'
                       AND r.run_id = $1",
                )
                .bind(
                    ulid::Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAZ")
                        .unwrap()
                        .to_bytes()
                        .to_vec(),
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(preserved.0, "{\"source\":\"go\"}");
                assert_eq!(preserved.1, 7);
                assert_eq!(preserved.2, None);
                assert_eq!(
                    preserved.3,
                    Some(
                        ulid::Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FB0")
                            .unwrap()
                            .to_bytes()
                            .to_vec()
                    )
                );
            }
            let repository = PostgresEventRunRepository;
            let (event, reservation, run) = crate::event_run_store::tests::fixture();
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            let rolled_back_row = repository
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
            transaction.rollback().await.unwrap();
            drop(connection);

            let rows_after_rollback: (i64, i64, i64, i64, i64) = sqlx::query_as(
                "SELECT
                    (SELECT COUNT(*) FROM events WHERE rust_row_id = $1)::bigint,
                    (SELECT COUNT(*) FROM function_runs WHERE run_id = $2)::bigint,
                    (SELECT COUNT(*) FROM native_run_status WHERE run_id = $2)::bigint,
                    (SELECT COUNT(*) FROM native_outbox WHERE dedupe_key = $3)::bigint,
                    (SELECT COUNT(*) FROM native_function_event_dedupe
                     WHERE account_id = $4 AND workspace_id = $5 AND function_id = $6 AND event_id = $7)::bigint",
            )
            .bind(rolled_back_row)
            .bind(run.run_id.as_slice())
            .bind(format!("schedule:{}", ulid::Ulid::from_bytes(run.run_id)))
            .bind(&reservation.account_id)
            .bind(&reservation.workspace_id)
            .bind(&reservation.function_id)
            .bind(&reservation.event_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(rows_after_rollback, (0, 0, 0, 0, 0));

            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            let row_id = repository
                .insert_event(&mut transaction, &event)
                .await
                .unwrap();
            assert!(
                repository
                    .reserve_function_event(&mut transaction, &reservation)
                    .await
                    .unwrap()
            );
            assert!(
                !repository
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

            let exact_source: String =
                sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key = $1")
                    .bind(format!("schedule:{}", ulid::Ulid::from_bytes(run.run_id)))
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(exact_source, run.source_payload);
            let owner: (String, String) = sqlx::query_as(
                "SELECT run_id, owner FROM native_run_owners WHERE outbox_id =
                 (SELECT id FROM native_outbox WHERE dedupe_key = $1)",
            )
            .bind(format!("schedule:{}", ulid::Ulid::from_bytes(run.run_id)))
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(owner.0, ulid::Ulid::from_bytes(run.run_id).to_string());
            assert_eq!(owner.1, "legacy");
            let event_id: String =
                sqlx::query_scalar("SELECT event_id FROM events WHERE rust_row_id = $1")
                    .bind(row_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(event_id, event.event_id);

            let (batch_event, batch_run) = batch_fixture();
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            repository
                .insert_event(&mut transaction, &batch_event)
                .await
                .unwrap();
            repository
                .persist_scheduled_run(&mut transaction, &batch_run)
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            drop(connection);
            let batch_events: Vec<u8> =
                sqlx::query_scalar("SELECT event_ids FROM event_batches WHERE id = $1")
                    .bind(batch_run.batch.as_ref().unwrap().id.as_str())
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                batch_events,
                ulid::Ulid::from_bytes(batch_run.event_internal_id)
                    .to_string()
                    .into_bytes()
            );

            let (race_event, _, race_run) = crate::event_run_store::tests::fixture();
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            repository
                .insert_event(&mut transaction, &race_event)
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            drop(connection);
            let (first_owner, second_owner) = tokio::join!(
                persist_once(&pool, race_run.clone()),
                persist_once(&pool, race_run.clone()),
            );
            assert_ne!(first_owner.is_ok(), second_owner.is_ok());
            let owner_count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)::bigint FROM native_run_owners WHERE run_id = $1",
            )
            .bind(ulid::Ulid::from_bytes(race_run.run_id).to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(owner_count, 1);
            let persisted_counts: (i64, i64, i64) = sqlx::query_as(
                "SELECT
                    (SELECT COUNT(*) FROM function_runs WHERE run_id = $1)::bigint,
                    (SELECT COUNT(*) FROM native_run_status WHERE run_id = $1)::bigint,
                    (SELECT COUNT(*) FROM native_outbox WHERE dedupe_key = $2)::bigint",
            )
            .bind(race_run.run_id.as_slice())
            .bind(format!(
                "schedule:{}",
                ulid::Ulid::from_bytes(race_run.run_id)
            ))
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(persisted_counts, (1, 1, 1));

            let mut racing = reservation.clone();
            racing.event_id.push_str("-race");
            racing.run_id = ulid::Ulid::new().to_bytes();
            racing.created_at_ms = racing.created_at_ms.saturating_add(100);
            racing.expires_at_ms = racing.created_at_ms.saturating_add(86_400_000);
            let (left, right) = tokio::join!(
                reserve_once(&pool, racing.clone()),
                reserve_once(&pool, racing),
            );
            assert_ne!(left.unwrap(), right.unwrap());

            let mut expired_replacement = reservation.clone();
            expired_replacement.event_id.push_str("-expired");
            expired_replacement.run_id = ulid::Ulid::new().to_bytes();
            expired_replacement.created_at_ms =
                expired_replacement.created_at_ms.saturating_add(100);
            expired_replacement.expires_at_ms =
                expired_replacement.created_at_ms.saturating_add(10);
            assert!(
                reserve_once(&pool, expired_replacement.clone())
                    .await
                    .unwrap()
            );
            expired_replacement.run_id = ulid::Ulid::new().to_bytes();
            expired_replacement.created_at_ms = expired_replacement.expires_at_ms.saturating_add(1);
            expired_replacement.expires_at_ms =
                expired_replacement.created_at_ms.saturating_add(10);
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            assert!(
                repository
                    .reserve_function_event(&mut transaction, &expired_replacement)
                    .await
                    .unwrap()
            );
            repository
                .prune_expired_function_events(
                    &mut transaction,
                    expired_replacement.expires_at_ms.saturating_add(1),
                )
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            drop(connection);

            pool.close().await;
        }
    }

    #[tokio::test]
    async fn postgres_event_run_migration_rejects_schema_drift() {
        let Some(uri) = env::var("RUST_EVENT_RUN_TEST_DRIFT_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL event/run schema drift test; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        migrate(&pool).await.unwrap();

        sqlx::query(
            "ALTER TABLE native_outbox ALTER COLUMN attempts TYPE bigint USING attempts::bigint",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "column type drift must fail closed"
        );
        sqlx::query(
            "ALTER TABLE native_outbox ALTER COLUMN attempts TYPE integer USING attempts::integer",
        )
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query("ALTER TABLE native_outbox ALTER COLUMN attempts DROP DEFAULT")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "missing runtime defaults must fail closed"
        );
        sqlx::query("ALTER TABLE native_outbox ALTER COLUMN attempts SET DEFAULT 0")
            .execute(&pool)
            .await
            .unwrap();
        migrate(&pool).await.unwrap();

        sqlx::query("ALTER TABLE events ALTER COLUMN rust_row_id SET GENERATED ALWAYS")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "identity generation mode drift must fail closed"
        );
        sqlx::query("ALTER TABLE events ALTER COLUMN rust_row_id SET GENERATED BY DEFAULT")
            .execute(&pool)
            .await
            .unwrap();
        migrate(&pool).await.unwrap();

        sqlx::raw_sql(
            "ALTER TABLE native_outbox DROP CONSTRAINT native_outbox_attempts_check;
             ALTER TABLE native_outbox ADD CONSTRAINT native_outbox_attempts_check
                 CHECK (attempts >= -1);",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "weakened checks must fail closed"
        );
        sqlx::raw_sql(
            "ALTER TABLE native_outbox DROP CONSTRAINT native_outbox_attempts_check;
             ALTER TABLE native_outbox ADD CONSTRAINT native_outbox_attempts_check
                 CHECK (attempts >= 0);",
        )
        .execute(&pool)
        .await
        .unwrap();
        migrate(&pool).await.unwrap();

        sqlx::raw_sql(
            "ALTER TABLE native_outbox DROP CONSTRAINT native_outbox_attempts_check;
             ALTER TABLE native_outbox ADD CONSTRAINT native_outbox_attempts_check
                 CHECK (attempts >= 0) NOT VALID;",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "unvalidated constraints must fail closed"
        );
        sqlx::raw_sql(
            "ALTER TABLE native_outbox DROP CONSTRAINT native_outbox_attempts_check;
             ALTER TABLE native_outbox ADD CONSTRAINT native_outbox_attempts_check
                 CHECK (attempts >= 0);",
        )
        .execute(&pool)
        .await
        .unwrap();
        migrate(&pool).await.unwrap();

        sqlx::raw_sql(
            "ALTER TABLE native_run_owners DROP CONSTRAINT native_run_owners_outbox_id_fkey;
             ALTER TABLE native_run_owners
                 ADD CONSTRAINT native_run_owners_outbox_id_fkey
                 FOREIGN KEY (outbox_id) REFERENCES native_outbox(id)
                 ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED;",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "deferrable constraints must fail closed"
        );
        sqlx::raw_sql(
            "ALTER TABLE native_run_owners DROP CONSTRAINT native_run_owners_outbox_id_fkey;
             ALTER TABLE native_run_owners
                 ADD CONSTRAINT native_run_owners_outbox_id_fkey
                 FOREIGN KEY (outbox_id) REFERENCES native_outbox(id)
                 ON DELETE RESTRICT;",
        )
        .execute(&pool)
        .await
        .unwrap();
        migrate(&pool).await.unwrap();

        sqlx::raw_sql(
            "DROP INDEX native_function_event_dedupe_expiry_idx;
             CREATE INDEX native_function_event_dedupe_expiry_idx
                 ON native_function_event_dedupe USING hash (expires_at_ms);",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "non-btree scheduling indexes must fail closed"
        );
        sqlx::raw_sql(
            "DROP INDEX native_function_event_dedupe_expiry_idx;
             CREATE INDEX native_function_event_dedupe_expiry_idx
                 ON native_function_event_dedupe (expires_at_ms);",
        )
        .execute(&pool)
        .await
        .unwrap();
        migrate(&pool).await.unwrap();

        sqlx::raw_sql(
            "CREATE OR REPLACE FUNCTION native_outbox_preserve_source()
             RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "weakened trigger functions must fail closed"
        );
        let expected_body = migration_function_body("native_outbox_preserve_source").unwrap();
        let restore_function = format!(
            "CREATE OR REPLACE FUNCTION native_outbox_preserve_source()
             RETURNS trigger LANGUAGE plpgsql AS $rust$ {expected_body} $rust$;"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(restore_function.clone()))
            .execute(&pool)
            .await
            .unwrap();
        migrate(&pool).await.unwrap();

        let privileged_function = format!(
            "CREATE OR REPLACE FUNCTION native_outbox_preserve_source()
             RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $rust$ {expected_body} $rust$;"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(privileged_function))
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "privileged trigger functions must fail closed"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(restore_function))
            .execute(&pool)
            .await
            .unwrap();
        migrate(&pool).await.unwrap();

        sqlx::query("DROP TRIGGER native_run_owners_insert_guard ON native_run_owners")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            migrate(&pool).await.is_err(),
            "missing guards must fail closed"
        );
        pool.close().await;
    }
}
