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
         (account_id, workspace_id, dedupe_key, kind, payload, available_at)
         VALUES ($1, $2, $3, 'schedule_run', $4,
                 TIMESTAMP 'epoch' + ($5::double precision * INTERVAL '1 millisecond'))
         RETURNING id",
    )
    .bind(&run.account_id)
    .bind(&run.workspace_id)
    .bind(format!("schedule:{run_id}"))
    .bind(&run.source_payload)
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
        if has_extension_artifacts(&mut *transaction).await? {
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
    validate_schema(&mut *transaction).await?;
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
    let identity_columns: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND table_name IN ('events', 'function_runs')
           AND column_name = 'rust_row_id' AND data_type = 'bigint'
           AND is_identity = 'YES' AND is_nullable = 'NO'",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate event/run row identities: {error}"))?;
    let native_tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM information_schema.tables
         WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'
           AND table_name IN ('native_run_status', 'native_outbox', 'native_run_owners',
                              'native_function_event_dedupe')",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate native event/run tables: {error}"))?;
    let workspace_column: bool = sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = current_schema() AND table_name = 'function_runs'
              AND column_name = 'workspace_id' AND data_type = 'uuid'
              AND is_nullable = 'YES'
         )",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate function-run workspace identity: {error}"))?;
    let triggers: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM pg_trigger AS trigger
         JOIN pg_class AS relation ON relation.oid = trigger.tgrelid
         JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
         WHERE namespace.nspname = current_schema() AND NOT trigger.tgisinternal
           AND trigger.tgenabled = 'O'
           AND ((relation.relname = 'native_outbox' AND trigger.tgname IN
                 ('native_outbox_source_immutable', 'native_schedule_owner_insert'))
             OR (relation.relname = 'native_run_owners' AND trigger.tgname IN
                 ('native_run_owners_insert_guard', 'native_run_owners_update_guard',
                  'native_run_owners_no_delete')))",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate native event/run guards: {error}"))?;
    if identity_columns != 2 || native_tables != 4 || triggers != 5 || !workspace_column {
        return Err("Rust PostgreSQL event/run schema does not match its migration".to_owned());
    }
    Ok(())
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
}
