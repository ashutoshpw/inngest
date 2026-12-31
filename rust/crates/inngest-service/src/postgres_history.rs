//! Additive PostgreSQL history persistence for Go-created schemas.
//!
//! This module is deliberately not wired to service startup. The existing
//! service still requires SQLite until every store and cross-store terminal
//! transaction has a PostgreSQL implementation.

use sha2::{Digest, Sha256};
use sqlx::{
    Row,
    postgres::{PgConnection, PgPool, PgRow},
};
use ulid::Ulid;

mod authenticated_delivery;
#[path = "postgres_history/generated_delivery.rs"]
pub(crate) mod generated_delivery;
pub(crate) mod generated_event_consumer;
pub(crate) mod multiple_children_delivery;
pub(crate) mod no_match_delivery;
pub(crate) mod single_child_delivery;

use crate::history_store::{
    HistoryFact, HistoryRepositoryError, HistoryTerminalRepository, PersistedFact, TerminalWrite,
    validate_terminal_write,
};

const RUST_MIGRATION_VERSION: i64 = 1;
const RUST_MIGRATION_SQL: &str =
    include_str!("../postgres_migrations/000001_history_terminal_repository.sql");
const GO_POSTGRES_MIGRATION_VERSION: i64 = 10;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PostgresHistoryTerminalRepository;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PostgresFinishReference {
    pub run_id: Ulid,
    pub history_id: Ulid,
    pub replayed: bool,
}

/// Applies the Rust-owned extension without changing Goose's ledger or Go's
/// existing tables. The migration bytes are recorded and checked on every
/// reopen; an unversioned partial extension is refused.
pub(crate) async fn migrate(pool: &PgPool) -> Result<(), String> {
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| format!("could not begin PostgreSQL history migration: {error}"))?;
    // Keep the first ledger/schema write and checksum validation single-writer.
    sqlx::query("SELECT pg_advisory_xact_lock(1229866567, 1213412434)")
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| format!("could not lock PostgreSQL history migration: {error}"))?;

    let go_schema: bool = sqlx::query_scalar(
        "SELECT to_regclass('goose_db_version') IS NOT NULL
             AND to_regclass('history') IS NOT NULL
             AND to_regclass('function_finishes') IS NOT NULL",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| format!("could not inspect Go PostgreSQL schema: {error}"))?;
    if !go_schema {
        return Err("Go PostgreSQL migrations must run before Rust history migration".to_owned());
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

    let rust_ledger_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('inngest_rust_schema_migrations') IS NOT NULL")
            .fetch_one(&mut *transaction)
            .await
            .map_err(|error| {
                format!("could not inspect Rust PostgreSQL migration ledger: {error}")
            })?;
    if !rust_ledger_exists {
        sqlx::raw_sql(
            "CREATE TABLE inngest_rust_schema_migrations (
                version BIGINT PRIMARY KEY,
                checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
        )
        .execute(&mut *transaction)
        .await
        .map_err(|error| format!("could not create Rust PostgreSQL migration ledger: {error}"))?;
    }

    let migrations: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT version, checksum FROM inngest_rust_schema_migrations ORDER BY version",
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| format!("could not read Rust PostgreSQL migration ledger: {error}"))?;
    if migrations
        .iter()
        .any(|(version, _)| *version > RUST_MIGRATION_VERSION)
    {
        return Err("Rust PostgreSQL history schema is newer than this binary".to_owned());
    }
    if migrations
        .iter()
        .any(|(version, _)| *version != RUST_MIGRATION_VERSION)
    {
        return Err("Rust PostgreSQL history migration ledger has a version gap".to_owned());
    }

    let checksum = Sha256::digest(RUST_MIGRATION_SQL.as_bytes()).to_vec();
    match migrations.as_slice() {
        [] => {
            if has_extension_artifacts(&mut transaction).await? {
                return Err(
                    "unversioned Rust PostgreSQL history extension exists; refusing to adopt it"
                        .to_owned(),
                );
            }
            sqlx::raw_sql(sqlx::AssertSqlSafe(RUST_MIGRATION_SQL))
                .execute(&mut *transaction)
                .await
                .map_err(|error| format!("Rust PostgreSQL history migration failed: {error}"))?;
            sqlx::query(
                "INSERT INTO inngest_rust_schema_migrations(version, checksum) VALUES($1, $2)",
            )
            .bind(RUST_MIGRATION_VERSION)
            .bind(checksum)
            .execute(&mut *transaction)
            .await
            .map_err(|error| format!("could not record Rust PostgreSQL migration: {error}"))?;
        }
        [(version, stored_checksum)]
            if *version == RUST_MIGRATION_VERSION && *stored_checksum == checksum =>
        {
            validate_extension(&mut transaction).await?;
        }
        [(version, _)] if *version == RUST_MIGRATION_VERSION => {
            return Err("Rust PostgreSQL history migration checksum changed".to_owned());
        }
        _ => return Err("Rust PostgreSQL history migration ledger is incomplete".to_owned()),
    }
    transaction
        .commit()
        .await
        .map_err(|error| format!("could not commit Rust PostgreSQL history migration: {error}"))
}

async fn has_extension_artifacts(connection: &mut PgConnection) -> Result<bool, String> {
    let extension_column_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM information_schema.columns
         WHERE table_schema = current_schema() AND table_name = 'history'
           AND column_name IN ('operation_key', 'account_id', 'workspace_id')",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not inspect PostgreSQL history extension: {error}"))?;
    let terminal_table_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('inngest_rust_terminal_operations') IS NOT NULL")
            .fetch_one(&mut *connection)
            .await
            .map_err(|error| format!("could not inspect PostgreSQL terminal extension: {error}"))?;
    let operation_index_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT 1
            FROM pg_class AS index_class
            JOIN pg_namespace AS namespace ON namespace.oid = index_class.relnamespace
            WHERE namespace.nspname = current_schema()
              AND index_class.relname = 'history_rust_operation_key_unique'
        )",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not inspect PostgreSQL history index: {error}"))?;
    Ok(extension_column_count != 0 || terminal_table_exists || operation_index_exists)
}

async fn validate_extension(connection: &mut PgConnection) -> Result<(), String> {
    let found: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM information_schema.columns
         WHERE table_schema = current_schema() AND table_name = 'history' AND (
           (column_name = 'operation_key' AND data_type = 'character varying'
             AND character_maximum_length = 512 AND is_nullable = 'YES') OR
           (column_name IN ('account_id', 'workspace_id') AND data_type = 'character'
             AND character_maximum_length = 36 AND is_nullable = 'YES')
         )",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate PostgreSQL history columns: {error}"))?;
    let terminal_table: bool =
        sqlx::query_scalar("SELECT to_regclass('inngest_rust_terminal_operations') IS NOT NULL")
            .fetch_one(&mut *connection)
            .await
            .map_err(|error| format!("could not validate PostgreSQL terminal table: {error}"))?;
    let terminal_column_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND table_name = 'inngest_rust_terminal_operations'
           AND (
             (column_name = 'operation_key' AND data_type = 'character varying'
               AND character_maximum_length = 512 AND is_nullable = 'NO') OR
             (column_name IN ('run_id', 'history_id') AND data_type = 'bytea'
               AND is_nullable = 'NO') OR
             (column_name IN ('finish_status', 'output') AND data_type = 'character varying'
               AND character_maximum_length IS NULL AND is_nullable = 'NO') OR
             (column_name = 'completed_step_count' AND data_type = 'integer'
               AND is_nullable = 'NO') OR
             (column_name = 'created_at_ms' AND data_type = 'bigint'
               AND is_nullable = 'NO')
           )",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate PostgreSQL terminal columns: {error}"))?;
    let terminal_total_column_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND table_name = 'inngest_rust_terminal_operations'",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not count PostgreSQL terminal columns: {error}"))?;
    let operation_index: Option<(bool, bool, bool, i16, i16, String)> = sqlx::query_as(
        "SELECT index_info.indisunique, index_info.indisvalid, index_info.indisready,
                index_info.indnkeyatts, index_info.indnatts,
                pg_get_expr(index_info.indpred, index_info.indrelid)
            FROM pg_index AS index_info
            JOIN pg_class AS index_class ON index_class.oid = index_info.indexrelid
            JOIN pg_namespace AS namespace ON namespace.oid = index_class.relnamespace
            JOIN pg_class AS table_class ON table_class.oid = index_info.indrelid
            WHERE namespace.nspname = current_schema()
              AND table_class.relname = 'history'
              AND index_class.relname = 'history_rust_operation_key_unique'
              AND index_info.indpred IS NOT NULL
              AND index_info.indisunique AND index_info.indisvalid AND index_info.indisready
              AND index_info.indnkeyatts = 1
              AND index_info.indnatts = 1
              AND pg_get_indexdef(index_info.indexrelid, 1, TRUE) = 'operation_key'
         ",
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not validate PostgreSQL history index: {error}"))?;
    let operation_index = operation_index.is_some_and(
        |(unique, valid, ready, key_columns, total_columns, predicate)| {
            unique
                && valid
                && ready
                && key_columns == 1
                && total_columns == 1
                && normalize_sql_definition(&predicate) == "(operation_keyisnotnull)"
        },
    );
    let terminal_unique_index_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT pg_get_indexdef(index_info.indexrelid, 1, TRUE))::bigint
         FROM pg_index AS index_info
         JOIN pg_class AS index_class ON index_class.oid = index_info.indexrelid
         JOIN pg_namespace AS namespace ON namespace.oid = index_class.relnamespace
         JOIN pg_class AS table_class ON table_class.oid = index_info.indrelid
         WHERE namespace.nspname = current_schema()
           AND table_class.relname = 'inngest_rust_terminal_operations'
           AND index_info.indisunique AND index_info.indnkeyatts = 1
           AND pg_get_indexdef(index_info.indexrelid, 1, TRUE)
                 IN ('operation_key', 'run_id', 'history_id')",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate PostgreSQL terminal indexes: {error}"))?;
    let constraint_definitions: Vec<(String, String)> = sqlx::query_as(
        "SELECT conname, pg_get_constraintdef(oid)
         FROM pg_constraint
         WHERE conrelid = to_regclass('inngest_rust_terminal_operations')
           AND connamespace = current_schema()::regnamespace",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate PostgreSQL terminal constraints: {error}"))?;
    let constraints_match = terminal_constraints_match(&constraint_definitions);
    if found != 3
        || !terminal_table
        || terminal_column_count != 7
        || terminal_total_column_count != 7
        || !operation_index
        || terminal_unique_index_count != 3
        || !constraints_match
    {
        return Err(format!(
            "Rust PostgreSQL history schema does not match its migration ledger \
             (history_columns={found}, terminal_table={terminal_table}, \
             terminal_columns={terminal_column_count}/{terminal_total_column_count}, \
             operation_index={operation_index}, \
             terminal_unique_indexes={terminal_unique_index_count}, \
             terminal_constraints={constraint_definitions:?})"
        ));
    }
    Ok(())
}

fn terminal_constraints_match(definitions: &[(String, String)]) -> bool {
    let expected = [
        (
            "inngest_rust_terminal_operations_operation_key_pk",
            "primarykey(operation_key)",
        ),
        (
            "inngest_rust_terminal_operations_run_id_unique",
            "unique(run_id)",
        ),
        (
            "inngest_rust_terminal_operations_history_id_unique",
            "unique(history_id)",
        ),
        (
            "inngest_rust_terminal_operations_run_id_length_check",
            "check((octet_length(run_id)=16))",
        ),
        (
            "inngest_rust_terminal_operations_finish_status_check",
            "check(((finish_status)::text=any((array['completed'::character varying,'failed'::character varying,'cancelled'::character varying])::text[])))",
        ),
        (
            "inngest_rust_terminal_operations_completed_step_count_check",
            "check((completed_step_count>=0))",
        ),
        (
            "inngest_rust_terminal_operations_created_at_ms_check",
            "check((created_at_ms>=0))",
        ),
        (
            "inngest_rust_terminal_operations_history_id_length_check",
            "check((octet_length(history_id)=16))",
        ),
    ];
    if definitions.len() != expected.len() {
        return false;
    }
    expected.iter().all(|(expected_name, expected_definition)| {
        definitions.iter().any(|(name, definition)| {
            name == expected_name
                && normalize_sql_definition(definition)
                    == normalize_sql_definition(expected_definition)
        })
    })
}

fn normalize_sql_definition(definition: &str) -> String {
    definition
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .flat_map(char::to_lowercase)
        .collect()
}

impl HistoryTerminalRepository for PostgresHistoryTerminalRepository {
    type Connection = PgConnection;
    type FinishReference = PostgresFinishReference;

    async fn write_history(
        &self,
        connection: &mut Self::Connection,
        operation_key: &str,
        fact: &HistoryFact,
    ) -> Result<Ulid, HistoryRepositoryError> {
        write_history_with_id(connection, operation_key, fact, Ulid::new()).await
    }

    async fn write_terminal(
        &self,
        connection: &mut Self::Connection,
        terminal: &TerminalWrite,
    ) -> Result<Self::FinishReference, HistoryRepositoryError> {
        validate_terminal_write(terminal)?;
        let run_id = terminal.finish.run_id.to_bytes().to_vec();
        let history_id = Ulid::new();
        let inserted = sqlx::query(
            "INSERT INTO inngest_rust_terminal_operations(
                 operation_key, run_id, finish_status, completed_step_count,
                 created_at_ms, output, history_id
             ) VALUES($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT DO NOTHING",
        )
        .bind(&terminal.operation_key)
        .bind(&run_id)
        .bind(terminal.finish.status.as_str())
        .bind(to_i32(
            terminal.finish.completed_step_count,
            "completed step count",
        )?)
        .bind(terminal.finish.created_at_ms)
        .bind(&terminal.finish.output)
        .bind(history_id.to_bytes().to_vec())
        .execute(&mut *connection)
        .await
        .map_err(|source| HistoryRepositoryError::Database {
            operation: "could not insert terminal operation receipt",
            source,
        })?;

        if inserted.rows_affected() == 0 {
            return load_replayed_terminal(connection, terminal).await;
        }

        let existing_finish_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM function_finishes WHERE run_id = $1")
                .bind(&run_id)
                .fetch_one(&mut *connection)
                .await
                .map_err(|source| HistoryRepositoryError::Database {
                    operation: "could not inspect existing function finish",
                    source,
                })?;
        if existing_finish_count != 0 {
            return Err(HistoryRepositoryError::ReplayConflict(
                "legacy function finish has no Rust operation receipt".to_owned(),
            ));
        }

        insert_finish(connection, terminal).await?;
        let actual_history_id = write_history_with_id(
            connection,
            &terminal.operation_key,
            &terminal.history,
            history_id,
        )
        .await?;
        if actual_history_id != history_id {
            return Err(HistoryRepositoryError::CorruptStoredRow(
                "terminal history insert returned another ID".to_owned(),
            ));
        }
        Ok(PostgresFinishReference {
            run_id: terminal.finish.run_id,
            history_id,
            replayed: false,
        })
    }
}

async fn insert_finish(
    connection: &mut PgConnection,
    terminal: &TerminalWrite,
) -> Result<(), HistoryRepositoryError> {
    let created_at_ms = terminal.finish.created_at_ms;
    let inserted = sqlx::query(
        "INSERT INTO function_finishes(run_id, status, completed_step_count, created_at, output)
         VALUES($1, $2, $3,
                TIMESTAMP 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
                $5)",
    )
    .bind(terminal.finish.run_id.to_bytes().to_vec())
    .bind(terminal.finish.status.as_str())
    .bind(to_i32(
        terminal.finish.completed_step_count,
        "completed step count",
    )?)
    .bind(created_at_ms)
    .bind(&terminal.finish.output)
    .execute(&mut *connection)
    .await
    .map_err(|source| HistoryRepositoryError::Database {
        operation: "could not insert function finish",
        source,
    })?;
    if inserted.rows_affected() != 1 {
        return Err(HistoryRepositoryError::CorruptStoredRow(
            "function finish insert did not affect exactly one row".to_owned(),
        ));
    }
    Ok(())
}

async fn load_replayed_terminal(
    connection: &mut PgConnection,
    terminal: &TerminalWrite,
) -> Result<PostgresFinishReference, HistoryRepositoryError> {
    let row = sqlx::query(
        "SELECT operation_key, run_id, finish_status,
                completed_step_count::bigint AS completed_step_count,
                created_at_ms, output, history_id
         FROM inngest_rust_terminal_operations
         WHERE operation_key = $1 OR run_id = $2",
    )
    .bind(&terminal.operation_key)
    .bind(terminal.finish.run_id.to_bytes().to_vec())
    .fetch_all(&mut *connection)
    .await
    .map_err(|source| HistoryRepositoryError::Database {
        operation: "could not read terminal operation receipt",
        source,
    })?;
    if row.len() != 1 {
        return Err(HistoryRepositoryError::ReplayConflict(
            "terminal key or run ID is already bound to another operation".to_owned(),
        ));
    }
    let row = &row[0];
    let stored_operation: String = decode(row, "operation_key")?;
    let stored_run: Vec<u8> = decode(row, "run_id")?;
    let stored_status: String = decode(row, "finish_status")?;
    let stored_count: i64 = decode(row, "completed_step_count")?;
    let stored_created_at_ms: i64 = decode(row, "created_at_ms")?;
    let stored_output: String = decode(row, "output")?;
    let history_id_bytes: Vec<u8> = decode(row, "history_id")?;
    let history_id = <[u8; 16]>::try_from(history_id_bytes.as_slice())
        .map(Ulid::from_bytes)
        .map_err(|_| {
            HistoryRepositoryError::CorruptStoredRow("terminal history ID is not a ULID".to_owned())
        })?;
    if stored_operation != terminal.operation_key
        || stored_run != terminal.finish.run_id.to_bytes()
        || stored_status != terminal.finish.status.as_str()
        || stored_count != terminal.finish.completed_step_count
        || stored_created_at_ms != terminal.finish.created_at_ms
        || stored_output != terminal.finish.output
    {
        return Err(HistoryRepositoryError::ReplayConflict(
            "terminal operation key was replayed with different finish facts".to_owned(),
        ));
    }
    verify_finish(connection, terminal).await?;
    let expected = terminal.history.persisted()?;
    let run_started_at_ms =
        i64::try_from(terminal.history.run_id.timestamp_ms()).map_err(|_| {
            HistoryRepositoryError::InvalidFact("run timestamp is out of range".to_owned())
        })?;
    load_replayed_history(
        connection,
        &terminal.operation_key,
        &expected,
        Some(history_id),
        run_started_at_ms,
    )
    .await?;
    Ok(PostgresFinishReference {
        run_id: terminal.finish.run_id,
        history_id,
        replayed: true,
    })
}

async fn verify_finish(
    connection: &mut PgConnection,
    terminal: &TerminalWrite,
) -> Result<(), HistoryRepositoryError> {
    let rows = sqlx::query(
        "SELECT status, completed_step_count::bigint AS completed_step_count,
                (EXTRACT(EPOCH FROM created_at) * 1000)::bigint AS created_at_ms,
                output
         FROM function_finishes WHERE run_id = $1",
    )
    .bind(terminal.finish.run_id.to_bytes().to_vec())
    .fetch_all(&mut *connection)
    .await
    .map_err(|source| HistoryRepositoryError::Database {
        operation: "could not verify replayed function finish",
        source,
    })?;
    if rows.len() != 1 {
        return Err(HistoryRepositoryError::CorruptStoredRow(
            "terminal receipt does not have exactly one function finish".to_owned(),
        ));
    }
    let row = &rows[0];
    let status: String = decode(row, "status")?;
    let step_count: i64 = decode(row, "completed_step_count")?;
    let created_at_ms: i64 = decode(row, "created_at_ms")?;
    let output: String = decode(row, "output")?;
    if status != terminal.finish.status.as_str()
        || step_count != terminal.finish.completed_step_count
        || created_at_ms != terminal.finish.created_at_ms
        || output != terminal.finish.output
    {
        return Err(HistoryRepositoryError::CorruptStoredRow(
            "function finish differs from terminal operation receipt".to_owned(),
        ));
    }
    Ok(())
}

async fn write_history_with_id(
    connection: &mut PgConnection,
    operation_key: &str,
    fact: &HistoryFact,
    id: Ulid,
) -> Result<Ulid, HistoryRepositoryError> {
    if operation_key.trim().is_empty() || operation_key.len() > 512 {
        return Err(HistoryRepositoryError::InvalidFact(
            "operation key must contain 1 to 512 bytes".to_owned(),
        ));
    }
    let expected = fact.persisted()?;
    let function_version = to_i32(expected.function_version, "function version")?;
    let attempt = to_i32(expected.attempt, "attempt")?;
    let latency_ms = expected
        .latency_ms
        .map(|value| to_i32(value, "latency"))
        .transpose()?;
    // Keep History.CreatedAt tied to its ULID timestamp, matching the existing
    // SQLite writer. FunctionFinish.CreatedAt remains the terminal timestamp.
    let created_at_ms = i64::try_from(id.timestamp_ms()).map_err(|_| {
        HistoryRepositoryError::InvalidFact("history timestamp is out of range".to_owned())
    })?;
    let run_started_at_ms = i64::try_from(fact.run_id.timestamp_ms()).map_err(|_| {
        HistoryRepositoryError::InvalidFact("run timestamp is out of range".to_owned())
    })?;
    let inserted = sqlx::query(
        "INSERT INTO history (
            id, created_at, run_started_at, function_id, function_version, run_id,
            event_id, batch_id, group_id, idempotency_key, type, attempt,
            latency_ms, step_name, step_id, url, cancel_request, sleep,
            wait_for_event, wait_result, invoke_function, invoke_function_result,
            result, step_type, operation_key, account_id, workspace_id
         ) VALUES (
            $1, TIMESTAMP 'epoch' + ($2::double precision * INTERVAL '1 millisecond'),
            TIMESTAMP 'epoch' + ($3::double precision * INTERVAL '1 millisecond'),
            $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
            $18, $19, $20, $21, $22, $23, $24, $25, $26, $27
         ) ON CONFLICT DO NOTHING",
    )
    .bind(id.to_bytes().to_vec())
    .bind(created_at_ms)
    .bind(run_started_at_ms)
    .bind(&expected.function_id)
    .bind(function_version)
    .bind(&expected.run_id)
    .bind(&expected.event_id)
    .bind(&expected.batch_id)
    .bind(&expected.group_id)
    .bind(&expected.idempotency_key)
    .bind(&expected.kind)
    .bind(attempt)
    .bind(latency_ms)
    .bind(&expected.step_name)
    .bind(&expected.step_id)
    .bind(&expected.url)
    .bind(&expected.cancel_request)
    .bind(&expected.sleep)
    .bind(&expected.wait_for_event)
    .bind(&expected.wait_result)
    .bind(&expected.invoke_function)
    .bind(&expected.invoke_function_result)
    .bind(&expected.result)
    .bind(&expected.step_type)
    .bind(operation_key)
    .bind(&expected.account_id)
    .bind(&expected.workspace_id)
    .execute(&mut *connection)
    .await
    .map_err(|source| HistoryRepositoryError::Database {
        operation: "could not insert PostgreSQL history row",
        source,
    })?;
    if inserted.rows_affected() == 1 {
        return Ok(id);
    }
    load_replayed_history(
        connection,
        operation_key,
        &expected,
        None,
        run_started_at_ms,
    )
    .await
}

async fn load_replayed_history(
    connection: &mut PgConnection,
    operation_key: &str,
    expected: &PersistedFact,
    expected_id: Option<Ulid>,
    run_started_at_ms: i64,
) -> Result<Ulid, HistoryRepositoryError> {
    let row = sqlx::query(
        "SELECT id,
                (EXTRACT(EPOCH FROM created_at) * 1000)::bigint AS created_at_ms,
                (EXTRACT(EPOCH FROM run_started_at) * 1000)::bigint AS run_started_at_ms,
                btrim(function_id::text) AS function_id,
                function_version::bigint AS function_version, run_id, event_id,
                batch_id, group_id, idempotency_key, type, attempt::bigint AS attempt,
                latency_ms::bigint AS latency_ms, step_name, step_id, step_type, url,
                cancel_request, sleep, wait_for_event, wait_result, invoke_function,
                invoke_function_result, result, btrim(account_id::text) AS account_id,
                btrim(workspace_id::text) AS workspace_id
         FROM history WHERE operation_key = $1",
    )
    .bind(operation_key)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|source| HistoryRepositoryError::Database {
        operation: "could not read replayed PostgreSQL history row",
        source,
    })?
    .ok_or_else(|| {
        HistoryRepositoryError::ReplayConflict(
            "insert conflicted without a matching operation key".to_owned(),
        )
    })?;
    let stored_id: Vec<u8> = decode(&row, "id")?;
    let stored_id = <[u8; 16]>::try_from(stored_id.as_slice())
        .map(Ulid::from_bytes)
        .map_err(|_| {
            HistoryRepositoryError::CorruptStoredRow("history ID is not a ULID".to_owned())
        })?;
    let stored_created_at_ms: i64 = decode(&row, "created_at_ms")?;
    if expected_id.is_some_and(|expected| expected != stored_id)
        || stored_created_at_ms != stored_id.timestamp_ms() as i64
    {
        return Err(HistoryRepositoryError::CorruptStoredRow(
            "history ID and created_at timestamp disagree".to_owned(),
        ));
    }
    let stored_run_started_at_ms: i64 = decode(&row, "run_started_at_ms")?;
    let stored = persisted_fact_from_pg_row(&row)?;
    if stored != *expected || stored_run_started_at_ms != run_started_at_ms {
        return Err(HistoryRepositoryError::ReplayConflict(
            "operation key was replayed with different lifecycle facts".to_owned(),
        ));
    }
    Ok(stored_id)
}

fn persisted_fact_from_pg_row(row: &PgRow) -> Result<PersistedFact, HistoryRepositoryError> {
    Ok(PersistedFact {
        account_id: decode(row, "account_id")?,
        workspace_id: decode(row, "workspace_id")?,
        function_id: decode(row, "function_id")?,
        function_version: decode(row, "function_version")?,
        run_id: decode(row, "run_id")?,
        event_id: decode(row, "event_id")?,
        batch_id: decode(row, "batch_id")?,
        group_id: decode(row, "group_id")?,
        idempotency_key: decode(row, "idempotency_key")?,
        kind: decode(row, "type")?,
        attempt: decode(row, "attempt")?,
        latency_ms: decode(row, "latency_ms")?,
        step_name: decode(row, "step_name")?,
        step_id: decode(row, "step_id")?,
        step_type: decode(row, "step_type")?,
        url: decode(row, "url")?,
        cancel_request: decode(row, "cancel_request")?,
        sleep: decode(row, "sleep")?,
        wait_for_event: decode(row, "wait_for_event")?,
        wait_result: decode(row, "wait_result")?,
        invoke_function: decode(row, "invoke_function")?,
        invoke_function_result: decode(row, "invoke_function_result")?,
        result: decode(row, "result")?,
    })
}

fn decode<T>(row: &PgRow, field: &'static str) -> Result<T, HistoryRepositoryError>
where
    T: for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres>,
{
    row.try_get(field).map_err(|error| {
        HistoryRepositoryError::CorruptStoredRow(format!("{field} is invalid: {error}"))
    })
}

fn to_i32(value: i64, field: &str) -> Result<i32, HistoryRepositoryError> {
    i32::try_from(value).map_err(|_| {
        HistoryRepositoryError::InvalidFact(format!("{field} exceeds PostgreSQL INTEGER range"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history_store::{HistoryResult, HistoryType};
    use serde_json::json;
    use sqlx::postgres::PgPoolOptions;
    use std::{env, time::Duration};
    use uuid::Uuid;

    const GO_SEEDED_HISTORY_ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const GO_SEEDED_RUN_ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    async fn database(name: &str) -> Option<PgPool> {
        let uri = env::var(name).ok()?;
        Some(
            PgPoolOptions::new()
                .max_connections(2)
                .acquire_timeout(Duration::from_secs(5))
                .connect(&uri)
                .await
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn migration_refuses_an_unmigrated_postgres_database() {
        let Some(pool) = database("RUST_HISTORY_TEST_EMPTY_URI").await else {
            eprintln!(
                "skipping PostgreSQL history integration; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let server_version_num: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
                .fetch_one(&pool)
                .await
                .unwrap();
        require_pg17(server_version_num);

        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("Go PostgreSQL migrations must run before Rust history migration"));
        let rust_ledger_exists: bool =
            sqlx::query_scalar("SELECT to_regclass('inngest_rust_schema_migrations') IS NOT NULL")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(!rust_ledger_exists);
        pool.close().await;
    }

    fn fact(run_id: Ulid) -> HistoryFact {
        HistoryFact {
            account_id: Uuid::parse_str("00000000-0000-4000-8000-000000000001").unwrap(),
            workspace_id: Uuid::parse_str("00000000-0000-4000-8000-000000000002").unwrap(),
            function_id: Uuid::parse_str("00000000-0000-4000-8000-000000000003").unwrap(),
            function_version: 1,
            run_id,
            event_id: Ulid::new(),
            batch_id: None,
            group_id: None,
            idempotency_key: run_id.to_string(),
            kind: HistoryType::FunctionCompleted,
            attempt: 0,
            latency_ms: None,
            step_name: None,
            step_id: None,
            step_type: None,
            url: None,
            cancel_request: None,
            sleep: None,
            wait_for_event: None,
            wait_result: None,
            invoke_function: None,
            invoke_function_result: None,
            result: Some(HistoryResult {
                duration_ms: 0,
                error_code: None,
                framework: None,
                response_headers: None,
                output: "done".to_owned(),
                raw_output: json!({"ok": true}),
                platform: None,
                sdk_language: "rust".to_owned(),
                sdk_version: "test".to_owned(),
                size_bytes: 11,
                stack: None,
            }),
        }
    }

    fn terminal_write(run_id: Ulid, operation_key: String) -> TerminalWrite {
        let mut history = fact(run_id);
        history.kind = HistoryType::FunctionCompleted;
        let created_at_ms = i64::try_from(run_id.timestamp_ms()).unwrap() + 1_000;
        let created_at = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(created_at_ms)
            .unwrap()
            .format("%Y-%m-%d %H:%M:%S%.3f")
            .to_string();
        TerminalWrite {
            operation_key,
            finish: crate::history_store::TerminalFinish {
                run_id,
                status: native_step_state::terminal::TerminalStatus::Completed,
                completed_step_count: 0,
                created_at,
                created_at_ms,
                output: "{\"ok\":true}".to_owned(),
            },
            history,
        }
    }

    fn require_pg17(server_version_num: i32) {
        assert!(
            (170_000..180_000).contains(&server_version_num),
            "history integration tests require PostgreSQL 17, got {server_version_num}"
        );
    }

    #[tokio::test]
    async fn extension_migration_is_additive_and_replayable_on_go_created_schema() {
        let Some(pool) = database("RUST_HISTORY_TEST_GO_URI").await else {
            eprintln!(
                "skipping PostgreSQL history integration; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let server_version_num: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
                .fetch_one(&pool)
                .await
                .unwrap();
        require_pg17(server_version_num);

        let preserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM history WHERE id = $1 AND run_id = $2",
        )
        .bind(
            Ulid::from_string(GO_SEEDED_HISTORY_ID)
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .bind(
            Ulid::from_string(GO_SEEDED_RUN_ID)
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            preserved, 1,
            "Go history fixture must exist before Rust migration"
        );

        let (first_migration, concurrent_replay) = tokio::join!(migrate(&pool), migrate(&pool));
        first_migration.unwrap();
        assert!(
            concurrent_replay.is_ok(),
            "concurrent migration replay failed: {concurrent_replay:?}"
        );
        let migration_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM inngest_rust_schema_migrations WHERE version = 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(migration_count, 1);
        let still_preserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM history WHERE id = $1 AND run_id = $2
                 AND operation_key IS NULL AND account_id IS NULL AND workspace_id IS NULL",
        )
        .bind(
            Ulid::from_string(GO_SEEDED_HISTORY_ID)
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .bind(
            Ulid::from_string(GO_SEEDED_RUN_ID)
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            still_preserved, 1,
            "Rust migration must leave Go rows unchanged"
        );
        let checksum: Vec<u8> = sqlx::query_scalar(
            "SELECT checksum FROM inngest_rust_schema_migrations WHERE version = 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query("DROP TABLE inngest_rust_schema_migrations")
            .execute(&pool)
            .await
            .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("unversioned Rust PostgreSQL history extension"));
        sqlx::query(
            "CREATE TABLE inngest_rust_schema_migrations (
                version BIGINT PRIMARY KEY,
                checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("unversioned Rust PostgreSQL history extension"));
        sqlx::query("INSERT INTO inngest_rust_schema_migrations(version, checksum) VALUES(1, $1)")
            .bind(&checksum)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE inngest_rust_schema_migrations SET checksum = $1 WHERE version = 1")
            .bind(vec![0_u8; checksum.len()])
            .execute(&pool)
            .await
            .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("checksum changed"));
        sqlx::query("UPDATE inngest_rust_schema_migrations SET checksum = $1 WHERE version = 1")
            .bind(checksum)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX history_rust_operation_key_unique")
            .execute(&pool)
            .await
            .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("does not match its migration ledger"));
        sqlx::query(
            "CREATE UNIQUE INDEX history_rust_operation_key_unique
             ON history (operation_key) WHERE operation_key IS NOT NULL OR TRUE",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("does not match its migration ledger"));
        sqlx::query("DROP INDEX history_rust_operation_key_unique")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE UNIQUE INDEX history_rust_operation_key_unique
             ON history (operation_key) WHERE operation_key IS NOT NULL",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("ALTER TABLE history ALTER COLUMN account_id TYPE TEXT USING account_id::text")
            .execute(&pool)
            .await
            .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("does not match its migration ledger"));
        sqlx::query(
            "ALTER TABLE history ALTER COLUMN account_id TYPE CHAR(36) USING account_id::char(36)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE inngest_rust_terminal_operations
             ALTER COLUMN created_at_ms DROP NOT NULL",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("does not match its migration ledger"));
        sqlx::query(
            "ALTER TABLE inngest_rust_terminal_operations
             ALTER COLUMN created_at_ms SET NOT NULL",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("ALTER TABLE inngest_rust_terminal_operations ADD COLUMN unexpected TEXT")
            .execute(&pool)
            .await
            .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("does not match its migration ledger"));
        sqlx::query("ALTER TABLE inngest_rust_terminal_operations DROP COLUMN unexpected")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "ALTER TABLE inngest_rust_terminal_operations
             DROP CONSTRAINT inngest_rust_terminal_operations_finish_status_check",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("does not match its migration ledger"));
        sqlx::query(
            "ALTER TABLE inngest_rust_terminal_operations
             ADD CONSTRAINT inngest_rust_terminal_operations_finish_status_check
             CHECK (finish_status IN ('Completed', 'Failed', 'Cancelled', 'Skipped'))",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("does not match its migration ledger"));
        sqlx::query(
            "ALTER TABLE inngest_rust_terminal_operations
             DROP CONSTRAINT inngest_rust_terminal_operations_finish_status_check",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE inngest_rust_terminal_operations
             ADD CONSTRAINT inngest_rust_terminal_operations_finish_status_check
             CHECK (finish_status IN ('Completed', 'Failed', 'Cancelled'))",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn terminal_history_write_rolls_back_replays_and_rejects_changed_facts() {
        let Some(pool) = database("RUST_HISTORY_TEST_FRESH_URI").await else {
            eprintln!(
                "skipping PostgreSQL history integration; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let server_version_num: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
                .fetch_one(&pool)
                .await
                .unwrap();
        require_pg17(server_version_num);
        migrate(&pool).await.unwrap();

        let run_id = Ulid::new();
        let operation_key = format!("function-terminal:{run_id}:Completed");
        let terminal = terminal_write(run_id, operation_key.clone());
        let repository = PostgresHistoryTerminalRepository;
        let mut transaction = pool.begin().await.unwrap();
        let rolled_back = repository
            .write_terminal(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(!rolled_back.replayed);
        transaction.rollback().await.unwrap();
        assert_terminal_absent(&pool, &terminal).await;

        let mut transaction = pool.begin().await.unwrap();
        let first = repository
            .write_terminal(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert!(!first.replayed);

        let mut transaction = pool.begin().await.unwrap();
        let replay = repository
            .write_terminal(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.run_id, first.run_id);
        assert_eq!(replay.history_id, first.history_id);

        let mut changed = terminal.clone();
        changed.finish.output = "{\"ok\":false}".to_owned();
        let mut transaction = pool.begin().await.unwrap();
        let error = repository
            .write_terminal(&mut transaction, &changed)
            .await
            .unwrap_err();
        assert!(matches!(error, HistoryRepositoryError::ReplayConflict(_)));
        transaction.rollback().await.unwrap();

        let mut changed_history = terminal.clone();
        changed_history.history.result.as_mut().unwrap().output = "changed".to_owned();
        let mut transaction = pool.begin().await.unwrap();
        let error = repository
            .write_terminal(&mut transaction, &changed_history)
            .await
            .unwrap_err();
        assert!(matches!(error, HistoryRepositoryError::ReplayConflict(_)));
        transaction.rollback().await.unwrap();

        let finish_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM function_finishes WHERE run_id = $1")
                .bind(run_id.to_bytes().to_vec())
                .fetch_one(&pool)
                .await
                .unwrap();
        let history_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM history WHERE operation_key = $1")
                .bind(operation_key)
                .fetch_one(&pool)
                .await
                .unwrap();
        let receipt_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM inngest_rust_terminal_operations WHERE run_id = $1",
        )
        .bind(run_id.to_bytes().to_vec())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((finish_count, history_count, receipt_count), (1, 1, 1));
        pool.close().await;
    }

    async fn assert_terminal_absent(pool: &PgPool, terminal: &TerminalWrite) {
        let run_id = terminal.finish.run_id.to_bytes().to_vec();
        let finish_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM function_finishes WHERE run_id = $1")
                .bind(&run_id)
                .fetch_one(pool)
                .await
                .unwrap();
        let history_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM history WHERE operation_key = $1")
                .bind(&terminal.operation_key)
                .fetch_one(pool)
                .await
                .unwrap();
        let receipt_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM inngest_rust_terminal_operations WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!((finish_count, history_count, receipt_count), (0, 0, 0));
    }
}
