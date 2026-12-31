use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, Sqlite, SqliteConnection, SqlitePool};
use std::collections::BTreeMap;

struct Migration {
    version: i64,
    source: &'static str,
}

const MIGRATIONS: [Migration; 5] = [
    Migration {
        version: 1,
        source: include_str!("../migrations/000001_baseline.sql"),
    },
    Migration {
        version: 2,
        source: include_str!("../migrations/000002_functions_primary_key.sql"),
    },
    Migration {
        version: 3,
        source: include_str!("../migrations/000003_functions_unique_active_slug.sql"),
    },
    Migration {
        version: 4,
        source: include_str!("../migrations/000004_apps_unique_active_name.sql"),
    },
    Migration {
        version: 5,
        source: include_str!("../migrations/000005_spans_is_deferred.sql"),
    },
];

const NATIVE_MIGRATIONS: [Migration; 32] = [
    Migration {
        version: 1,
        source: include_str!("../native_migrations/000001_event_outbox.sql"),
    },
    Migration {
        version: 2,
        source: include_str!("../native_migrations/000002_function_event_dedupe.sql"),
    },
    Migration {
        version: 3,
        source: include_str!("../native_migrations/000003_recovery_contract.sql"),
    },
    Migration {
        version: 4,
        source: include_str!("../native_migrations/000004_operation_intents.sql"),
    },
    Migration {
        version: 5,
        source: include_str!("../native_migrations/000005_terminal_retention.sql"),
    },
    Migration {
        version: 6,
        source: include_str!("../native_migrations/000006_runtime_accounting.sql"),
    },
    Migration {
        version: 7,
        source: include_str!("../native_migrations/000007_pauses.sql"),
    },
    Migration {
        version: 8,
        source: include_str!("../native_migrations/000008_invoke_pauses.sql"),
    },
    Migration {
        version: 9,
        source: include_str!("../native_migrations/000009_cancellations.sql"),
    },
    Migration {
        version: 10,
        source: include_str!("../native_migrations/000010_gcra.sql"),
    },
    Migration {
        version: 11,
        source: include_str!("../native_migrations/000011_cron.sql"),
    },
    Migration {
        version: 12,
        source: include_str!("../native_migrations/000012_signal_pauses.sql"),
    },
    Migration {
        version: 13,
        source: include_str!("../native_migrations/000013_run_timeouts.sql"),
    },
    Migration {
        version: 14,
        source: include_str!("../native_migrations/000014_singletons.sql"),
    },
    Migration {
        version: 15,
        source: include_str!("../native_migrations/000015_debounces.sql"),
    },
    Migration {
        version: 16,
        source: include_str!("../native_migrations/000016_batches.sql"),
    },
    Migration {
        version: 17,
        source: include_str!("../native_migrations/000017_large_state_operations.sql"),
    },
    Migration {
        version: 18,
        source: include_str!("../native_migrations/000018_direct_run_owners.sql"),
    },
    Migration {
        version: 19,
        source: include_str!("../native_migrations/000019_direct_resume_receipts.sql"),
    },
    Migration {
        version: 20,
        source: include_str!("../native_migrations/000020_service_session_ownership.sql"),
    },
    Migration {
        version: 21,
        source: include_str!("../native_migrations/000021_pristine_legacy_owner_cleanup.sql"),
    },
    Migration {
        version: 22,
        source: include_str!("../native_migrations/000022_direct_trace_receipts.sql"),
    },
    Migration {
        version: 23,
        source: include_str!("../native_migrations/000023_native_outbox_lookup_indexes.sql"),
    },
    Migration {
        version: 24,
        source: include_str!("../native_migrations/000024_history_store_idempotency.sql"),
    },
    Migration {
        version: 25,
        source: include_str!("../native_migrations/000025_terminal_payload_history_binding.sql"),
    },
    Migration {
        version: 26,
        source: include_str!("../native_migrations/000026_rerun_schedule_lookup_index.sql"),
    },
    Migration {
        version: 27,
        source: include_str!("../native_migrations/000027_terminal_deferred_events.sql"),
    },
    Migration {
        version: 28,
        source: include_str!("../native_migrations/000028_internal_batch_provenance.sql"),
    },
    Migration {
        version: 29,
        source: include_str!("../native_migrations/000029_terminal_batch_dispositions.sql"),
    },
    Migration {
        version: 30,
        source: include_str!(
            "../native_migrations/000030_internal_batch_schedule_lookup_index.sql"
        ),
    },
    Migration {
        version: 31,
        source: include_str!("../native_migrations/000031_terminal_compact_v2_manifest.sql"),
    },
    Migration {
        version: 32,
        source: include_str!("../native_migrations/000032_terminal_compact_v2_matches.sql"),
    },
];

const GOOSE_LEDGER: &str = "CREATE TABLE goose_db_version (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    version_id INTEGER NOT NULL,
    is_applied INTEGER NOT NULL,
    tstamp TIMESTAMP DEFAULT (datetime('now'))
);
INSERT INTO goose_db_version (version_id, is_applied) VALUES (0, 1)";

pub async fn migrate(pool: &SqlitePool) -> Result<(), String> {
    let mut connection = pool
        .acquire()
        .await
        .map_err(|_| "could not acquire SQLite migration connection".to_owned())?;
    let mut transaction = connection
        .begin_with("BEGIN EXCLUSIVE")
        .await
        .map_err(|_| "could not acquire exclusive SQLite migration lock".to_owned())?;

    let result = migrate_locked(&mut transaction).await;
    match result {
        Ok(()) => transaction
            .commit()
            .await
            .map_err(|_| "could not commit SQLite migration transaction".to_owned()),
        Err(error) => {
            let _ = transaction.rollback().await;
            Err(error)
        }
    }
}

async fn migrate_locked(transaction: &mut sqlx::Transaction<'_, Sqlite>) -> Result<(), String> {
    let has_ledger = table_exists(transaction, "goose_db_version").await?;
    let existing_tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master
         WHERE type = 'table' AND name <> 'goose_db_version' AND name NOT LIKE 'sqlite_%'",
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect SQLite schema".to_owned())?;
    let has_application_schema = existing_tables > 0;
    if !has_ledger && has_application_schema {
        return Err(
            "SQLite application schema exists without its Goose migration ledger; refusing to adopt it"
                .to_owned(),
        );
    }
    if !has_ledger {
        sqlx::raw_sql(GOOSE_LEDGER)
            .execute(&mut **transaction)
            .await
            .map_err(|_| "could not create the existing Goose migration ledger".to_owned())?;
    }

    let rows = sqlx::query("SELECT version_id, is_applied FROM goose_db_version ORDER BY id")
        .fetch_all(&mut **transaction)
        .await
        .map_err(|_| "could not read the Goose migration ledger".to_owned())?;
    let mut state = BTreeMap::<i64, bool>::new();
    for row in rows {
        let version: i64 = row
            .try_get("version_id")
            .map_err(|_| "invalid Goose migration version".to_owned())?;
        let applied: i64 = row
            .try_get("is_applied")
            .map_err(|_| "invalid Goose migration state".to_owned())?;
        if version < 0 || !(0..=1).contains(&applied) {
            return Err("invalid Goose migration ledger entry".to_owned());
        }
        if version > MIGRATIONS.last().expect("nonempty migrations").version {
            return Err(format!(
                "SQLite Goose migration {version} is newer than this binary"
            ));
        }
        state.insert(version, applied == 1);
    }
    if state.is_empty() && has_application_schema {
        return Err(
            "SQLite application schema has an empty Goose migration ledger; refusing to guess its version"
                .to_owned(),
        );
    }

    let latest = state
        .iter()
        .filter_map(|(version, applied)| applied.then_some(*version))
        .max()
        .unwrap_or(0);
    for version in 1..=latest {
        if state.get(&version) != Some(&true) {
            return Err(format!(
                "SQLite Goose migration history has a gap at version {version}"
            ));
        }
    }
    // This vendored Goose SQLite dialect has no TableExists implementation.
    // Its provider recognizes an existing ledger by querying the initial row.
    // Never silently rewrite an unknown/older experimental ledger to adopt it.
    if state.get(&0) != Some(&true) {
        return Err(
            "Goose migration ledger is missing its applied initial version 0; refusing to adopt it"
                .to_owned(),
        );
    }

    let native_version = native_version_for_schema_validation(transaction).await?;
    validate_schema(transaction, latest, native_version).await?;

    for migration in MIGRATIONS
        .iter()
        .filter(|migration| migration.version > latest)
    {
        let up = goose_up(migration.source)?;
        // This script is extracted only from the checked-in Go Goose migration
        // source above; no request or configuration value enters this SQL.
        sqlx::raw_sql(sqlx::AssertSqlSafe(up))
            .execute(&mut **transaction)
            .await
            .map_err(|_| format!("SQLite Goose migration {} failed", migration.version))?;
        sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)")
            .bind(migration.version)
            .execute(&mut **transaction)
            .await
            .map_err(|_| {
                format!(
                    "could not record SQLite Goose migration {}",
                    migration.version
                )
            })?;
    }
    migrate_native_locked(transaction).await
}

/// Goose tables are shared with the Go schema while native migrations may add
/// service-owned columns and triggers to those tables. Include the currently
/// recorded native boundary when validating a reopened database, and reject
/// unversioned native tables before they can mask a schema mismatch.
async fn native_version_for_schema_validation(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
) -> Result<Option<i64>, String> {
    if !table_exists(transaction, "native_schema_version").await? {
        let native_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'table' AND name LIKE 'native_%' AND name <> 'sqlite_sequence'",
        )
        .fetch_one(&mut **transaction)
        .await
        .map_err(|_| "could not inspect native SQLite schema".to_owned())?;
        if native_tables != 0 {
            return Err(
                "native SQLite schema exists without its migration ledger; refusing to adopt it"
                    .to_owned(),
            );
        }
        return Ok(None);
    }
    let latest: Option<i64> = sqlx::query_scalar("SELECT MAX(version) FROM native_schema_version")
        .fetch_one(&mut **transaction)
        .await
        .map_err(|_| "could not read native SQLite migration ledger".to_owned())?;
    Ok(Some(latest.unwrap_or(0).min(latest_native_version())))
}

async fn migrate_native_locked(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
) -> Result<(), String> {
    if table_exists(transaction, "native_event_receipts").await? {
        return Err(
            "obsolete native_event_receipts schema; explicit offline adoption is required"
                .to_owned(),
        );
    }
    let has_ledger = table_exists(transaction, "native_schema_version").await?;
    if !has_ledger {
        let existing_native_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'table' AND name LIKE 'native_%' AND name <> 'sqlite_sequence'",
        )
        .fetch_one(&mut **transaction)
        .await
        .map_err(|_| "could not inspect native SQLite schema".to_owned())?;
        if existing_native_tables > 0 {
            return Err(
                "native SQLite schema exists without its migration ledger; refusing to adopt it"
                    .to_owned(),
            );
        }
        sqlx::raw_sql(
            "CREATE TABLE native_schema_version (
                 version INTEGER PRIMARY KEY NOT NULL,
                 applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
             )",
        )
        .execute(&mut **transaction)
        .await
        .map_err(|_| "could not create native SQLite migration ledger".to_owned())?;
    }

    let rows = sqlx::query("SELECT version FROM native_schema_version ORDER BY version")
        .fetch_all(&mut **transaction)
        .await
        .map_err(|_| "could not read native SQLite migration ledger".to_owned())?;
    let mut applied = BTreeMap::<i64, ()>::new();
    for row in rows {
        let version: i64 = row
            .try_get("version")
            .map_err(|_| "invalid native SQLite migration version".to_owned())?;
        if version <= 0 {
            return Err("invalid native SQLite migration ledger entry".to_owned());
        }
        if version
            > NATIVE_MIGRATIONS
                .last()
                .expect("nonempty native migrations")
                .version
        {
            return Err(format!(
                "native SQLite migration {version} is newer than this binary"
            ));
        }
        applied.insert(version, ());
    }

    if applied.is_empty() {
        let existing_native_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'table' AND name LIKE 'native_%'
               AND name <> 'native_schema_version' AND name NOT LIKE 'sqlite_%'",
        )
        .fetch_one(&mut **transaction)
        .await
        .map_err(|_| "could not inspect native SQLite schema".to_owned())?;
        if existing_native_tables > 0 {
            return Err(
                "native SQLite schema has an empty migration ledger; refusing to guess its version"
                    .to_owned(),
            );
        }
    }

    let latest = applied.keys().next_back().copied().unwrap_or(0);
    for version in 1..=latest {
        if !applied.contains_key(&version) {
            return Err(format!(
                "native SQLite migration history has a gap at version {version}"
            ));
        }
    }

    validate_schema(transaction, latest_goose_version(), Some(latest)).await?;

    for migration in NATIVE_MIGRATIONS
        .iter()
        .filter(|migration| migration.version > latest)
    {
        sqlx::raw_sql(sqlx::AssertSqlSafe(migration.source))
            .execute(&mut **transaction)
            .await
            .map_err(|_| format!("native SQLite migration {} failed", migration.version))?;
        sqlx::query("INSERT INTO native_schema_version (version) VALUES (?)")
            .bind(migration.version)
            .execute(&mut **transaction)
            .await
            .map_err(|_| {
                format!(
                    "could not record native SQLite migration {}",
                    migration.version
                )
            })?;
    }
    validate_schema(
        transaction,
        latest_goose_version(),
        Some(latest_native_version()),
    )
    .await?;
    validate_native_storage(transaction).await
}

/// Build the checked-in V31 SQLite boundary for migration-upgrade tests.
/// The test fixture then uses the normal registered migrator to apply V32.
#[cfg(test)]
pub(crate) async fn initialize_v31_schema_for_test(pool: &SqlitePool) {
    sqlx::raw_sql(GOOSE_LEDGER).execute(pool).await.unwrap();
    for migration in &MIGRATIONS {
        sqlx::raw_sql(sqlx::AssertSqlSafe(goose_up(migration.source).unwrap()))
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)")
            .bind(migration.version)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::raw_sql(
        "CREATE TABLE native_schema_version (
             version INTEGER PRIMARY KEY NOT NULL,
             applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
         )",
    )
    .execute(pool)
    .await
    .unwrap();
    for migration in NATIVE_MIGRATIONS
        .iter()
        .filter(|migration| migration.version <= 31)
    {
        sqlx::raw_sql(sqlx::AssertSqlSafe(migration.source))
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO native_schema_version (version) VALUES (?)")
            .bind(migration.version)
            .execute(pool)
            .await
            .unwrap();
    }
}

/// The newest native migration version this binary applies.
pub(crate) fn latest_native_version() -> i64 {
    NATIVE_MIGRATIONS
        .last()
        .expect("nonempty native migrations")
        .version
}

/// The newest shared Go-schema migration this binary applies.
pub(crate) fn latest_goose_version() -> i64 {
    MIGRATIONS
        .last()
        .expect("nonempty Goose migrations")
        .version
}

/// Rechecks persisted native data after schema validation without applying or
/// changing migrations. Offline transitions call this under a read-only
/// snapshot for dry runs and a `BEGIN IMMEDIATE` transaction when applying.
pub(crate) async fn validate_native_storage(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
) -> Result<(), String> {
    crate::terminal_retention::validate_storage(transaction).await?;
    validate_prepared_witnesses(transaction).await?;
    crate::operation_store::validate_stored_operations(transaction)
        .await
        .map_err(|error| {
            format!("invalid native operation storage; offline repair is required: {error}")
        })
}

// Compare the actual schema against an independently constructed database at
// the ledger boundary *before* applying upgrades. This also catches a stripped
// version entry above tables that already contain that version's columns.
pub(crate) async fn validate_schema(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
    goose_version: i64,
    native_version: Option<i64>,
) -> Result<(), String> {
    let mut expected = SqliteConnection::connect("sqlite::memory:")
        .await
        .map_err(|_| "could not construct SQLite schema validator".to_owned())?;
    sqlx::raw_sql(GOOSE_LEDGER)
        .execute(&mut expected)
        .await
        .map_err(|_| "could not construct Goose schema validator".to_owned())?;
    for migration in MIGRATIONS.iter().filter(|m| m.version <= goose_version) {
        sqlx::raw_sql(sqlx::AssertSqlSafe(goose_up(migration.source)?))
            .execute(&mut expected)
            .await
            .map_err(|_| "could not construct shared schema validator".to_owned())?;
    }
    if let Some(version) = native_version {
        sqlx::raw_sql(
            "CREATE TABLE native_schema_version (
                 version INTEGER PRIMARY KEY NOT NULL,
                 applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
             )",
        )
        .execute(&mut expected)
        .await
        .map_err(|_| "could not construct native ledger validator".to_owned())?;
        for migration in NATIVE_MIGRATIONS.iter().filter(|m| m.version <= version) {
            sqlx::raw_sql(sqlx::AssertSqlSafe(migration.source))
                .execute(&mut expected)
                .await
                .map_err(|_| "could not construct native schema validator".to_owned())?;
        }
    }
    let objects: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT type, name, sql FROM sqlite_master
         WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'
         ORDER BY type, name",
    )
    .fetch_all(&mut expected)
    .await
    .map_err(|_| "could not inspect expected SQLite schema".to_owned())?;
    for (kind, name, sql) in &objects {
        let actual: Option<String> =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type = ? AND name = ?")
                .bind(kind)
                .bind(name)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(|_| format!("could not inspect SQLite schema object {name}"))?;
        if actual.as_deref().map(canonical_sql) != Some(canonical_sql(sql)) {
            return Err(format!(
                "SQLite {kind} {name} does not match its migration version; explicit offline adoption/repair is required"
            ));
        }
        if kind == "table" {
            let wanted = columns(&mut expected, name).await?;
            let actual = columns(transaction, name).await?;
            if actual != wanted {
                return Err(format!(
                    "SQLite table {name} has incompatible columns; explicit offline adoption/repair is required"
                ));
            }
        }
        if kind == "index" {
            let wanted = index_columns(&mut expected, name).await?;
            let actual = index_columns(transaction, name).await?;
            if actual != wanted {
                return Err(format!(
                    "SQLite index {name} has incompatible columns; explicit offline adoption/repair is required"
                ));
            }
        }
    }
    if native_version.is_some() {
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE name GLOB 'native_*' AND sql IS NOT NULL",
        )
        .fetch_all(&mut **transaction)
        .await
        .map_err(|_| "could not inspect native SQLite objects".to_owned())?;
        for name in names {
            if !objects.iter().any(|(_, expected, _)| expected == &name) {
                return Err(format!(
                    "unexpected native SQLite object {name}; explicit offline adoption/repair is required"
                ));
            }
        }
    }
    Ok(())
}

type ColumnShape = (i64, String, String, i64, Option<String>, i64, i64);
async fn columns(
    connection: &mut SqliteConnection,
    name: &str,
) -> Result<Vec<ColumnShape>, String> {
    sqlx::query_as(
        "SELECT cid, name, type, \"notnull\", dflt_value, pk, hidden FROM pragma_table_xinfo(?)",
    )
    .bind(name)
    .fetch_all(connection)
    .await
    .map_err(|_| format!("could not inspect SQLite table {name} columns"))
}

type IndexColumnShape = (i64, i64, Option<String>, i64, Option<String>, i64);
async fn index_columns(
    connection: &mut SqliteConnection,
    name: &str,
) -> Result<Vec<IndexColumnShape>, String> {
    sqlx::query_as("SELECT seqno, cid, name, desc, coll, key FROM pragma_index_xinfo(?)")
        .bind(name)
        .fetch_all(connection)
        .await
        .map_err(|_| format!("could not inspect SQLite index {name} columns"))
}

// Ignore SQL formatting/comments, while preserving quoted bytes (including
// trigger error strings). Comparing SQL as well as PRAGMAs covers CHECKs,
// uniqueness, index predicates and trigger bodies, not merely object names.
fn canonical_sql(sql: &str) -> String {
    let mut output = String::new();
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '-' if chars.peek() == Some(&'-') => {
                chars.next();
                for ch in chars.by_ref() {
                    if ch == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                while let Some(ch) = chars.next() {
                    if ch == '*' && chars.peek() == Some(&'/') {
                        chars.next();
                        break;
                    }
                }
            }
            '\'' | '"' | '`' | '[' => {
                let end = if ch == '[' { ']' } else { ch };
                output.push(ch);
                while let Some(quoted) = chars.next() {
                    output.push(quoted);
                    if quoted == end {
                        if chars.peek() == Some(&end) {
                            output.push(chars.next().expect("peeked quote"));
                        } else {
                            break;
                        }
                    }
                }
            }
            ch if ch.is_ascii_whitespace() => {}
            ch => output.push(ch.to_ascii_lowercase()),
        }
    }
    output
}

async fn validate_prepared_witnesses(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
) -> Result<(), String> {
    // Fetch one row at a time: witness sizes are bounded by the effect owner,
    // but startup must not collect every stored payload in memory at once.
    let mut after: Option<i64> = None;
    loop {
        let row: Option<(i64, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT id, prepared_payload, prepared_sha256 FROM native_outbox
             WHERE (? IS NULL OR id > ?) AND (prepared_payload IS NOT NULL OR prepared_sha256 IS NOT NULL)
             ORDER BY id LIMIT 1",
        )
        .bind(after)
        .bind(after)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|_| "could not validate prepared SQLite witnesses".to_owned())?;
        let Some((id, payload, hash)) = row else {
            break;
        };
        let valid = match (payload, hash) {
            (Some(payload), Some(hash)) => {
                format!("{:x}", Sha256::digest(payload.as_bytes())) == hash
            }
            _ => false,
        };
        if !valid {
            return Err(format!(
                "native outbox {id} has an invalid prepared payload/SHA-256 pair; offline repair is required"
            ));
        }
        after = Some(id);
    }
    Ok(())
}

async fn table_exists(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
    name: &str,
) -> Result<bool, String> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
    )
    .bind(name)
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect SQLite schema".to_owned())?;
    Ok(exists == 1)
}

fn goose_up(source: &str) -> Result<String, String> {
    let mut in_up = false;
    let mut found_up = false;
    let mut sql = String::new();
    for line in source.lines() {
        let marker = line.trim();
        if marker == "-- +goose Up" {
            in_up = true;
            found_up = true;
            continue;
        }
        if marker == "-- +goose Down" {
            break;
        }
        if in_up && !marker.starts_with("-- +goose ") {
            sql.push_str(line);
            sql.push('\n');
        }
    }
    if !found_up || sql.trim().is_empty() {
        return Err("invalid repository Goose migration source".to_owned());
    }
    Ok(sql)
}

#[cfg(test)]
mod tests {
    use super::{GOOSE_LEDGER, MIGRATIONS, NATIVE_MIGRATIONS, goose_up, migrate};
    use sqlx::Row;
    use sqlx::sqlite::SqlitePoolOptions;

    #[test]
    fn migration_parser_uses_only_goose_up_section() {
        let sql =
            goose_up("-- +goose Up\nCREATE TABLE a (id INT);\n-- +goose Down\nDROP TABLE a;\n")
                .unwrap();
        assert!(sql.contains("CREATE TABLE a"));
        assert!(!sql.contains("DROP TABLE"));
    }

    #[tokio::test]
    async fn applies_repository_schema_and_is_idempotent() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        let before: Vec<(i64, i64)> =
            sqlx::query_as("SELECT version_id, is_applied FROM goose_db_version ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(before, vec![(0, 1), (1, 1), (2, 1), (3, 1), (4, 1), (5, 1)]);
        let native_before: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            native_before,
            vec![
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
                24, 25, 26, 27, 28, 29, 30, 31, 32,
            ]
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_direct_store")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0,
            "schema migration must not opt the service into direct mode"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_service_sessions")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0,
            "schema migration must not select a service owner"
        );

        let schemas_before: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type IN ('table', 'index') ORDER BY name",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        migrate(&pool).await.unwrap();
        let after: Vec<(i64, i64)> =
            sqlx::query_as("SELECT version_id, is_applied FROM goose_db_version ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
        let schemas_after: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type IN ('table', 'index') ORDER BY name",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(after, before);
        let native_after: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(native_after, native_before);
        assert_eq!(schemas_after, schemas_before);
        pool.close().await;
    }

    #[tokio::test]
    async fn lookup_indexes_cover_schedule_identity_and_global_halt_checks() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        migrate(&pool).await.unwrap();

        async fn plan(pool: &sqlx::SqlitePool, query: &'static str, binds: &[&str]) -> Vec<String> {
            let mut statement = sqlx::query(query);
            for bind in binds {
                statement = statement.bind(*bind);
            }
            statement
                .fetch_all(pool)
                .await
                .unwrap()
                .iter()
                .map(|row| row.get::<String, _>(3))
                .collect()
        }

        for (dedupe, source) in [
            (
                "schedule-index-v1",
                serde_json::json!({"v": 1, "identity": {"runId": "01J7Y9W6GQ0000000000000001"}}),
            ),
            (
                "schedule-index-v2",
                serde_json::json!({"v": 2, "identity": {"runId": "01J7Y9W6GQ0000000000000002"}}),
            ),
            (
                "schedule-index-v3",
                serde_json::json!({"v": 3, "schedule": {"identity": {"runId": "01J7Y9W6GQ0000000000000003"}}, "rerun": {}}),
            ),
            (
                "schedule-index-v3-conflict",
                serde_json::json!({
                    "v": 3,
                    "identity": {"runId": "01J7Y9W6GQ0000000000000004"},
                    "schedule": {"identity": {"runId": "01J7Y9W6GQ0000000000000005"}},
                    "rerun": {}
                }),
            ),
            (
                "schedule-index-v4",
                serde_json::json!({
                    "v": 4,
                    "schedule": {"identity": {"runId": "01J7Y9W6GQ0000000000000006"}},
                    "members": []
                }),
            ),
            (
                "schedule-index-v4-conflict",
                serde_json::json!({
                    "v": 4,
                    "identity": {"runId": "01J7Y9W6GQ0000000000000008"},
                    "schedule": {"identity": {"runId": "01J7Y9W6GQ0000000000000007"}},
                    "members": []
                }),
            ),
        ] {
            sqlx::query(
                "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload)
                 VALUES ('account', 'workspace', ?, 'schedule_run', ?)",
            )
            .bind(dedupe)
            .bind(source.to_string())
            .execute(&pool)
            .await
            .unwrap();
        }
        for (run_id, expected) in [
            ("01J7Y9W6GQ0000000000000001", 1),
            ("01J7Y9W6GQ0000000000000002", 1),
            ("01J7Y9W6GQ0000000000000003", 1),
            ("01J7Y9W6GQ0000000000000004", 0),
            ("01J7Y9W6GQ0000000000000005", 1),
            ("01J7Y9W6GQ0000000000000006", 1),
            ("01J7Y9W6GQ0000000000000007", 1),
            ("01J7Y9W6GQ0000000000000008", 0),
        ] {
            let indexed_count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM native_outbox
                 WHERE kind = 'schedule_run'
                   AND CASE WHEN json_valid(payload) THEN CASE json_extract(payload, '$.v')
                       WHEN 1 THEN json_extract(payload, '$.identity.runId')
                       WHEN 2 THEN json_extract(payload, '$.identity.runId')
                       WHEN 3 THEN json_extract(payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(payload, '$.schedule.identity.runId')
                       END END = ?",
            )
            .bind(run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(indexed_count, expected, "lookup must classify {run_id}");
        }

        let schedule_plan = plan(
            &pool,
            "EXPLAIN QUERY PLAN
             SELECT o.id, o.payload,
                    (SELECT count(*) FROM native_outbox candidate
                     WHERE candidate.kind = 'schedule_run'
                       AND CASE WHEN json_valid(candidate.payload) THEN CASE json_extract(candidate.payload, '$.v') WHEN 1 THEN json_extract(candidate.payload, '$.identity.runId') WHEN 2 THEN json_extract(candidate.payload, '$.identity.runId') WHEN 3 THEN json_extract(candidate.payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(candidate.payload, '$.schedule.identity.runId') END END = ?) AS source_count
             FROM native_run_owners ro
             JOIN native_outbox o ON o.id = ro.outbox_id
             WHERE ro.run_id = ? AND ro.owner = 'direct' AND o.kind = 'schedule_run'",
            &["00000000000000000000000000", "00000000000000000000000000"],
        )
        .await;
        assert!(
            schedule_plan
                .iter()
                .any(|detail| detail.contains("native_outbox_schedule_run_id_expr")),
            "duplicate check must use its partial expression index: {schedule_plan:?}"
        );
        assert!(
            schedule_plan
                .iter()
                .any(|detail| detail.contains("SEARCH ro"))
                && schedule_plan
                    .iter()
                    .any(|detail| detail.contains("SEARCH o")),
            "retained source must use the owner key and row ID: {schedule_plan:?}"
        );

        let halt_plan = plan(
            &pool,
            "EXPLAIN QUERY PLAN
             SELECT EXISTS(SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)",
            &[],
        )
        .await;
        assert!(
            halt_plan
                .iter()
                .any(|detail| detail.contains("native_outbox_recovery_halt_idx")),
            "global halt guard must use its partial index: {halt_plan:?}"
        );

        sqlx::query(
            "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', 'malformed-index-fixture', 'schedule_run', '{broken')",
        )
        .execute(&pool)
        .await
        .expect("safe JSON expression index must accept malformed legacy payloads");
        let malformed_matches: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox
             WHERE kind = 'schedule_run'
               AND CASE WHEN json_valid(payload) THEN CASE json_extract(payload, '$.v')
                   WHEN 1 THEN json_extract(payload, '$.identity.runId')
                   WHEN 2 THEN json_extract(payload, '$.identity.runId')
                   WHEN 3 THEN json_extract(payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(payload, '$.schedule.identity.runId') END END = ?",
        )
        .bind("outbox:1")
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(malformed_matches, 0);

        sqlx::query(
            "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload, recovery_halt)
             VALUES ('account', 'workspace', 'halt-index-fixture', 'schedule_run', '{broken', 'blocked')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let globally_halted: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(globally_halted, 1);
    }

    #[tokio::test]
    async fn owner_cleanup_deletes_only_pristine_unreferenced_legacy_schedules() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .in_memory(true)
                    .foreign_keys(true),
            )
            .await
            .unwrap();
        migrate(&pool).await.unwrap();

        async fn schedule(pool: &sqlx::SqlitePool, run: [u8; 16]) -> i64 {
            let run_text = crate::intake::ulid_string(&run);
            let payload = format!(r#"{{"identity":{{"runId":"{run_text}"}}}}"#);
            sqlx::query(
                "INSERT INTO native_outbox
                    (account_id, workspace_id, dedupe_key, kind, payload)
                 VALUES ('account', 'workspace', ?, 'schedule_run', ?)",
            )
            .bind(format!("schedule:{run_text}"))
            .bind(payload)
            .execute(pool)
            .await
            .unwrap()
            .last_insert_rowid()
        }

        let pristine = schedule(&pool, [11; 16]).await;
        sqlx::query("DELETE FROM native_outbox WHERE id = ?")
            .bind(pristine)
            .execute(&pool)
            .await
            .expect("a pristine legacy schedule may be retired");
        let pristine_owners: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_run_owners WHERE outbox_id = ?")
                .bind(pristine)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(pristine_owners, 0);

        let attempted = schedule(&pool, [12; 16]).await;
        sqlx::query("UPDATE native_outbox SET attempts = 1 WHERE id = ?")
            .bind(attempted)
            .execute(&pool)
            .await
            .unwrap();
        let error = sqlx::query("DELETE FROM native_outbox WHERE id = ?")
            .bind(attempted)
            .execute(&pool)
            .await
            .expect_err("attempted schedule owner must remain durable");
        assert!(
            error
                .to_string()
                .contains("native schedule owner must be retained"),
            "{error}"
        );

        let direct = schedule(&pool, [13; 16]).await;
        sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = ?")
            .bind(direct)
            .execute(&pool)
            .await
            .unwrap();
        let error = sqlx::query("DELETE FROM native_outbox WHERE id = ?")
            .bind(direct)
            .execute(&pool)
            .await
            .expect_err("direct schedule owner must remain durable");
        assert!(
            error
                .to_string()
                .contains("native schedule owner must be retained"),
            "{error}"
        );

        let referenced_run = [14; 16];
        let referenced = schedule(&pool, referenced_run).await;
        sqlx::query(
            "INSERT INTO native_run_status (run_id, function_id, event_internal_id, status)
             VALUES (?, 'function', zeroblob(16), 'queued')",
        )
        .bind(referenced_run.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        let error = sqlx::query("DELETE FROM native_outbox WHERE id = ?")
            .bind(referenced)
            .execute(&pool)
            .await
            .expect_err("schedule linked to a run status must remain durable");
        assert!(
            error
                .to_string()
                .contains("native schedule owner must be retained"),
            "{error}"
        );

        for outbox_id in [attempted, direct, referenced] {
            let owner: i64 =
                sqlx::query_scalar("SELECT count(*) FROM native_run_owners WHERE outbox_id = ?")
                    .bind(outbox_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(owner, 1, "owner row for {outbox_id} was lost");
        }
    }

    #[tokio::test]
    async fn upgrades_native_v1_without_changing_existing_outbox_rows() {
        let directory = tempfile::tempdir().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("v1.sqlite"))
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        // Build the real v1 fixture; never strip a ledger entry from a newer
        // layout while leaving that migration's columns behind.
        sqlx::raw_sql(GOOSE_LEDGER).execute(&pool).await.unwrap();
        for migration in &MIGRATIONS {
            sqlx::raw_sql(sqlx::AssertSqlSafe(goose_up(migration.source).unwrap()))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "CREATE TABLE native_schema_version (
                 version INTEGER PRIMARY KEY NOT NULL,
                 applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
             )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql(NATIVE_MIGRATIONS[0].source)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO native_schema_version (version) VALUES (1)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload,
                attempts, claim_token, claim_until, last_error)
             VALUES ('account', 'workspace', 'existing', 'schedule_run', '{}',
                7, 'legacy-token', '2031-01-02 03:04:05.006', 'legacy diagnostic')",
        )
        .execute(&pool)
        .await
        .unwrap();

        type LegacyRow = (
            i64,
            String,
            String,
            String,
            String,
            String,
            String,
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let legacy_sql = "SELECT id, account_id, workspace_id, dedupe_key, kind, payload,
            available_at, attempts, claim_token, claim_until, completed_at, last_error
            FROM native_outbox ORDER BY id";
        let before: Vec<LegacyRow> = sqlx::query_as(legacy_sql).fetch_all(&pool).await.unwrap();
        let goose_before: Vec<(i64, i64, i64, Option<String>)> = sqlx::query_as(
            "SELECT id, version_id, is_applied, tstamp FROM goose_db_version ORDER BY id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let native_before: Vec<(i64, String)> = sqlx::query_as(
            "SELECT version, applied_at FROM native_schema_version ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        migrate(&pool).await.unwrap();
        let after: Vec<LegacyRow> = sqlx::query_as(legacy_sql).fetch_all(&pool).await.unwrap();
        let goose_after: Vec<(i64, i64, i64, Option<String>)> = sqlx::query_as(
            "SELECT id, version_id, is_applied, tstamp FROM goose_db_version ORDER BY id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let native_after: Vec<(i64, String)> = sqlx::query_as(
            "SELECT version, applied_at FROM native_schema_version ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(after, before);
        assert_eq!(goose_after, goose_before);
        assert_eq!(&native_after[..native_before.len()], native_before);

        let versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            versions,
            vec![
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
                24, 25, 26, 27, 28, 29, 30, 31, 32,
            ]
        );
        let existing: (String, String, String) = sqlx::query_as(
            "SELECT dedupe_key, kind, payload FROM native_outbox WHERE dedupe_key = 'existing'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            existing,
            (
                "existing".to_owned(),
                "schedule_run".to_owned(),
                "{}".to_owned()
            )
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'native_function_event_dedupe'",
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            1
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn v25_store_upgrade_rebuilds_schedule_lookup_index_for_rerun_sources() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql(GOOSE_LEDGER).execute(&pool).await.unwrap();
        for migration in &MIGRATIONS {
            sqlx::raw_sql(sqlx::AssertSqlSafe(goose_up(migration.source).unwrap()))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "CREATE TABLE native_schema_version (
                 version INTEGER PRIMARY KEY NOT NULL,
                 applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
             )",
        )
        .execute(&pool)
        .await
        .unwrap();
        for migration in NATIVE_MIGRATIONS
            .iter()
            .filter(|migration| migration.version <= 25)
        {
            sqlx::raw_sql(sqlx::AssertSqlSafe(migration.source))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO native_schema_version (version) VALUES (?)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        let rerun_id = "01J7Y9W6GQ0000000000000003";
        sqlx::query(
            "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', 'schedule:rerun-upgrade', 'schedule_run', ?)",
        )
        .bind(
            serde_json::json!({
                "v": 3,
                "schedule": { "identity": { "runId": rerun_id } },
                "rerun": {}
            })
            .to_string(),
        )
        .execute(&pool)
        .await
        .unwrap();

        migrate(&pool).await.unwrap();
        let indexed_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox
             WHERE kind = 'schedule_run' AND CASE WHEN json_valid(payload) THEN CASE json_extract(payload, '$.v') WHEN 1 THEN json_extract(payload, '$.identity.runId') WHEN 2 THEN json_extract(payload, '$.identity.runId') WHEN 3 THEN json_extract(payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(payload, '$.schedule.identity.runId') END END = ?",
        )
        .bind(rerun_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(indexed_count, 1);
        let version: i64 = sqlx::query_scalar("SELECT MAX(version) FROM native_schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, 32);
        pool.close().await;
    }

    #[tokio::test]
    async fn upgrades_native_eighteen_with_direct_resume_and_session_ownership() {
        let directory = tempfile::tempdir().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("v18.sqlite"))
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        sqlx::raw_sql(GOOSE_LEDGER).execute(&pool).await.unwrap();
        for migration in &MIGRATIONS {
            sqlx::raw_sql(sqlx::AssertSqlSafe(goose_up(migration.source).unwrap()))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "CREATE TABLE native_schema_version (
                 version INTEGER PRIMARY KEY NOT NULL,
                 applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
             )",
        )
        .execute(&pool)
        .await
        .unwrap();
        for migration in NATIVE_MIGRATIONS
            .iter()
            .filter(|migration| migration.version <= 18)
        {
            sqlx::raw_sql(sqlx::AssertSqlSafe(migration.source))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO native_schema_version (version) VALUES (?)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::query(
            "INSERT INTO events
             (internal_id, account_id, workspace_id, received_at, event_id, event_name,
              event_data, event_user, event_v, event_ts)
             VALUES (?, 'account', 'workspace', '2026-12-27 00:00:00.123', 'event',
                     'example/event', '{\"value\":1}', '{}', 'v1', '2026-12-27 00:00:00.123')",
        )
        .bind([7_u8; 16].as_slice())
        .execute(&pool)
        .await
        .unwrap();
        let event_before: (Vec<u8>, Option<String>, String, String, String, String) =
            sqlx::query_as(
                "SELECT internal_id, event_v, event_data, event_user, event_ts, received_at
                 FROM events",
            )
            .fetch_one(&pool)
            .await
            .unwrap();

        migrate(&pool).await.unwrap();

        let event_after: (Vec<u8>, Option<String>, String, String, String, String) =
            sqlx::query_as(
                "SELECT internal_id, event_v, event_data, event_user, event_ts, received_at
                 FROM events",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(event_after, event_before);
        let version: i64 = sqlx::query_scalar("SELECT MAX(version) FROM native_schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, 32);
        for table in [
            "native_direct_event_deliveries",
            "native_direct_signal_receipts",
            "native_direct_store",
            "native_service_sessions",
            "native_run_trace_receipts",
        ] {
            let exists: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
            )
            .bind(table)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(exists, 1, "missing {table}");
        }
        pool.close().await;
    }

    #[tokio::test]
    async fn refuses_to_guess_native_version_when_its_ledger_is_missing() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        sqlx::query("DROP TABLE native_schema_version")
            .execute(&pool)
            .await
            .unwrap();

        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("native SQLite schema exists without its migration ledger"));
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'native_schema_version'",
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            0
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn refuses_unknown_native_version_without_rewriting_it() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        sqlx::query("INSERT INTO native_schema_version (version) VALUES (99)")
            .execute(&pool)
            .await
            .unwrap();

        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("native SQLite migration 99 is newer than this binary"));
        let version: i64 = sqlx::query_scalar(
            "SELECT version FROM native_schema_version ORDER BY version DESC LIMIT 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(version, 99);
        pool.close().await;
    }

    #[tokio::test]
    async fn rejects_unknown_goose_version_without_rewriting_it() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (99, 1)")
            .execute(&pool)
            .await
            .unwrap();

        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("newer than this binary"));
        let version: i64 =
            sqlx::query_scalar("SELECT version_id FROM goose_db_version ORDER BY id DESC LIMIT 1")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, 99);
        pool.close().await;
    }

    #[tokio::test]
    async fn refuses_an_empty_goose_ledger_over_existing_schema() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE goose_db_version (id INTEGER PRIMARY KEY, version_id INTEGER NOT NULL, is_applied INTEGER NOT NULL, tstamp TIMESTAMP)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE apps (id TEXT)")
            .execute(&pool)
            .await
            .unwrap();

        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("empty Goose migration ledger"));
        pool.close().await;
    }

    #[tokio::test]
    async fn refuses_ledger_without_goose_initial_row_without_rewriting_history() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        sqlx::query("DELETE FROM goose_db_version WHERE version_id = 0")
            .execute(&pool)
            .await
            .unwrap();
        let before: Vec<(i64, i64, i64)> =
            sqlx::query_as("SELECT id, version_id, is_applied FROM goose_db_version ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
        let error = migrate(&pool).await.unwrap_err();
        assert!(error.contains("initial version 0"), "{error}");
        let after: Vec<(i64, i64, i64)> =
            sqlx::query_as("SELECT id, version_id, is_applied FROM goose_db_version ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(before, after);
        pool.close().await;
    }

    #[tokio::test]
    async fn upgrades_goose_v2_without_rewriting_existing_rows_or_history() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql(GOOSE_LEDGER).execute(&pool).await.unwrap();
        for migration in MIGRATIONS.iter().take(2) {
            let up = goose_up(migration.source).unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(up))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::query(
            "INSERT INTO apps (id, name, sdk_language, sdk_version, metadata, status, checksum, url)
             VALUES ('legacy-app-id', 'legacy-app', 'js', 'v1', '{}', '', 'legacy-sum', 'http://legacy')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config)
             VALUES ('legacy-function-id', 'legacy-app-id', 'Legacy Function', 'legacy-fn', '{\"id\":\"legacy-fn\"}')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let history_before: Vec<(i64, i64, i64)> =
            sqlx::query_as("SELECT id, version_id, is_applied FROM goose_db_version ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();

        migrate(&pool).await.unwrap();

        let history_after: Vec<(i64, i64, i64)> =
            sqlx::query_as("SELECT id, version_id, is_applied FROM goose_db_version ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(&history_after[..history_before.len()], history_before);
        assert_eq!(
            history_after,
            vec![
                (1, 0, 1),
                (2, 1, 1),
                (3, 2, 1),
                (4, 3, 1),
                (5, 4, 1),
                (6, 5, 1)
            ]
        );
        let app_name: String =
            sqlx::query_scalar("SELECT name FROM apps WHERE id = 'legacy-app-id'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let function_config: String =
            sqlx::query_scalar("SELECT config FROM functions WHERE id = 'legacy-function-id'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(app_name, "legacy-app");
        assert_eq!(function_config, r#"{"id":"legacy-fn"}"#);
        pool.close().await;
    }

    #[tokio::test]
    async fn rejects_damaged_shapes_and_ledgers_without_repairing_them() {
        // Each case would previously pass name/version-only migration checks.
        let future_native_version_sql = format!(
            "INSERT INTO native_schema_version (version) VALUES ({})",
            super::latest_native_version() + 1
        );
        for (damage, diagnostic) in [
            (
                "CREATE TABLE native_event_receipts (id TEXT)",
                "unexpected native SQLite object native_event_receipts",
            ),
            (
                "ALTER TABLE native_outbox ADD COLUMN experimental TEXT",
                "native_outbox",
            ),
            (
                "DROP INDEX native_outbox_recovery_available_idx; CREATE INDEX native_outbox_recovery_available_idx ON native_outbox (id)",
                "native_outbox_recovery_available_idx",
            ),
            (
                "DROP TRIGGER native_outbox_prepared_immutable; CREATE TRIGGER native_outbox_prepared_immutable BEFORE UPDATE ON native_outbox BEGIN SELECT 1; END",
                "native_outbox_prepared_immutable",
            ),
            (
                "DELETE FROM native_schema_version WHERE version = 5",
                "gap at version 5",
            ),
            (
                "DELETE FROM native_schema_version WHERE version = 2",
                "gap at version 2",
            ),
            (
                "DELETE FROM goose_db_version WHERE version_id = 3",
                "gap at version 3",
            ),
            (
                "INSERT INTO native_schema_version (version) VALUES (0)",
                "invalid native",
            ),
            (
                "DROP INDEX native_function_event_dedupe_expiry_idx",
                "native_function_event_dedupe_expiry_idx",
            ),
            (
                "DROP INDEX native_operation_intents_unresolved; CREATE UNIQUE INDEX native_operation_intents_unresolved ON native_operation_intents (operation_id) WHERE state = 'pending'",
                "native_operation_intents_unresolved",
            ),
            (
                "DROP TRIGGER native_operation_intents_no_delete; CREATE TRIGGER native_operation_intents_no_delete BEFORE DELETE ON native_operation_intents BEGIN SELECT 1; END",
                "native_operation_intents_no_delete",
            ),
            // Exact final-02 experimental native-4 shape: it lacks both
            // insertion guards or the new UPDATE guard. Refuse it without a same-version rewrite.
            (
                "DROP TRIGGER native_operation_intents_retain_source_insert; DROP TRIGGER native_operation_intents_retain_run_insert; DROP TRIGGER native_operation_intents_retain_run_update",
                "native_operation_intents_retain_run_insert",
            ),
            (
                "DROP TRIGGER native_operation_intents_retain_source_insert; CREATE TRIGGER native_operation_intents_retain_source_insert BEFORE INSERT ON native_outbox BEGIN SELECT 1; END",
                "native_operation_intents_retain_source_insert",
            ),
            (
                "DROP TRIGGER native_operation_intents_retain_run_insert; CREATE TRIGGER native_operation_intents_retain_run_insert AFTER INSERT ON native_run_status BEGIN SELECT 1; END",
                "native_operation_intents_retain_run_insert",
            ),
            // Exact final-03 trigger shape: old source BEFORE INSERT plus no
            // run UPDATE guard. Never repair an applied experimental v4 in place.
            (
                "DROP TRIGGER native_operation_intents_retain_run_update;
                 DROP TRIGGER native_operation_intents_retain_source_insert;
                 CREATE TRIGGER native_operation_intents_retain_source_insert
                 BEFORE INSERT ON native_outbox
                 WHEN EXISTS (
                     SELECT 1 FROM native_outbox o
                     JOIN native_operation_intents i ON i.source_outbox_id = o.id
                     WHERE o.id = NEW.id OR o.dedupe_key = NEW.dedupe_key
                 )
                 BEGIN
                     SELECT RAISE(ABORT, 'native operation source must be retained');
                 END",
                "native_operation_intents_retain_run_update",
            ),
            (
                "DROP TRIGGER native_operation_intents_retain_run_update; CREATE TRIGGER native_operation_intents_retain_run_update AFTER UPDATE ON native_run_status BEGIN SELECT 1; END",
                "native_operation_intents_retain_run_update",
            ),
            (
                "ALTER TABLE native_operation_intents ADD COLUMN experimental TEXT",
                "native_operation_intents",
            ),
            (future_native_version_sql.as_str(), "newer than this binary"),
            ("ALTER TABLE events ADD COLUMN experimental TEXT", "events"),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let pool = SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(
                    sqlx::sqlite::SqliteConnectOptions::new()
                        .filename(directory.path().join("damaged.sqlite"))
                        .create_if_missing(true),
                )
                .await
                .unwrap();
            migrate(&pool).await.unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(damage))
                .execute(&pool)
                .await
                .unwrap();
            let before: Vec<(String, String, Option<String>)> =
                sqlx::query_as("SELECT type, name, sql FROM sqlite_master ORDER BY type, name")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            let ledger_before: Vec<i64> =
                sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            let error = migrate(&pool).await.expect_err(damage);
            assert!(error.contains(diagnostic), "{damage}: {error}");
            let after: Vec<(String, String, Option<String>)> =
                sqlx::query_as("SELECT type, name, sql FROM sqlite_master ORDER BY type, name")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            let ledger_after: Vec<i64> =
                sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(after, before, "{damage}");
            assert_eq!(ledger_after, ledger_before, "{damage}");
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn validates_prepared_content_and_partial_pairs_on_reopen() {
        for partial in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let options = sqlx::sqlite::SqliteConnectOptions::new()
                .filename(directory.path().join("witness.sqlite"))
                .create_if_missing(true);
            let pool = SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(options.clone())
                .await
                .unwrap();
            migrate(&pool).await.unwrap();
            // Reproduce corrupt/experimental persisted data; schema remains
            // intact, so merely comparing CHECK definitions cannot catch this.
            sqlx::query("PRAGMA ignore_check_constraints = ON")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO native_outbox
                (account_id, workspace_id, dedupe_key, kind, payload, prepared_payload, prepared_sha256)
                VALUES ('a', 'w', 'corrupt', 'schedule_run', 'old unversioned bytes', '{}', ?)")
                .bind(if partial { None } else { Some("0".repeat(64)) })
                .execute(&pool).await.unwrap();
            pool.close().await;
            let reopened = SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(options)
                .await
                .unwrap();
            let error = migrate(&reopened).await.unwrap_err();
            assert!(
                error.contains("invalid prepared payload/SHA-256 pair"),
                "{error}"
            );
            let source: String = sqlx::query_scalar("SELECT payload FROM native_outbox")
                .fetch_one(&reopened)
                .await
                .unwrap();
            assert_eq!(source, "old unversioned bytes");
            reopened.close().await;
        }
    }
    #[tokio::test]
    async fn native_three_to_four_preserves_all_prior_rows_schema_and_goose_history() {
        let directory = tempfile::tempdir().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("native-three.sqlite"))
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        sqlx::raw_sql(GOOSE_LEDGER).execute(&pool).await.unwrap();
        for migration in &MIGRATIONS {
            sqlx::raw_sql(sqlx::AssertSqlSafe(goose_up(migration.source).unwrap()))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql("CREATE TABLE native_schema_version (version INTEGER PRIMARY KEY NOT NULL, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)").execute(&pool).await.unwrap();
        for migration in NATIVE_MIGRATIONS.iter().filter(|m| m.version <= 3) {
            sqlx::raw_sql(sqlx::AssertSqlSafe(migration.source))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO native_schema_version (version) VALUES (?)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql("INSERT INTO native_run_status (run_id,function_id,event_internal_id,status,blocked_reason) VALUES (x'01010101010101010101010101010101','function',x'02020202020202020202020202020202','queued','preserved halt');
            INSERT INTO native_outbox (account_id,workspace_id,dedupe_key,kind,payload,attempts,claim_token,claim_until,claim_until_ms,had_unknown,last_error)
            VALUES ('a','w','old','schedule_run',' {\"raw\": 1e0 } ',7,'preserved-token','2031-01-01',1800000030000,1,'prior diagnostic');
            INSERT INTO native_finalizations (run_id,payload,match_evidence) VALUES (x'01010101010101010101010101010101','exact terminal bytes','exact old evidence');
            INSERT INTO native_recovery_blocks (resource_key,reason) VALUES ('old resource','old reason');
            INSERT INTO history (id, function_version, run_id, event_id, idempotency_key, type, attempt)
            VALUES (x'03030303030303030303030303030303', 1,
                    x'01010101010101010101010101010101', x'02020202020202020202020202020202',
                    'existing-history', 'FunctionStarted', 0);").execute(&pool).await.unwrap();
        // Nonempty opaque native-3 witness bytes are a migration fixture,
        // not native authority; the existing migrator checks their exact hash.
        sqlx::query("UPDATE native_outbox SET prepared_payload = ?, prepared_sha256 = ?")
            .bind(r#" { "old-native3-witness": 1e0 } "#)
            .bind("9c71d02a21a450f97992b7032aa3c0c60b4ec4861d4c9a0905a19e0f9a623ac8")
            .execute(&pool)
            .await
            .unwrap();
        let tables: Vec<String> = sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type='table' AND (name GLOB 'native_*' OR name = 'goose_db_version') AND name <> 'native_schema_version' ORDER BY name").fetch_all(&pool).await.unwrap();
        let mut before = Vec::new();
        let mut queries = Vec::new();
        for table in tables {
            let names: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
                    .bind(&table)
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            let quoted = names
                .iter()
                .map(|name| format!("quote(\"{}\")", name.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(",");
            // quote() distinguishes BLOB, TEXT, integer and NULL without changing bytes.
            let query = format!("SELECT json_array({quoted}) FROM \"{table}\" ORDER BY rowid");
            before.push(
                sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(query.clone()))
                    .fetch_all(&pool)
                    .await
                    .unwrap(),
            );
            queries.push(query);
        }
        let schema_before: Vec<(String,String)> = sqlx::query_as("SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' AND name <> 'history' ORDER BY name").fetch_all(&pool).await.unwrap();
        let native_before: Vec<(i64, String)> =
            sqlx::query_as("SELECT version,applied_at FROM native_schema_version ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        migrate(&pool).await.unwrap();
        for (query, expected) in queries.into_iter().zip(before) {
            let actual: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
                .fetch_all(&pool)
                .await
                .unwrap();
            assert_eq!(actual, expected);
        }
        for (name, original_sql) in schema_before {
            let current: String =
                sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE name = ?")
                    .bind(name)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(current, original_sql);
        }
        type PreservedHistory = (
            Vec<u8>,
            i64,
            Vec<u8>,
            Vec<u8>,
            String,
            String,
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let preserved_history: PreservedHistory = sqlx::query_as(
            "SELECT id, function_version, run_id, event_id, idempotency_key, type, attempt,
                    account_id, workspace_id, operation_key
             FROM history WHERE idempotency_key = 'existing-history'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(preserved_history.0, vec![3; 16]);
        assert_eq!(preserved_history.1, 1);
        assert_eq!(preserved_history.2, vec![1; 16]);
        assert_eq!(preserved_history.3, vec![2; 16]);
        assert_eq!(preserved_history.4, "existing-history");
        assert_eq!(preserved_history.5, "FunctionStarted");
        assert_eq!(preserved_history.6, 0);
        assert_eq!(preserved_history.7, None);
        assert_eq!(preserved_history.8, None);
        assert_eq!(preserved_history.9, None);
        let native_after: Vec<(i64, String)> =
            sqlx::query_as("SELECT version,applied_at FROM native_schema_version ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(&native_after[..3], native_before);
        assert_eq!(
            native_after.iter().map(|r| r.0).collect::<Vec<_>>(),
            [
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
                24, 25, 26, 27, 28, 29, 30, 31, 32,
            ]
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_operation_intents")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        migrate(&pool).await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn native_sixteen_to_seventeen_preserves_operations_children_and_large_state() {
        use native_step_state::operation::{
            MAX_OPERATION_BYTES, OperationKind, SourceAuthority, StorageEnvelopeV1, StoredOperation,
        };
        use native_step_state::schedule::{ScheduleSourceV1, prepare};
        use sha2::{Digest, Sha256};
        use uuid::Uuid;

        async fn rows(pool: &sqlx::SqlitePool, table: &str, order: &str) -> Vec<String> {
            let names: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
                    .bind(table)
                    .fetch_all(pool)
                    .await
                    .unwrap();
            let columns = names
                .iter()
                .map(|name| {
                    let quoted = name.replace('"', "\"\"");
                    format!(
                        "json_array(typeof(\"{quoted}\"), CASE WHEN typeof(\"{quoted}\")='blob' THEN hex(\"{quoted}\") ELSE quote(\"{quoted}\") END)"
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            let query = format!("SELECT json_array({columns}) FROM \"{table}\" ORDER BY {order}");
            sqlx::query_scalar(sqlx::AssertSqlSafe(query))
                .fetch_all(pool)
                .await
                .unwrap()
        }
        async fn insert_operation(
            pool: &sqlx::SqlitePool,
            operation: &StoredOperation,
            outbox: i64,
            supersedes: Option<&str>,
        ) {
            let envelope = operation.envelope();
            assert_eq!(envelope.kind, OperationKind::Claim);
            sqlx::query(
                "INSERT INTO native_operation_intents
                    (operation_id, kind, run_id, source_kind, source_reference,
                     source_outbox_id, schedule_sha256, operation_payload,
                     operation_sha256, send_deadline_ms, supersedes)
                 VALUES (?, 'claim', ?, 'schedule', ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&envelope.operation_id)
            .bind(envelope.source.run_id.as_slice())
            .bind(outbox.to_string())
            .bind(outbox)
            .bind(&envelope.source.schedule_sha256)
            .bind(operation.as_bytes())
            .bind(operation.sha256())
            .bind(envelope.send_deadline_ms)
            .bind(supersedes)
            .execute(pool)
            .await
            .unwrap();
        }

        let directory = tempfile::tempdir().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("native-sixteen.sqlite"))
                    .create_if_missing(true)
                    .foreign_keys(true),
            )
            .await
            .unwrap();
        sqlx::raw_sql(GOOSE_LEDGER).execute(&pool).await.unwrap();
        for migration in &MIGRATIONS {
            sqlx::raw_sql(sqlx::AssertSqlSafe(goose_up(migration.source).unwrap()))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql("CREATE TABLE native_schema_version (version INTEGER PRIMARY KEY NOT NULL, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)").execute(&pool).await.unwrap();
        for migration in NATIVE_MIGRATIONS.iter().filter(|m| m.version <= 16) {
            sqlx::raw_sql(sqlx::AssertSqlSafe(migration.source))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO native_schema_version (version) VALUES (?)")
                .bind(migration.version)
                .execute(&pool)
                .await
                .unwrap();
        }

        let mut envelope: StorageEnvelopeV1 = serde_json::from_slice(include_bytes!(
            "../../native-step-state/tests/fixtures/operation-storage-v1.json"
        ))
        .unwrap();
        let source =
            ScheduleSourceV1::from_bytes(envelope.source.source_payload.as_bytes()).unwrap();
        let prepared = prepare(&source, 1_700_000_000_000).unwrap();
        envelope.source.schedule_sha256 = prepared.digest().to_owned();
        let event_bytes = crate::run_status::ulid_bytes(&source.internal_event_id).unwrap();
        let function_run_rowid = sqlx::query(
            "INSERT INTO function_runs
                (run_id, function_id, function_version, event_id, workspace_id)
             VALUES (?, ?, 1, ?, ?)",
        )
        .bind(envelope.source.run_id.as_slice())
        .bind(&source.identity.function_id)
        .bind(event_bytes.as_slice())
        .bind(&source.identity.env_id)
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();
        let run_status_rowid = sqlx::query(
            "INSERT INTO native_run_status
                (run_id, function_id, event_internal_id, status)
             VALUES (?, ?, ?, 'queued')",
        )
        .bind(envelope.source.run_id.as_slice())
        .bind(&source.identity.function_id)
        .bind(event_bytes.as_slice())
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();
        let event_rowid = sqlx::query(
            "INSERT INTO events (internal_id, event_id, event_name, event_ts)
             VALUES (?, 'external', 'test/schedule', '2027-01-15 08:00:00')",
        )
        .bind(event_bytes.as_slice())
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();
        let outbox_id = sqlx::query(
            "INSERT INTO native_outbox
                (account_id, workspace_id, dedupe_key, kind, payload,
                 prepared_payload, prepared_sha256, outcome, completed_at)
             VALUES (?, ?, ?, 'schedule_run', ?, ?, ?, 'applied', '2027-01-15 08:00:00')",
        )
        .bind(&source.identity.account_id)
        .bind(&source.identity.env_id)
        .bind(format!("schedule:{}", source.identity.run_id))
        .bind(&envelope.source.source_payload)
        .bind(std::str::from_utf8(prepared.as_bytes()).unwrap())
        .bind(prepared.digest())
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();
        envelope.source.authority = SourceAuthority::Schedule { outbox_id };

        let old = StoredOperation::new(envelope.clone()).unwrap();
        insert_operation(&pool, &old, outbox_id, None).await;
        sqlx::query(
            "UPDATE native_operation_intents
             SET state = 'superseded', revision = 1, evidence = ?
             WHERE operation_id = ?",
        )
        .bind(&b"old operation evidence"[..])
        .bind(&old.envelope().operation_id)
        .execute(&pool)
        .await
        .unwrap();

        let mut replacement_envelope = envelope.clone();
        replacement_envelope.operation_id = Uuid::new_v4().to_string();
        replacement_envelope.send_deadline_ms += 30_000;
        let replacement = StoredOperation::new(replacement_envelope).unwrap();
        insert_operation(
            &pool,
            &replacement,
            outbox_id,
            Some(&old.envelope().operation_id),
        )
        .await;
        sqlx::query(
            "UPDATE native_operation_intents
             SET state = 'proven', revision = 1, evidence = ?
             WHERE operation_id = ?",
        )
        .bind(&b"replacement evidence"[..])
        .bind(&replacement.envelope().operation_id)
        .execute(&pool)
        .await
        .unwrap();

        let window_id = Uuid::new_v4().to_string();
        let series_id = Uuid::new_v4().to_string();
        let scheduled_at_ms = 1_800_000_000_000_i64;
        let claim_until_ms = scheduled_at_ms + 30_000;
        let claim_token = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO native_runtime_windows
                (window_id, series_id, ordinal, episode_key, previous_window_id,
                 run_id, run_status_rowid, function_run_rowid, event_rowid,
                 source_outbox_id, schedule_sha256, anchor_operation_id, lane,
                 cause, scheduled_at_ms, due_at_ms, state, revision)
             VALUES (?, ?, 0, ?, NULL, ?, ?, ?, ?, ?, ?, ?, 'sdk_http', 'initial',
                     ?, ?, 'scheduled', 0)",
        )
        .bind(&window_id)
        .bind(&series_id)
        .bind("a".repeat(64))
        .bind(envelope.source.run_id.as_slice())
        .bind(run_status_rowid)
        .bind(function_run_rowid)
        .bind(event_rowid)
        .bind(outbox_id)
        .bind(prepared.digest())
        .bind(&replacement.envelope().operation_id)
        .bind(scheduled_at_ms)
        .bind(scheduled_at_ms)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE native_runtime_windows
             SET state = 'claimed', revision = 1, claim_token = ?,
                 claimed_at_ms = ?, claim_until_ms = ?
             WHERE window_id = ?",
        )
        .bind(&claim_token)
        .bind(scheduled_at_ms)
        .bind(claim_until_ms)
        .bind(&window_id)
        .execute(&pool)
        .await
        .unwrap();
        let send_id = Uuid::new_v4().to_string();
        let descriptor = b"fixture SDK send descriptor";
        sqlx::query(
            "INSERT INTO native_send_claims
                (send_id, window_id, slot, lane, operation_id, descriptor,
                 descriptor_sha256, authorized_at_ms, revision)
             VALUES (?, ?, 1, 'sdk_http', NULL, ?, ?, ?, 0)",
        )
        .bind(&send_id)
        .bind(&window_id)
        .bind(&descriptor[..])
        .bind(format!("{:x}", Sha256::digest(descriptor)))
        .bind(scheduled_at_ms)
        .execute(&pool)
        .await
        .unwrap();

        let snapshot_tables = [
            ("native_operation_intents", "operation_id"),
            ("native_runtime_windows", "window_id"),
            ("native_send_claims", "send_id"),
            ("native_outbox", "id"),
            ("native_run_status", "run_id"),
            ("function_runs", "rowid"),
            ("events", "rowid"),
        ];
        let mut before = Vec::new();
        for (table, order) in snapshot_tables {
            before.push((table, order, rows(&pool, table, order).await));
        }

        migrate(&pool).await.unwrap();

        for (table, order, expected) in &before {
            assert_eq!(
                &rows(&pool, table, order).await,
                expected,
                "{table} rows changed during migration of direct ownership schemas"
            );
        }
        let versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            versions,
            vec![
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
                24, 25, 26, 27, 28, 29, 30, 31, 32,
            ]
        );
        let owner: (String, i64, String) = sqlx::query_as(
            "SELECT run_id, outbox_id, owner FROM native_run_owners WHERE outbox_id = ?",
        )
        .bind(outbox_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            owner,
            (source.identity.run_id.clone(), outbox_id, "legacy".into())
        );
        let triggers: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name IN (
                'native_operation_intents_insert_guard',
                'native_operation_intents_immutable',
                'native_operation_intents_no_delete',
                'native_operation_intents_retain_source',
                'native_operation_intents_retain_run',
                'native_operation_intents_retain_source_insert',
                'native_operation_intents_retain_run_insert',
                'native_operation_intents_retain_run_update',
                'native_runtime_insert',
                'native_send_insert'
             ) ORDER BY name",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            triggers,
            vec![
                "native_operation_intents_immutable",
                "native_operation_intents_insert_guard",
                "native_operation_intents_no_delete",
                "native_operation_intents_retain_run",
                "native_operation_intents_retain_run_insert",
                "native_operation_intents_retain_run_update",
                "native_operation_intents_retain_source",
                "native_operation_intents_retain_source_insert",
                "native_runtime_insert",
                "native_send_insert",
            ]
        );
        let operation_table: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'native_operation_intents'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(operation_table.contains("length(operation_payload) BETWEEN 1 AND 180355072"));
        let foreign_key_violations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pragma_foreign_key_check")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(foreign_key_violations, 0);
        let anchor: Option<String> = sqlx::query_scalar(
            "SELECT anchor_operation_id FROM native_runtime_windows WHERE window_id = ?",
        )
        .bind(&window_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            anchor.as_deref(),
            Some(replacement.envelope().operation_id.as_str())
        );
        let claim_window: String =
            sqlx::query_scalar("SELECT window_id FROM native_send_claims WHERE send_id = ?")
                .bind(&send_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(claim_window, window_id);

        let mut large_envelope = envelope.clone();
        large_envelope.operation_id = Uuid::new_v4().to_string();
        large_envelope.send_deadline_ms += 60_000;
        large_envelope.prestate = serde_json::to_string(&"x".repeat(5 * 1024 * 1024)).unwrap();
        let large = StoredOperation::new(large_envelope).unwrap();
        assert!(large.as_bytes().len() > 4 * 1024 * 1024);
        assert!(large.as_bytes().len() <= MAX_OPERATION_BYTES);
        insert_operation(&pool, &large, outbox_id, None).await;
        sqlx::query(
            "UPDATE native_operation_intents
             SET state = 'proven', revision = 1, evidence = ?
             WHERE operation_id = ?",
        )
        .bind(&b"large operation evidence"[..])
        .bind(&large.envelope().operation_id)
        .execute(&pool)
        .await
        .unwrap();
        let oversized_id = Uuid::new_v4().to_string();
        let error = sqlx::query(
            "INSERT INTO native_operation_intents
                (operation_id, kind, run_id, source_kind, source_reference,
                 source_outbox_id, schedule_sha256, operation_payload,
                 operation_sha256, send_deadline_ms, supersedes)
             VALUES (?, 'claim', ?, 'schedule', ?, ?, ?, zeroblob(180355073), ?, ?, NULL)",
        )
        .bind(&oversized_id)
        .bind(envelope.source.run_id.as_slice())
        .bind(outbox_id.to_string())
        .bind(outbox_id)
        .bind(&envelope.source.schedule_sha256)
        .bind("0".repeat(64))
        .bind(envelope.send_deadline_ms + 90_000)
        .execute(&pool)
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "{error}"
        );

        let mut halted_envelope = envelope.clone();
        halted_envelope.operation_id = Uuid::new_v4().to_string();
        halted_envelope.send_deadline_ms += 120_000;
        let halted = StoredOperation::new(halted_envelope).unwrap();
        insert_operation(&pool, &halted, outbox_id, None).await;
        sqlx::query(
            "UPDATE native_operation_intents
             SET state = 'halted', revision = 1, recovery_halt = 'fixture halt'
             WHERE operation_id = ?",
        )
        .bind(&halted.envelope().operation_id)
        .execute(&pool)
        .await
        .unwrap();
        migrate(&pool).await.unwrap();
        let stored_large_length: i64 = sqlx::query_scalar(
            "SELECT length(operation_payload) FROM native_operation_intents WHERE operation_id = ?",
        )
        .bind(&large.envelope().operation_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored_large_length, large.as_bytes().len() as i64);
        let foreign_key_violations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pragma_foreign_key_check")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(foreign_key_violations, 0);
        pool.close().await;
    }
}
