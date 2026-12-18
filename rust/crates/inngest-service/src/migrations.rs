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

const NATIVE_MIGRATIONS: [Migration; 16] = [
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

    validate_schema(transaction, latest, None).await?;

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

    validate_schema(transaction, 5, Some(latest)).await?;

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
    validate_schema(transaction, 5, Some(latest_native_version())).await?;
    crate::terminal_retention::validate_storage(transaction).await?;
    crate::runtime_accounting::validate_storage(transaction).await?;
    validate_prepared_witnesses(transaction).await?;
    crate::operation_store::validate_stored_operations(transaction)
        .await
        .map_err(|error| {
            format!("invalid native operation storage; offline repair is required: {error}")
        })
}

/// The newest native migration version this binary applies.
pub(crate) fn latest_native_version() -> i64 {
    NATIVE_MIGRATIONS
        .last()
        .expect("nonempty native migrations")
        .version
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
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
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
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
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
        for (damage, diagnostic) in [
            (
                "CREATE TABLE native_event_receipts (id TEXT)",
                "obsolete native_event_receipts",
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
            (
                "INSERT INTO native_schema_version (version) VALUES (17)",
                "newer than this binary",
            ),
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
            INSERT INTO native_recovery_blocks (resource_key,reason) VALUES ('old resource','old reason');").execute(&pool).await.unwrap();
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
        let schema_before: Vec<(String,String)> = sqlx::query_as("SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY name").fetch_all(&pool).await.unwrap();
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
        let native_after: Vec<(i64, String)> =
            sqlx::query_as("SELECT version,applied_at FROM native_schema_version ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(&native_after[..3], native_before);
        assert_eq!(
            native_after.iter().map(|r| r.0).collect::<Vec<_>>(),
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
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
}
