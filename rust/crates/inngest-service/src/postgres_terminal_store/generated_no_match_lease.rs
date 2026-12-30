//! Opt-in test lease state attached to authenticated, sealed generated-event receipts.
//!
//! This module is compiled only with the PostgreSQL terminal tests. It has no
//! runtime or consumer wiring.

use super::{
    PostgresTerminalError, generated_event_delivery_receipt_for_test_in,
    generated_multiple_children_delivery_receipt_for_test_in,
    generated_single_child_delivery_receipt_for_test_in,
};
use crate::postgres_event_delivery::PostgresGeneratedEventDeliveryRepository;
use sha2::{Digest, Sha256};
use sqlx::{
    Row,
    postgres::{PgConnection, PgPool},
};
use uuid::Uuid;

const MIGRATION_VERSION: i64 = 1;
const MIGRATION_SQL: &str =
    include_str!("../../postgres_migrations/000010_native_no_match_delivery_lease_test.sql");
const MAX_EXACT_MS: i64 = (1_i64 << 53) - 1;
const MIGRATION_LOCK_CLASS: i32 = 1_229_866_567;
const MIGRATION_LOCK_ID: i32 = 1_163_156_820;
type LeaseIndexRow = (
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
type LeaseColumnRow = (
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct DeliveryLease {
    pub(super) receipt: crate::postgres_event_delivery::GeneratedEventDeliveryReceipt,
    pub(super) token: Uuid,
    pub(super) generation: i64,
    pub(super) lease_until_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum ClaimOutcome {
    Claimed(DeliveryLease),
    Busy,
    Acknowledged { generation: i64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AckOutcome {
    Acknowledged,
    AlreadyAcknowledged,
}

#[derive(Clone, Copy)]
enum ReceiptSealKind {
    NoMatch,
    SingleChild,
    MultipleChildren,
}

struct AuthorizedReceipt {
    receipt_id: i64,
    receipt: crate::postgres_event_delivery::GeneratedEventDeliveryReceipt,
}

/// Installs the lease table through its own checksummed ledger. This is called
/// explicitly by PostgreSQL tests and is not part of application startup.
pub(super) async fn migrate(pool: &PgPool) -> Result<(), String> {
    PostgresGeneratedEventDeliveryRepository::migrate(pool).await?;
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| format!("could not begin no-match lease test migration: {error}"))?;
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(MIGRATION_LOCK_CLASS)
        .bind(MIGRATION_LOCK_ID)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| format!("could not lock no-match lease test migration: {error}"))?;

    let ledger_exists: bool = sqlx::query_scalar(
        "SELECT to_regclass('inngest_rust_no_match_delivery_lease_test_migrations') IS NOT NULL",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| format!("could not inspect no-match lease test migration ledger: {error}"))?;
    if !ledger_exists {
        let artifacts: bool = sqlx::query_scalar(
            "SELECT to_regclass('native_no_match_delivery_lease_test') IS NOT NULL",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| format!("could not inspect no-match lease test schema: {error}"))?;
        if artifacts {
            return Err(
                "unversioned no-match lease test schema exists; refusing to adopt it".into(),
            );
        }
        sqlx::raw_sql(
            "CREATE TABLE inngest_rust_no_match_delivery_lease_test_migrations (
                version BIGINT PRIMARY KEY,
                checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
        )
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            format!("could not create no-match lease test migration ledger: {error}")
        })?;
    }

    let migrations: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT version, checksum
         FROM inngest_rust_no_match_delivery_lease_test_migrations ORDER BY version",
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| format!("could not read no-match lease test migration ledger: {error}"))?;
    if migrations
        .iter()
        .any(|(version, _)| *version > MIGRATION_VERSION)
    {
        return Err("no-match lease test schema is newer than this test binary".into());
    }
    if migrations
        .iter()
        .any(|(version, _)| *version != MIGRATION_VERSION)
    {
        return Err("no-match lease test migration ledger has a version gap".into());
    }
    let checksum = Sha256::digest(MIGRATION_SQL.as_bytes()).to_vec();
    match migrations.as_slice() {
        [] => {
            sqlx::raw_sql(sqlx::AssertSqlSafe(MIGRATION_SQL))
                .execute(&mut *transaction)
                .await
                .map_err(|error| format!("no-match lease test migration failed: {error}"))?;
            sqlx::query(
                "INSERT INTO inngest_rust_no_match_delivery_lease_test_migrations
                 (version, checksum) VALUES ($1, $2)",
            )
            .bind(MIGRATION_VERSION)
            .bind(checksum)
            .execute(&mut *transaction)
            .await
            .map_err(|error| format!("could not record no-match lease test migration: {error}"))?;
        }
        [(version, stored)] if *version == MIGRATION_VERSION && *stored == checksum => {}
        [(version, _)] if *version == MIGRATION_VERSION => {
            return Err("no-match lease test migration checksum changed".into());
        }
        _ => return Err("no-match lease test migration ledger is incomplete".into()),
    }
    validate_schema(&mut transaction).await?;
    transaction
        .commit()
        .await
        .map_err(|error| format!("could not commit no-match lease test migration: {error}"))
}

async fn validate_schema(connection: &mut PgConnection) -> Result<(), String> {
    let table_matches: bool = sqlx::query_scalar(
        "SELECT COALESCE((
             SELECT relkind = 'r' AND relpersistence = 'p'
             FROM pg_class
             WHERE oid = to_regclass('native_no_match_delivery_lease_test')
         ), FALSE)",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| format!("could not validate no-match lease test table: {error}"))?;
    if !table_matches {
        return Err("no-match lease test schema does not match its migration".into());
    }

    let columns: Vec<LeaseColumnRow> = sqlx::query_as(
        "SELECT column_name, data_type, character_maximum_length, is_nullable,
                column_default, is_identity, identity_generation, is_generated,
                generation_expression
         FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND table_name = 'native_no_match_delivery_lease_test'
         ORDER BY ordinal_position",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate no-match lease test columns: {error}"))?;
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
            "no-match lease test schema does not match its migration (columns: {columns:?})"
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
           AND relation.relname = 'native_no_match_delivery_lease_test'
         ORDER BY constraint_row.conname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate no-match lease test constraints: {error}"))?;
    let expected_constraints = [
        (
            "native_no_match_delivery_lease_test_generated_index_check",
            "c",
            "check((generated_index>=0))",
        ),
        (
            "native_no_match_delivery_lease_test_generation_check",
            "c",
            "check((generation>=0))",
        ),
        (
            "native_no_match_delivery_lease_test_identity_key",
            "u",
            "unique(account_id,workspace_id,parent_run_id,generated_index)",
        ),
        (
            "native_no_match_delivery_lease_test_lease_token_key",
            "u",
            "unique(lease_token)",
        ),
        (
            "native_no_match_delivery_lease_test_parent_run_id_check",
            "c",
            "check((octet_length(parent_run_id)=16))",
        ),
        (
            "native_no_match_delivery_lease_test_pkey",
            "p",
            "primarykey(receipt_id)",
        ),
        (
            "native_no_match_delivery_lease_test_receipt_id_fkey",
            "f",
            "foreignkey(receipt_id)referencesnative_generated_event_deliveries(id)ondeleterestrict",
        ),
        (
            "native_no_match_delivery_lease_test_receipt_identity_fkey",
            "f",
            "foreignkey(account_id,workspace_id,parent_run_id,generated_index)referencesnative_generated_event_deliveries(account_id,workspace_id,parent_run_id,generated_index)ondeleterestrict",
        ),
        (
            "native_no_match_delivery_lease_test_state_check",
            "c",
            "check((((generation=0)and(lease_tokenisnull)and(lease_until_msisnull)and(acknowledged_at_msisnull))or((generation>0)and(lease_tokenisnotnull)and((lease_until_ms>=0)and(lease_until_ms<='9007199254740991'::bigint))and((acknowledged_at_msisnull)or((acknowledged_at_ms>=0)and(acknowledged_at_ms<=(lease_until_ms-1)))))))",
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
                                && normalize_catalog_definition(definition) == *expected_definition
                        },
                    )
            },
        );
    if !constraints_match {
        return Err(format!(
            "no-match lease test schema does not match its migration (constraints: {constraints:?})"
        ));
    }

    let indexes: Vec<LeaseIndexRow> = sqlx::query_as(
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
           AND table_relation.relname = 'native_no_match_delivery_lease_test'
         ORDER BY index_relation.relname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| format!("could not validate no-match lease test indexes: {error}"))?;
    let expected_indexes = [
        (
            "native_no_match_delivery_lease_test_identity_key",
            false,
            vec![
                "account_id",
                "workspace_id",
                "parent_run_id",
                "generated_index",
            ],
        ),
        (
            "native_no_match_delivery_lease_test_lease_token_key",
            false,
            vec!["lease_token"],
        ),
        (
            "native_no_match_delivery_lease_test_pkey",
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
            "no-match lease test schema does not match its migration (indexes: {indexes:?})"
        ));
    }
    Ok(())
}

fn normalize_catalog_definition(definition: &str) -> String {
    definition
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .map(|character| character.to_ascii_lowercase())
        .collect()
}

/// Claims a receipt after authenticating the sealed terminal in the caller's
/// transaction. The first state row is inserted only after that proof succeeds.
pub(super) async fn claim_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    now_ms: impl FnOnce() -> i64,
    lease_duration_ms: i64,
) -> Result<ClaimOutcome, PostgresTerminalError> {
    claim_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::NoMatch,
        now_ms,
        lease_duration_ms,
    )
    .await
}

pub(super) async fn claim_single_child_delivery_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    now_ms: impl FnOnce() -> i64,
    lease_duration_ms: i64,
) -> Result<ClaimOutcome, PostgresTerminalError> {
    claim_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::SingleChild,
        now_ms,
        lease_duration_ms,
    )
    .await
}

pub(super) async fn claim_multiple_children_delivery_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    now_ms: impl FnOnce() -> i64,
    lease_duration_ms: i64,
) -> Result<ClaimOutcome, PostgresTerminalError> {
    claim_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::MultipleChildren,
        now_ms,
        lease_duration_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keep the exact tenant, seal, and lease inputs explicit.
async fn claim_for_seal_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    seal_kind: ReceiptSealKind,
    now_ms: impl FnOnce() -> i64,
    lease_duration_ms: i64,
) -> Result<ClaimOutcome, PostgresTerminalError> {
    let authorized = authenticate(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        seal_kind,
    )
    .await?;
    let run_id = parent_run_id.to_vec();

    sqlx::query(
        "INSERT INTO native_no_match_delivery_lease_test
            (receipt_id, account_id, workspace_id, parent_run_id, generated_index)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (receipt_id) DO NOTHING",
    )
    .bind(authorized.receipt_id)
    .bind(account_id)
    .bind(workspace_id)
    .bind(&run_id)
    .bind(i32::from(generated_index))
    .execute(&mut *connection)
    .await?;

    let state = select_state_for_update(
        connection,
        authorized.receipt_id,
        account_id,
        workspace_id,
        &run_id,
        generated_index,
    )
    .await?;
    let now_ms = now_ms();
    let lease_until_ms = checked_deadline(now_ms, lease_duration_ms)?;
    if state.acknowledged_at_ms.is_some() {
        return Ok(ClaimOutcome::Acknowledged {
            generation: state.generation,
        });
    }
    if state
        .lease_until_ms
        .is_some_and(|existing_until| existing_until > now_ms)
    {
        return Ok(ClaimOutcome::Busy);
    }
    let generation = state
        .generation
        .checked_add(1)
        .ok_or(PostgresTerminalError::Conflict)?;
    let token = Uuid::new_v4();
    let updated = sqlx::query(
        "UPDATE native_no_match_delivery_lease_test
         SET generation=$7, lease_token=$8, lease_until_ms=$9, acknowledged_at_ms=NULL
         WHERE receipt_id=$1 AND account_id=$2 AND workspace_id=$3
           AND parent_run_id=$4 AND generated_index=$5 AND generation=$6
           AND acknowledged_at_ms IS NULL
           AND (lease_until_ms IS NULL OR lease_until_ms <= $10)",
    )
    .bind(authorized.receipt_id)
    .bind(account_id)
    .bind(workspace_id)
    .bind(&run_id)
    .bind(i32::from(generated_index))
    .bind(state.generation)
    .bind(generation)
    .bind(token)
    .bind(lease_until_ms)
    .bind(now_ms)
    .execute(&mut *connection)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(ClaimOutcome::Claimed(DeliveryLease {
        receipt: authorized.receipt,
        token,
        generation,
        lease_until_ms,
    }))
}

/// Replays the authenticated receipt only while the exact claim generation is
/// still live. The deadline is not extended by retry.
#[allow(clippy::too_many_arguments)] // Keep tenant and receipt identity explicit at this test boundary.
pub(super) async fn retry_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<crate::postgres_event_delivery::GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    retry_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::NoMatch,
        token,
        generation,
        now_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keep tenant and receipt identity explicit at this test boundary.
pub(super) async fn retry_single_child_delivery_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<crate::postgres_event_delivery::GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    retry_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::SingleChild,
        token,
        generation,
        now_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keep tenant and receipt identity explicit at this test boundary.
pub(super) async fn retry_multiple_children_delivery_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<crate::postgres_event_delivery::GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    retry_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::MultipleChildren,
        token,
        generation,
        now_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keep tenant and receipt identity explicit at this test boundary.
async fn retry_for_seal_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    seal_kind: ReceiptSealKind,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<crate::postgres_event_delivery::GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    let authorized = authenticate(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        seal_kind,
    )
    .await?;
    let state = select_state_for_update(
        connection,
        authorized.receipt_id,
        account_id,
        workspace_id,
        &parent_run_id,
        generated_index,
    )
    .await?;
    let now_ms = now_ms();
    validate_now(now_ms)?;
    if state.acknowledged_at_ms.is_some()
        || state.lease_token != Some(token)
        || state.generation != generation
        || state.lease_until_ms.is_none_or(|until| now_ms >= until)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(authorized.receipt)
}

/// Acknowledges with a compare-and-set on tenant, receipt, token, generation,
/// and a strictly unexpired deadline. Repeating an already committed ack with
/// the same token and generation is safe after a lost response.
#[allow(clippy::too_many_arguments)] // Keep tenant and receipt identity explicit at this test boundary.
pub(super) async fn ack_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<AckOutcome, PostgresTerminalError> {
    ack_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::NoMatch,
        token,
        generation,
        now_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keep tenant and receipt identity explicit at this test boundary.
pub(super) async fn ack_single_child_delivery_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<AckOutcome, PostgresTerminalError> {
    ack_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::SingleChild,
        token,
        generation,
        now_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keep tenant and receipt identity explicit at this test boundary.
pub(super) async fn ack_multiple_children_delivery_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<AckOutcome, PostgresTerminalError> {
    ack_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::MultipleChildren,
        token,
        generation,
        now_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keep tenant and receipt identity explicit at this test boundary.
async fn ack_for_seal_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    seal_kind: ReceiptSealKind,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<AckOutcome, PostgresTerminalError> {
    let authorized = authenticate(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        seal_kind,
    )
    .await?;
    let run_id = parent_run_id.to_vec();
    let state = select_state_for_update(
        connection,
        authorized.receipt_id,
        account_id,
        workspace_id,
        &run_id,
        generated_index,
    )
    .await?;
    let now_ms = now_ms();
    validate_now(now_ms)?;
    if state.generation != generation || state.lease_token != Some(token) {
        return Err(PostgresTerminalError::Conflict);
    }
    if state.acknowledged_at_ms.is_some() {
        return Ok(AckOutcome::AlreadyAcknowledged);
    }
    let updated = sqlx::query(
        "UPDATE native_no_match_delivery_lease_test
         SET acknowledged_at_ms=$8
         WHERE receipt_id=$1 AND account_id=$2 AND workspace_id=$3
           AND parent_run_id=$4 AND generated_index=$5 AND lease_token=$6
           AND generation=$7 AND acknowledged_at_ms IS NULL AND lease_until_ms > $8",
    )
    .bind(authorized.receipt_id)
    .bind(account_id)
    .bind(workspace_id)
    .bind(&run_id)
    .bind(i32::from(generated_index))
    .bind(token)
    .bind(generation)
    .bind(now_ms)
    .execute(&mut *connection)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(AckOutcome::Acknowledged)
}

struct LeaseState {
    generation: i64,
    lease_token: Option<Uuid>,
    lease_until_ms: Option<i64>,
    acknowledged_at_ms: Option<i64>,
}

async fn select_state_for_update(
    connection: &mut PgConnection,
    receipt_id: i64,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: &[u8],
    generated_index: u16,
) -> Result<LeaseState, PostgresTerminalError> {
    let row = sqlx::query(
        "SELECT generation, lease_token, lease_until_ms, acknowledged_at_ms
         FROM native_no_match_delivery_lease_test
         WHERE receipt_id=$1 AND account_id=$2 AND workspace_id=$3
           AND parent_run_id=$4 AND generated_index=$5
         FOR UPDATE",
    )
    .bind(receipt_id)
    .bind(account_id)
    .bind(workspace_id)
    .bind(parent_run_id)
    .bind(i32::from(generated_index))
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    Ok(LeaseState {
        generation: row.try_get("generation")?,
        lease_token: row.try_get("lease_token")?,
        lease_until_ms: row.try_get("lease_until_ms")?,
        acknowledged_at_ms: row.try_get("acknowledged_at_ms")?,
    })
}

async fn authenticate(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    seal_kind: ReceiptSealKind,
) -> Result<AuthorizedReceipt, PostgresTerminalError> {
    let receipt = match seal_kind {
        ReceiptSealKind::NoMatch => {
            generated_event_delivery_receipt_for_test_in(
                connection,
                account_id,
                workspace_id,
                parent_run_id,
                generated_index,
            )
            .await?
        }
        ReceiptSealKind::SingleChild => {
            generated_single_child_delivery_receipt_for_test_in(
                connection,
                account_id,
                workspace_id,
                parent_run_id,
                generated_index,
            )
            .await?
        }
        ReceiptSealKind::MultipleChildren => {
            generated_multiple_children_delivery_receipt_for_test_in(
                connection,
                account_id,
                workspace_id,
                parent_run_id,
                generated_index,
            )
            .await?
        }
    };
    let row = sqlx::query(
        "SELECT id FROM native_generated_event_deliveries
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3
           AND generated_index=$4 AND event_row_id=$5 AND event_internal_id=$6
           AND event_external_id=$7 AND delivery_sha256=$8",
    )
    .bind(account_id)
    .bind(workspace_id)
    .bind(parent_run_id.as_slice())
    .bind(receipt.generated_index)
    .bind(receipt.event_row_id)
    .bind(receipt.event_internal_id.as_slice())
    .bind(&receipt.event_external_id)
    .bind(&receipt.delivery_sha256)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    Ok(AuthorizedReceipt {
        receipt_id: row.try_get("id")?,
        receipt,
    })
}

fn checked_deadline(now_ms: i64, lease_duration_ms: i64) -> Result<i64, PostgresTerminalError> {
    validate_now(now_ms)?;
    if !(1..=MAX_EXACT_MS).contains(&lease_duration_ms) {
        return Err(PostgresTerminalError::Conflict);
    }
    now_ms
        .checked_add(lease_duration_ms)
        .filter(|deadline| *deadline <= MAX_EXACT_MS)
        .ok_or(PostgresTerminalError::Conflict)
}

fn validate_now(now_ms: i64) -> Result<(), PostgresTerminalError> {
    if (0..=MAX_EXACT_MS).contains(&now_ms) {
        Ok(())
    } else {
        Err(PostgresTerminalError::Conflict)
    }
}
