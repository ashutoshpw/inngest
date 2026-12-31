//! Test-only lease operations over the durable generated-event delivery state table.
//!
//! These operations preserve source-first authentication and are not runtime APIs.

use super::{
    PostgresTerminalError, generated_event_delivery_receipt_for_test_in,
    generated_multiple_children_delivery_receipt_for_test_in,
    generated_single_child_delivery_receipt_for_test_in,
};
use crate::postgres_event_delivery::PostgresGeneratedEventDeliveryRepository;
use sqlx::{
    Row,
    postgres::{PgConnection, PgPool},
};
use uuid::Uuid;

const MAX_EXACT_MS: i64 = (1_i64 << 53) - 1;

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

/// Test fixtures share the production migration chain and lease state table.
pub(super) async fn migrate(pool: &PgPool) -> Result<(), String> {
    PostgresGeneratedEventDeliveryRepository::migrate(pool).await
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
        "INSERT INTO native_generated_event_delivery_leases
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
        "UPDATE native_generated_event_delivery_leases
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
        "UPDATE native_generated_event_delivery_leases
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
         FROM native_generated_event_delivery_leases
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
