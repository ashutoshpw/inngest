//! Transaction-owning authentication for sealed no-match generated deliveries.
//!
//! A delivery is returned only after the claim and exact payload have been
//! authenticated and the PostgreSQL transaction commits. Consumers can then
//! resolve targets and perform their external effects before issuing a separate
//! fenced acknowledgement.

use super::generated_delivery::{self, ClaimOutcome, DeliveryLease};
use crate::postgres_terminal_store::{PostgresTerminalError, digest};
use native_step_state::terminal::ProjectionEventV1;
use sqlx::{Postgres, Transaction, postgres::PgPool};
use ulid::Ulid;

#[derive(Clone, Debug)]
pub(crate) struct AuthenticatedNoMatchDelivery {
    account_id: String,
    workspace_id: String,
    parent_run_id: [u8; 16],
    generated_index: u16,
    lease: DeliveryLease,
    event_json: String,
    event: serde_json::Value,
    event_internal_id: String,
    event_external_id: String,
    delivery_sha256: String,
    event_ts_ms: i64,
}

impl AuthenticatedNoMatchDelivery {
    pub(crate) fn account_id(&self) -> &str {
        &self.account_id
    }

    pub(crate) fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    pub(crate) fn parent_run_id(&self) -> [u8; 16] {
        self.parent_run_id
    }

    pub(crate) fn generated_index(&self) -> u16 {
        self.generated_index
    }

    pub(crate) fn lease_token(&self) -> uuid::Uuid {
        self.lease.token
    }

    pub(crate) fn lease_generation(&self) -> i64 {
        self.lease.generation
    }

    pub(crate) fn lease_until_ms(&self) -> i64 {
        self.lease.lease_until_ms
    }

    pub(crate) fn event_json(&self) -> &str {
        &self.event_json
    }

    pub(crate) fn event(&self) -> &serde_json::Value {
        &self.event
    }

    pub(crate) fn event_internal_id(&self) -> &str {
        &self.event_internal_id
    }

    pub(crate) fn event_external_id(&self) -> &str {
        &self.event_external_id
    }

    pub(crate) fn delivery_sha256(&self) -> &str {
        &self.delivery_sha256
    }

    pub(crate) fn event_ts_ms(&self) -> i64 {
        self.event_ts_ms
    }
}

/// Authenticates a no-match receipt, records a live claim, and validates its
/// exact stored body in one owned transaction. Busy and acknowledged receipts
/// are surfaced as conflicts because neither has a body available to deliver.
pub(crate) async fn claim_no_match_delivery(
    pool: &PgPool,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    now_ms: impl Fn() -> i64,
    lease_duration_ms: i64,
) -> Result<AuthenticatedNoMatchDelivery, PostgresTerminalError> {
    let mut transaction = pool.begin().await?;
    let result = async {
        let lease = match generated_delivery::claim_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            &now_ms,
            lease_duration_ms,
        )
        .await?
        {
            ClaimOutcome::Claimed(lease) => lease,
            ClaimOutcome::Busy | ClaimOutcome::Acknowledged { .. } => {
                return Err(PostgresTerminalError::Conflict);
            }
        };
        let event_json = generated_delivery::read_claimed_payload_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            lease.token,
            lease.generation,
            &now_ms,
        )
        .await?;
        authenticated_from_payload(
            lease,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            event_json,
        )
    }
    .await;

    match result {
        Ok(delivery) => {
            transaction.commit().await?;
            Ok(delivery)
        }
        Err(error) => rollback(transaction, error).await,
    }
}

/// Re-authenticates a live no-match claim and its exact body in an owned
/// transaction. The original delivery is returned only after successful commit.
pub(crate) async fn retry_and_prepare_no_match_delivery(
    pool: &PgPool,
    delivery: AuthenticatedNoMatchDelivery,
    now_ms: impl Fn() -> i64,
) -> Result<AuthenticatedNoMatchDelivery, PostgresTerminalError> {
    let mut transaction = pool.begin().await?;
    let result = async {
        let receipt = generated_delivery::retry_in(
            &mut transaction,
            &delivery.account_id,
            &delivery.workspace_id,
            delivery.parent_run_id,
            delivery.generated_index,
            delivery.lease.token,
            delivery.lease.generation,
            &now_ms,
        )
        .await?;
        if receipt != delivery.lease.receipt {
            return Err(PostgresTerminalError::Conflict);
        }
        let event_json = generated_delivery::read_claimed_payload_in(
            &mut transaction,
            &delivery.account_id,
            &delivery.workspace_id,
            delivery.parent_run_id,
            delivery.generated_index,
            delivery.lease.token,
            delivery.lease.generation,
            &now_ms,
        )
        .await?;
        validate_delivery_binding(&delivery, &event_json)
    }
    .await;

    match result {
        Ok(()) => {
            transaction.commit().await?;
            Ok(delivery)
        }
        Err(error) => rollback(transaction, error).await,
    }
}

async fn rollback<T>(
    transaction: Transaction<'_, Postgres>,
    error: PostgresTerminalError,
) -> Result<T, PostgresTerminalError> {
    match transaction.rollback().await {
        Ok(()) => Err(error),
        Err(rollback_error) => Err(PostgresTerminalError::Sql(rollback_error)),
    }
}

fn authenticated_from_payload(
    lease: DeliveryLease,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    event_json: String,
) -> Result<AuthenticatedNoMatchDelivery, PostgresTerminalError> {
    let parsed_event =
        ProjectionEventV1::from_json(&event_json).map_err(|_| PostgresTerminalError::Conflict)?;
    let event: serde_json::Value =
        serde_json::from_str(&event_json).map_err(|_| PostgresTerminalError::Conflict)?;
    if lease.receipt.generated_index != i32::from(generated_index)
        || digest(event_json.as_bytes()) != lease.receipt.delivery_sha256
        || parsed_event.id != lease.receipt.event_external_id
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let event_internal_id = Ulid::from_bytes(lease.receipt.event_internal_id).to_string();
    Ok(AuthenticatedNoMatchDelivery {
        account_id: account_id.to_owned(),
        workspace_id: workspace_id.to_owned(),
        parent_run_id,
        generated_index,
        event_ts_ms: parsed_event.ts,
        event_external_id: lease.receipt.event_external_id.clone(),
        delivery_sha256: lease.receipt.delivery_sha256.clone(),
        lease,
        event_json,
        event,
        event_internal_id,
    })
}

fn validate_delivery_binding(
    delivery: &AuthenticatedNoMatchDelivery,
    stored_event_json: &str,
) -> Result<(), PostgresTerminalError> {
    let parsed = ProjectionEventV1::from_json(&delivery.event_json)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    let event: serde_json::Value =
        serde_json::from_str(&delivery.event_json).map_err(|_| PostgresTerminalError::Conflict)?;
    if stored_event_json != delivery.event_json
        || delivery.lease.receipt.generated_index != i32::from(delivery.generated_index)
        || delivery.lease.receipt.event_external_id != delivery.event_external_id
        || delivery.lease.receipt.delivery_sha256 != delivery.delivery_sha256
        || digest(delivery.event_json.as_bytes()) != delivery.delivery_sha256
        || parsed.id != delivery.event_external_id
        || parsed.ts != delivery.event_ts_ms
        || event.get("id").and_then(serde_json::Value::as_str)
            != Some(delivery.event_external_id.as_str())
        || event != delivery.event
        || Ulid::from_string(&delivery.event_internal_id)
            .map(|id| id.to_bytes())
            .ok()
            .as_ref()
            != Some(&delivery.lease.receipt.event_internal_id)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}
