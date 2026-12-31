//! Transaction-owning authentication for sealed no-match generated deliveries.
//!
//! A delivery is returned only after the claim and exact payload have been
//! authenticated and the PostgreSQL transaction commits. Consumers can then
//! resolve targets and perform their external effects before issuing a separate
//! fenced acknowledgement.

use super::{
    authenticated_delivery::AuthenticatedDelivery,
    generated_delivery::{self, AckOutcome, ClaimOutcome},
};
use crate::postgres_terminal_store::PostgresTerminalError;
use sqlx::{Postgres, Transaction, postgres::PgPool};

#[derive(Clone, Debug)]
pub(crate) struct AuthenticatedNoMatchDelivery {
    delivery: AuthenticatedDelivery,
}

impl AuthenticatedNoMatchDelivery {
    pub(crate) fn account_id(&self) -> &str {
        self.delivery.account_id()
    }

    pub(crate) fn workspace_id(&self) -> &str {
        self.delivery.workspace_id()
    }

    pub(crate) fn parent_run_id(&self) -> [u8; 16] {
        self.delivery.parent_run_id()
    }

    pub(crate) fn generated_index(&self) -> u16 {
        self.delivery.generated_index()
    }

    pub(crate) fn lease_token(&self) -> uuid::Uuid {
        self.delivery.lease_token()
    }

    pub(crate) fn lease_generation(&self) -> i64 {
        self.delivery.lease_generation()
    }

    pub(crate) fn lease_until_ms(&self) -> i64 {
        self.delivery.lease_until_ms()
    }

    pub(crate) fn event_json(&self) -> &str {
        self.delivery.event_json()
    }

    pub(crate) fn event(&self) -> &serde_json::Value {
        self.delivery.event()
    }

    pub(crate) fn event_internal_id(&self) -> &str {
        self.delivery.event_internal_id()
    }

    pub(crate) fn event_external_id(&self) -> &str {
        self.delivery.event_external_id()
    }

    pub(crate) fn event_row_id(&self) -> i64 {
        self.delivery.event_row_id()
    }

    pub(crate) fn delivery_sha256(&self) -> &str {
        self.delivery.delivery_sha256()
    }

    pub(crate) fn event_ts_ms(&self) -> i64 {
        self.delivery.event_ts_ms()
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
        let delivery = AuthenticatedDelivery::from_payload(
            lease,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            event_json,
        )?;
        Ok(AuthenticatedNoMatchDelivery { delivery })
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
            delivery.delivery.account_id(),
            delivery.delivery.workspace_id(),
            delivery.delivery.parent_run_id(),
            delivery.delivery.generated_index(),
            delivery.delivery.lease_token(),
            delivery.delivery.lease_generation(),
            &now_ms,
        )
        .await?;
        if receipt != delivery.delivery.lease().receipt {
            return Err(PostgresTerminalError::Conflict);
        }
        let event_json = generated_delivery::read_claimed_payload_in(
            &mut transaction,
            delivery.delivery.account_id(),
            delivery.delivery.workspace_id(),
            delivery.delivery.parent_run_id(),
            delivery.delivery.generated_index(),
            delivery.delivery.lease_token(),
            delivery.delivery.lease_generation(),
            &now_ms,
        )
        .await?;
        delivery.delivery.validate_binding(&event_json)?;
        Ok(())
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

/// Fenced acknowledgement in a separate transaction after external effects.
pub(crate) async fn acknowledge_no_match_delivery(
    pool: &PgPool,
    delivery: &AuthenticatedNoMatchDelivery,
    now_ms: impl Fn() -> i64,
) -> Result<AckOutcome, PostgresTerminalError> {
    let mut transaction = pool.begin().await?;
    let result = generated_delivery::ack_in(
        &mut transaction,
        delivery.delivery.account_id(),
        delivery.delivery.workspace_id(),
        delivery.delivery.parent_run_id(),
        delivery.delivery.generated_index(),
        delivery.delivery.lease_token(),
        delivery.delivery.lease_generation(),
        &now_ms,
    )
    .await;

    match result {
        Ok(outcome) => {
            transaction.commit().await?;
            Ok(outcome)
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
