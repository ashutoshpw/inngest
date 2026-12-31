//! Transaction-owning authentication for sealed multiple-child deliveries.

use super::{
    authenticated_delivery::AuthenticatedDelivery,
    generated_delivery::{self, AckOutcome, ClaimOutcome},
};
use crate::postgres_terminal_store::PostgresTerminalError;
use sqlx::{Postgres, Transaction, postgres::PgPool};

#[derive(Clone, Debug)]
pub(crate) struct AuthenticatedMultipleChildrenDelivery {
    delivery: AuthenticatedDelivery,
}

impl AuthenticatedMultipleChildrenDelivery {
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

/// Claims and authenticates a multiple-child delivery in one PostgreSQL
/// transaction. Every generated index has a delivery receipt, including
/// deliveries whose child decisions were all deduplicated.
pub(crate) async fn claim_multiple_children_delivery(
    pool: &PgPool,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    now_ms: impl Fn() -> i64,
    lease_duration_ms: i64,
) -> Result<AuthenticatedMultipleChildrenDelivery, PostgresTerminalError> {
    let mut transaction = pool.begin().await?;
    let result = async {
        let lease = match generated_delivery::claim_multiple_children_delivery_in(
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
        let event_json = generated_delivery::read_multiple_children_claimed_payload_in(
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
        Ok(AuthenticatedMultipleChildrenDelivery { delivery })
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

/// Re-authenticates a live multiple-child claim and its exact original body.
pub(crate) async fn retry_and_prepare_multiple_children_delivery(
    pool: &PgPool,
    delivery: AuthenticatedMultipleChildrenDelivery,
    now_ms: impl Fn() -> i64,
) -> Result<AuthenticatedMultipleChildrenDelivery, PostgresTerminalError> {
    let mut transaction = pool.begin().await?;
    let result = async {
        let receipt = generated_delivery::retry_multiple_children_delivery_in(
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
        let event_json = generated_delivery::read_multiple_children_claimed_payload_in(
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
pub(crate) async fn acknowledge_multiple_children_delivery(
    pool: &PgPool,
    delivery: &AuthenticatedMultipleChildrenDelivery,
    now_ms: impl Fn() -> i64,
) -> Result<AckOutcome, PostgresTerminalError> {
    let mut transaction = pool.begin().await?;
    let result = generated_delivery::ack_multiple_children_delivery_in(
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
