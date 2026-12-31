//! Shared validated payload binding for authenticated generated deliveries.

use super::generated_delivery::DeliveryLease;
use crate::postgres_terminal_store::{PostgresTerminalError, digest};
use native_step_state::terminal::ProjectionEventV1;
use ulid::Ulid;

#[derive(Clone, Debug)]
pub(super) struct AuthenticatedDelivery {
    account_id: String,
    workspace_id: String,
    parent_run_id: [u8; 16],
    generated_index: u16,
    lease: DeliveryLease,
    event_json: String,
    event: serde_json::Value,
    event_internal_id: String,
    event_external_id: String,
    event_row_id: i64,
    delivery_sha256: String,
    event_ts_ms: i64,
}

impl AuthenticatedDelivery {
    pub(super) fn from_payload(
        lease: DeliveryLease,
        account_id: &str,
        workspace_id: &str,
        parent_run_id: [u8; 16],
        generated_index: u16,
        event_json: String,
    ) -> Result<Self, PostgresTerminalError> {
        let parsed_event = ProjectionEventV1::from_json(&event_json)
            .map_err(|_| PostgresTerminalError::Conflict)?;
        let event: serde_json::Value =
            serde_json::from_str(&event_json).map_err(|_| PostgresTerminalError::Conflict)?;
        if lease.receipt.generated_index != i32::from(generated_index)
            || digest(event_json.as_bytes()) != lease.receipt.delivery_sha256
            || parsed_event.id != lease.receipt.event_external_id
        {
            return Err(PostgresTerminalError::Conflict);
        }
        let event_internal_id = Ulid::from_bytes(lease.receipt.event_internal_id).to_string();
        Ok(Self {
            account_id: account_id.to_owned(),
            workspace_id: workspace_id.to_owned(),
            parent_run_id,
            generated_index,
            event_ts_ms: parsed_event.ts,
            event_external_id: lease.receipt.event_external_id.clone(),
            event_row_id: lease.receipt.event_row_id,
            delivery_sha256: lease.receipt.delivery_sha256.clone(),
            lease,
            event_json,
            event,
            event_internal_id,
        })
    }

    pub(super) fn validate_binding(
        &self,
        stored_event_json: &str,
    ) -> Result<(), PostgresTerminalError> {
        validate_delivery_binding(self, stored_event_json)
    }

    pub(super) fn account_id(&self) -> &str {
        &self.account_id
    }

    pub(super) fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    pub(super) fn parent_run_id(&self) -> [u8; 16] {
        self.parent_run_id
    }

    pub(super) fn generated_index(&self) -> u16 {
        self.generated_index
    }

    pub(super) fn lease(&self) -> &DeliveryLease {
        &self.lease
    }

    pub(super) fn lease_token(&self) -> uuid::Uuid {
        self.lease.token
    }

    pub(super) fn lease_generation(&self) -> i64 {
        self.lease.generation
    }

    pub(super) fn lease_until_ms(&self) -> i64 {
        self.lease.lease_until_ms
    }

    pub(super) fn event_json(&self) -> &str {
        &self.event_json
    }

    pub(super) fn event(&self) -> &serde_json::Value {
        &self.event
    }

    pub(super) fn event_internal_id(&self) -> &str {
        &self.event_internal_id
    }

    pub(super) fn event_external_id(&self) -> &str {
        &self.event_external_id
    }

    pub(super) fn event_row_id(&self) -> i64 {
        self.event_row_id
    }

    pub(super) fn delivery_sha256(&self) -> &str {
        &self.delivery_sha256
    }

    pub(super) fn event_ts_ms(&self) -> i64 {
        self.event_ts_ms
    }
}

fn validate_delivery_binding(
    delivery: &AuthenticatedDelivery,
    stored_event_json: &str,
) -> Result<(), PostgresTerminalError> {
    let parsed = ProjectionEventV1::from_json(delivery.event_json())
        .map_err(|_| PostgresTerminalError::Conflict)?;
    let event: serde_json::Value =
        serde_json::from_str(delivery.event_json()).map_err(|_| PostgresTerminalError::Conflict)?;
    let receipt = &delivery.lease().receipt;
    if stored_event_json != delivery.event_json()
        || receipt.generated_index != i32::from(delivery.generated_index())
        || receipt.event_external_id != delivery.event_external_id()
        || receipt.delivery_sha256 != delivery.delivery_sha256()
        || digest(delivery.event_json().as_bytes()) != delivery.delivery_sha256()
        || parsed.id != delivery.event_external_id()
        || parsed.ts != delivery.event_ts_ms()
        || event.get("id").and_then(serde_json::Value::as_str) != Some(delivery.event_external_id())
        || &event != delivery.event()
        || Ulid::from_string(delivery.event_internal_id())
            .map(|id| id.to_bytes())
            .ok()
            .as_ref()
            != Some(&receipt.event_internal_id)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}
