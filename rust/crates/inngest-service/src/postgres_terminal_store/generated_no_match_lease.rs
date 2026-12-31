//! Test-only access to the production PostgreSQL generated-delivery lease API.

pub(super) use crate::postgres_history::generated_delivery::{
    AckOutcome, ClaimOutcome, DeliveryLease, ack_in, ack_multiple_children_delivery_in,
    ack_single_child_delivery_in, claim_in, claim_multiple_children_delivery_in,
    claim_single_child_delivery_in, migrate, read_claimed_payload_in,
    read_multiple_children_claimed_payload_in, read_single_child_claimed_payload_in, renew_in,
    renew_multiple_children_delivery_in, renew_single_child_delivery_in, retry_in,
    retry_multiple_children_delivery_in, retry_single_child_delivery_in,
};
