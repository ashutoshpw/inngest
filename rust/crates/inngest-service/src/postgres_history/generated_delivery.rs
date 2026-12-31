//! Internal authenticated delivery receipts and lease state for PostgreSQL history.
//!
//! This module contains the read-only seal proof shared by production lease
//! operations and the test-only projection fixtures. It does not wire a consumer.
#![allow(dead_code)] // The state API is intentionally compiled before consumer wiring.

use crate::postgres_event_delivery::{
    GeneratedEventDeliveryError, GeneratedEventDeliveryReceipt,
    PostgresGeneratedEventDeliveryRepository,
};
use crate::postgres_terminal_store::{
    CancelPauseEvidence, Link, PostgresConfirmedTerminal, PostgresTerminalError, RetainedParent,
    TerminalProjectionEvidenceV1, TraceRef, consumed_cancel_rows, digest, expected_links,
    load_retained_parent, read_links, retained_parent_terminal_binding, source_outbox_id,
    terminal_write, verify_finished_trace,
};
use native_step_state::{
    finalizing::TerminalReceiptBinding,
    operation::{SourceAuthority, SourceFacts},
    terminal::{
        InternalSourceVersionedV2, ProjectionEventV1, TerminalPayload, TerminalProvenanceWire,
        TerminalStatus,
    },
};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use sqlx::postgres::PgPool;
use sqlx::{
    Row,
    postgres::{PgConnection, PgRow},
};
use ulid::Ulid;
use uuid::Uuid;

const MAX_INVENTORY_BYTES: i64 = crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64;
const MAX_INVENTORY_COUNT: i64 = MAX_INVENTORY_BYTES / 128;
const MAX_EXACT_MS: i64 = (1_i64 << 53) - 1;

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct NoMatchDecisionV1 {
    pub(crate) generated_index: u16,
    pub(crate) function_id: String,
    pub(crate) reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedDeliveryEvidenceV1 {
    pub(crate) generated_index: u16,
    pub(crate) event_row_id: i64,
    pub(crate) event_internal_id: String,
    pub(crate) event_external_id: String,
    pub(crate) delivery_sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedNoMatchEvidenceV1 {
    pub(crate) v: u32,
    pub(crate) terminal: TerminalProjectionEvidenceV1,
    pub(crate) registration_count: usize,
    pub(crate) inventory_sha256: String,
    pub(crate) decisions: Vec<NoMatchDecisionV1>,
    pub(crate) generated_events: Vec<GeneratedDeliveryEvidenceV1>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedChildDecisionV1 {
    pub(crate) generated_index: u16,
    pub(crate) function_id: String,
    pub(crate) disposition: String,
    pub(crate) matching_trigger_indices: Vec<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedChildReceiptV1 {
    pub(crate) generated_index: u16,
    pub(crate) function_id: String,
    pub(crate) event_row_id: i64,
    pub(crate) event_internal_id: String,
    pub(crate) event_external_id: String,
    pub(crate) run_id: String,
    pub(crate) function_run_row_id: i64,
    pub(crate) source_outbox_id: i64,
    pub(crate) source_sha256: String,
    pub(crate) schedule_sha256: String,
    pub(crate) queue_item_sha256: String,
    pub(crate) reservation_created_at_ms: i64,
    pub(crate) reservation_expires_at_ms: i64,
    pub(crate) available_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedSingleChildEvidenceV1 {
    pub(crate) v: u32,
    pub(crate) terminal: TerminalProjectionEvidenceV1,
    pub(crate) registration_count: usize,
    pub(crate) inventory_sha256: String,
    pub(crate) decisions: Vec<GeneratedChildDecisionV1>,
    pub(crate) generated_events: Vec<GeneratedDeliveryEvidenceV1>,
    pub(crate) child: GeneratedChildReceiptV1,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedReservationWinnerV1 {
    pub(crate) run_id: String,
    pub(crate) created_at_ms: i64,
    pub(crate) expires_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedMultipleChildDecisionV2 {
    pub(crate) generated_index: u16,
    pub(crate) function_id: String,
    pub(crate) disposition: String,
    pub(crate) matching_trigger_indices: Vec<u32>,
    pub(crate) dedupe_winner: Option<GeneratedReservationWinnerV1>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedMultipleChildrenEvidenceV2 {
    pub(crate) v: u32,
    pub(crate) terminal: TerminalProjectionEvidenceV1,
    pub(crate) registration_count: usize,
    pub(crate) inventory_sha256: String,
    pub(crate) decisions: Vec<GeneratedMultipleChildDecisionV2>,
    pub(crate) generated_events: Vec<GeneratedDeliveryEvidenceV1>,
    pub(crate) children: Vec<GeneratedChildReceiptV1>,
}

pub(crate) struct GeneratedChildSealValidation<'a> {
    pub(crate) terminal: &'a TerminalPayload,
    pub(crate) parent: &'a RetainedParent,
    pub(crate) receipt_id: i64,
    pub(crate) evidence: &'a GeneratedSingleChildEvidenceV1,
    pub(crate) evidence_bytes: &'a [u8],
    pub(crate) binding: &'a TerminalReceiptBinding,
    pub(crate) links: &'a [Link],
}

pub(crate) struct GeneratedMultipleChildrenSealValidation<'a> {
    pub(crate) terminal: &'a TerminalPayload,
    pub(crate) parent: &'a RetainedParent,
    pub(crate) receipt_id: i64,
    pub(crate) evidence: &'a GeneratedMultipleChildrenEvidenceV2,
    pub(crate) evidence_bytes: &'a [u8],
    pub(crate) binding: &'a TerminalReceiptBinding,
    pub(crate) links: &'a [Link],
}

pub(crate) struct GeneratedNoMatchSealValidation<'a> {
    pub(crate) terminal: &'a TerminalPayload,
    pub(crate) parent: &'a RetainedParent,
    pub(crate) receipt_id: i64,
    pub(crate) evidence: &'a GeneratedNoMatchEvidenceV1,
    pub(crate) evidence_bytes: &'a [u8],
    pub(crate) binding: &'a TerminalReceiptBinding,
    pub(crate) links: &'a [Link],
}

/// Reconstructs and verifies a sealed no-match delivery from retained PostgreSQL
/// state. The caller supplies only the tenant binding, parent run ID, and index;
/// terminal bytes and registration evidence always come from the sealed receipt.
pub(crate) async fn generated_event_delivery_receipt_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
) -> Result<GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    let run_id = Ulid::from_bytes(parent_run_id).to_string();
    let retained = sqlx::query(
        "SELECT o.id AS outbox_id, o.payload, o.prepared_sha256
         FROM native_run_owners ro
         JOIN native_outbox o ON o.id=ro.outbox_id
         WHERE ro.run_id=$1 AND ro.owner='direct' AND o.kind='schedule_run'
           AND o.account_id=$2 AND o.workspace_id=$3
         FOR UPDATE OF o,ro",
    )
    .bind(&run_id)
    .bind(account_id)
    .bind(workspace_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let outbox_id: i64 = retained.try_get("outbox_id")?;
    let source_payload: String = retained.try_get("payload")?;
    let schedule_sha256: Option<String> = retained.try_get("prepared_sha256")?;
    let schedule_sha256 = schedule_sha256.ok_or(PostgresTerminalError::Conflict)?;
    let facts = SourceFacts {
        authority: SourceAuthority::Schedule { outbox_id },
        run_id: parent_run_id,
        source_sha256: digest(source_payload.as_bytes()),
        source_payload,
        schedule_sha256,
    };
    let parent = load_retained_parent(connection, facts, None).await?;
    if parent.source.identity().account_id != account_id
        || parent.source.identity().env_id != workspace_id
        || parent.source.identity().run_id != run_id
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let pauses = consumed_cancel_rows(connection, &parent).await?;
    let run_status: String =
        sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=$1 FOR UPDATE")
            .bind(parent_run_id.as_slice())
            .fetch_optional(&mut *connection)
            .await?
            .ok_or(PostgresTerminalError::Conflict)?;
    let row = sqlx::query(
        "SELECT receipt_id,payload,payload_sha256,match_evidence,match_evidence_sha256,
                receipt_binding,receipt_binding_sha256
         FROM native_finalizations WHERE run_id=$1 FOR UPDATE",
    )
    .bind(parent_run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let receipt_id: i64 = row.try_get("receipt_id")?;
    lock_sealed_generated_no_match_anchor(connection, &parent_run_id, receipt_id).await?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let payload_sha256: String = row.try_get("payload_sha256")?;
    let binding = retained_parent_terminal_binding(&parent)?;
    let terminal = TerminalPayload::from_bytes(&payload, &payload_sha256, &binding)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    let (confirmed, delivery_receipts) =
        verify_generated_replay(connection, &terminal, &parent, &pauses, &run_status, row).await?;
    if !confirmed.replayed {
        return Err(PostgresTerminalError::Conflict);
    }
    delivery_receipts
        .into_iter()
        .find(|receipt| receipt.generated_index == i32::from(generated_index))
        .ok_or(PostgresTerminalError::Conflict)
}

/// Reconstructs a delivery from a sealed single-child terminal. The expected
/// seal schema is selected by this entry point because no-match and single-child
/// evidence both use version 1.
pub(crate) async fn generated_single_child_delivery_receipt_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
) -> Result<GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    generated_child_delivery_receipt_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        GeneratedChildSealKind::Single,
    )
    .await
}

/// Reconstructs a delivery from a sealed multiple-child terminal. Dedupe-only
/// deliveries are authenticated during replay but never grant child authority.
pub(crate) async fn generated_multiple_children_delivery_receipt_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
) -> Result<GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    generated_child_delivery_receipt_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        GeneratedChildSealKind::Multiple,
    )
    .await
}

#[derive(Clone, Copy)]
enum GeneratedChildSealKind {
    Single,
    Multiple,
}

#[derive(Clone, Copy)]
pub(crate) enum GeneratedChildCheckMode {
    SchedulingReady,
    DurableDeliveryLookup,
}

async fn generated_child_delivery_receipt_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    seal_kind: GeneratedChildSealKind,
) -> Result<GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    let run_id = Ulid::from_bytes(parent_run_id).to_string();
    let retained = sqlx::query(
        "SELECT o.id AS outbox_id, o.payload, o.prepared_sha256
         FROM native_run_owners ro
         JOIN native_outbox o ON o.id=ro.outbox_id
         WHERE ro.run_id=$1 AND ro.owner='direct' AND o.kind='schedule_run'
           AND o.account_id=$2 AND o.workspace_id=$3
         FOR UPDATE OF o,ro",
    )
    .bind(&run_id)
    .bind(account_id)
    .bind(workspace_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let outbox_id: i64 = retained.try_get("outbox_id")?;
    let source_payload: String = retained.try_get("payload")?;
    let schedule_sha256: Option<String> = retained.try_get("prepared_sha256")?;
    let schedule_sha256 = schedule_sha256.ok_or(PostgresTerminalError::Conflict)?;
    let facts = SourceFacts {
        authority: SourceAuthority::Schedule { outbox_id },
        run_id: parent_run_id,
        source_sha256: digest(source_payload.as_bytes()),
        source_payload,
        schedule_sha256,
    };
    let parent = load_retained_parent(connection, facts, None).await?;
    if parent.source.identity().account_id != account_id
        || parent.source.identity().env_id != workspace_id
        || parent.source.identity().run_id != run_id
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let pauses = consumed_cancel_rows(connection, &parent).await?;
    let run_status: String =
        sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=$1 FOR UPDATE")
            .bind(parent_run_id.as_slice())
            .fetch_optional(&mut *connection)
            .await?
            .ok_or(PostgresTerminalError::Conflict)?;
    let row = sqlx::query(
        "SELECT receipt_id,payload,payload_sha256,match_evidence,match_evidence_sha256,
                receipt_binding,receipt_binding_sha256
         FROM native_finalizations WHERE run_id=$1 FOR UPDATE",
    )
    .bind(parent_run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let receipt_id: i64 = row.try_get("receipt_id")?;
    lock_sealed_generated_no_match_anchor(connection, &parent_run_id, receipt_id).await?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let payload_sha256: String = row.try_get("payload_sha256")?;
    let binding = retained_parent_terminal_binding(&parent)?;
    let terminal = TerminalPayload::from_bytes(&payload, &payload_sha256, &binding)
        .map_err(|_| PostgresTerminalError::Conflict)?;

    let (confirmed, delivery_receipts) = match seal_kind {
        GeneratedChildSealKind::Single => {
            verify_generated_child_replay(
                connection,
                &terminal,
                &parent,
                &pauses,
                &run_status,
                row,
                GeneratedChildCheckMode::DurableDeliveryLookup,
            )
            .await?
        }
        GeneratedChildSealKind::Multiple => {
            verify_generated_multiple_children_replay(
                connection,
                &terminal,
                &parent,
                &pauses,
                &run_status,
                row,
                GeneratedChildCheckMode::DurableDeliveryLookup,
            )
            .await?
        }
    };
    if !confirmed.replayed {
        return Err(PostgresTerminalError::Conflict);
    }
    delivery_receipts
        .into_iter()
        .find(|receipt| receipt.generated_index == i32::from(generated_index))
        .ok_or(PostgresTerminalError::Conflict)
}

pub(crate) async fn lock_sealed_generated_no_match_anchor(
    connection: &mut PgConnection,
    parent_run_id: &[u8; 16],
    receipt_id: i64,
) -> Result<(), PostgresTerminalError> {
    let anchor = sqlx::query(
        "SELECT sealed,legacy_unknown FROM native_terminal_anchors
         WHERE run_id=$1 AND receipt_id=$2 FOR UPDATE",
    )
    .bind(parent_run_id.as_slice())
    .bind(receipt_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    if !anchor.try_get::<bool, _>("sealed")? || anchor.try_get::<bool, _>("legacy_unknown")? {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) fn validate_generated_child_evidence_shape(
    evidence: &GeneratedSingleChildEvidenceV1,
    generated_count: usize,
) -> Result<(), PostgresTerminalError> {
    if evidence.v != 1
        || generated_count == 0
        || evidence.generated_events.len() != generated_count
        || evidence.registration_count == 0
        || evidence.registration_count > usize::try_from(MAX_INVENTORY_COUNT).unwrap_or(0)
        || !is_sha256(&evidence.inventory_sha256)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let expected_pair_count = generated_count
        .checked_mul(evidence.registration_count)
        .filter(|count| {
            *count <= crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2
        })
        .ok_or(PostgresTerminalError::Conflict)?;
    if evidence.decisions.len() != expected_pair_count {
        return Err(PostgresTerminalError::Conflict);
    }
    let mut selected = 0;
    for index in 0..generated_count {
        let expected_index = u16::try_from(index).map_err(|_| PostgresTerminalError::Conflict)?;
        let start = index
            .checked_mul(evidence.registration_count)
            .ok_or(PostgresTerminalError::Conflict)?;
        let end = start
            .checked_add(evidence.registration_count)
            .ok_or(PostgresTerminalError::Conflict)?;
        let block = evidence
            .decisions
            .get(start..end)
            .ok_or(PostgresTerminalError::Conflict)?;
        if block.iter().any(|decision| {
            decision.generated_index != expected_index || decision.function_id.is_empty()
        }) || block
            .windows(2)
            .any(|pair| pair[0].function_id.as_bytes() >= pair[1].function_id.as_bytes())
        {
            return Err(PostgresTerminalError::Conflict);
        }
        for decision in block {
            match decision.disposition.as_str() {
                "no_matching_trigger" if decision.matching_trigger_indices.is_empty() => {}
                "scheduled_child" if !decision.matching_trigger_indices.is_empty() => {
                    selected += 1;
                    if expected_index != evidence.child.generated_index
                        || decision.function_id != evidence.child.function_id
                    {
                        return Err(PostgresTerminalError::Conflict);
                    }
                }
                _ => return Err(PostgresTerminalError::Conflict),
            }
            if decision
                .matching_trigger_indices
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
            {
                return Err(PostgresTerminalError::Conflict);
            }
        }
        let delivery = evidence
            .generated_events
            .get(index)
            .ok_or(PostgresTerminalError::Conflict)?;
        if delivery.generated_index != expected_index
            || delivery.event_row_id <= 0
            || !is_sha256(&delivery.delivery_sha256)
            || !is_canonical_ulid(&delivery.event_internal_id)
            || !is_canonical_ulid(&delivery.event_external_id)
        {
            return Err(PostgresTerminalError::Conflict);
        }
    }
    let child = &evidence.child;
    if selected != 1
        || usize::from(child.generated_index) >= generated_count
        || child.function_id.is_empty()
        || child.event_row_id <= 0
        || child.function_run_row_id <= 0
        || child.source_outbox_id <= 0
        || !is_canonical_ulid(&child.event_internal_id)
        || !is_canonical_ulid(&child.event_external_id)
        || !is_canonical_ulid(&child.run_id)
        || !is_sha256(&child.source_sha256)
        || !is_sha256(&child.schedule_sha256)
        || !is_sha256(&child.queue_item_sha256)
        || child.reservation_created_at_ms < 0
        || child.reservation_expires_at_ms <= child.reservation_created_at_ms
        || child.available_at_ms != child.reservation_created_at_ms
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let delivery = evidence
        .generated_events
        .get(usize::from(child.generated_index))
        .ok_or(PostgresTerminalError::Conflict)?;
    if delivery.event_row_id != child.event_row_id
        || delivery.event_internal_id != child.event_internal_id
        || delivery.event_external_id != child.event_external_id
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) fn validate_multiple_child_decision_matrix(
    decisions: &[GeneratedMultipleChildDecisionV2],
    generated_count: usize,
    registration_count: usize,
) -> Result<(), PostgresTerminalError> {
    let expected_count = generated_count
        .checked_mul(registration_count)
        .filter(|count| {
            *count <= crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2
        })
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    if registration_count == 0 || decisions.len() != expected_count {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    let mut matched = 0;
    for index in 0..generated_count {
        let generated_index =
            u16::try_from(index).map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
        let start = index
            .checked_mul(registration_count)
            .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
        let end = start
            .checked_add(registration_count)
            .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
        let block = decisions
            .get(start..end)
            .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
        if block.iter().any(|decision| {
            decision.generated_index != generated_index || decision.function_id.is_empty()
        }) || block
            .windows(2)
            .any(|pair| pair[0].function_id.as_bytes() >= pair[1].function_id.as_bytes())
        {
            return Err(PostgresTerminalError::UnsupportedTerminal);
        }
        for decision in block {
            match decision.disposition.as_str() {
                "skipped"
                    if decision.matching_trigger_indices.is_empty()
                        && decision.dedupe_winner.is_none() => {}
                "scheduled_child"
                    if !decision.matching_trigger_indices.is_empty()
                        && decision.dedupe_winner.is_none() =>
                {
                    matched += 1;
                }
                "deduplicated"
                    if !decision.matching_trigger_indices.is_empty()
                        && decision.dedupe_winner.is_some() =>
                {
                    matched += 1;
                }
                _ => return Err(PostgresTerminalError::UnsupportedTerminal),
            }
            if decision
                .matching_trigger_indices
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
            {
                return Err(PostgresTerminalError::UnsupportedTerminal);
            }
            if let Some(winner) = &decision.dedupe_winner
                && (!is_canonical_ulid(&winner.run_id)
                    || winner.created_at_ms < 0
                    || winner.expires_at_ms <= winner.created_at_ms
                    || winner.expires_at_ms > MAX_EXACT_MS)
            {
                return Err(PostgresTerminalError::UnsupportedTerminal);
            }
        }
    }
    if matched == 0 {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    Ok(())
}

pub(crate) fn validate_multiple_children_evidence_shape(
    evidence: &GeneratedMultipleChildrenEvidenceV2,
    generated_count: usize,
    finished_at_ms: i64,
) -> Result<(), PostgresTerminalError> {
    if evidence.v != 2
        || generated_count == 0
        || evidence.generated_events.len() != generated_count
        || evidence.registration_count == 0
        || evidence.registration_count > usize::try_from(MAX_INVENTORY_COUNT).unwrap_or(0)
        || !is_sha256(&evidence.inventory_sha256)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let expected_pair_count = generated_count
        .checked_mul(evidence.registration_count)
        .filter(|count| {
            *count <= crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2
        })
        .ok_or(PostgresTerminalError::Conflict)?;
    if evidence.decisions.len() != expected_pair_count {
        return Err(PostgresTerminalError::Conflict);
    }
    validate_multiple_child_decision_matrix(
        &evidence.decisions,
        generated_count,
        evidence.registration_count,
    )
    .map_err(|_| PostgresTerminalError::Conflict)?;

    for (index, delivery) in evidence.generated_events.iter().enumerate() {
        let generated_index = u16::try_from(index).map_err(|_| PostgresTerminalError::Conflict)?;
        if delivery.generated_index != generated_index
            || delivery.event_row_id <= 0
            || !is_sha256(&delivery.delivery_sha256)
            || !is_canonical_ulid(&delivery.event_internal_id)
            || !is_canonical_ulid(&delivery.event_external_id)
        {
            return Err(PostgresTerminalError::Conflict);
        }
    }

    let scheduled = evidence
        .decisions
        .iter()
        .filter(|decision| decision.disposition == "scheduled_child")
        .collect::<Vec<_>>();
    if scheduled.len() != evidence.children.len() {
        return Err(PostgresTerminalError::Conflict);
    }
    for (decision, child) in scheduled.iter().zip(&evidence.children) {
        let generated_index = usize::from(child.generated_index);
        let delivery = evidence
            .generated_events
            .get(generated_index)
            .ok_or(PostgresTerminalError::Conflict)?;
        let expected_expiry = child
            .reservation_created_at_ms
            .checked_add(86_400_000)
            .ok_or(PostgresTerminalError::Conflict)?;
        if decision.generated_index != child.generated_index
            || decision.function_id != child.function_id
            || child.event_row_id <= 0
            || child.function_run_row_id <= 0
            || child.source_outbox_id <= 0
            || !is_canonical_ulid(&child.event_internal_id)
            || !is_canonical_ulid(&child.event_external_id)
            || !is_canonical_ulid(&child.run_id)
            || !is_sha256(&child.source_sha256)
            || !is_sha256(&child.schedule_sha256)
            || !is_sha256(&child.queue_item_sha256)
            || child.reservation_created_at_ms != finished_at_ms
            || child.reservation_expires_at_ms != expected_expiry
            || child.available_at_ms != child.reservation_created_at_ms
            || delivery.event_row_id != child.event_row_id
            || delivery.event_internal_id != child.event_internal_id
            || delivery.event_external_id != child.event_external_id
        {
            return Err(PostgresTerminalError::Conflict);
        }
    }
    for decision in &evidence.decisions {
        if let Some(winner) = &decision.dedupe_winner {
            if winner.created_at_ms > finished_at_ms || winner.expires_at_ms < finished_at_ms {
                return Err(PostgresTerminalError::Conflict);
            }
            if let Some(child) = evidence
                .children
                .iter()
                .find(|child| child.run_id == winner.run_id)
            {
                let delivery = evidence
                    .generated_events
                    .get(usize::from(decision.generated_index))
                    .ok_or(PostgresTerminalError::Conflict)?;
                if child.function_id != decision.function_id
                    || child.event_external_id != delivery.event_external_id
                    || child.reservation_created_at_ms != winner.created_at_ms
                    || child.reservation_expires_at_ms != winner.expires_at_ms
                {
                    return Err(PostgresTerminalError::Conflict);
                }
            }
        }
    }
    if evidence.children.windows(2).any(|pair| {
        (pair[0].generated_index, pair[0].function_id.as_bytes())
            >= (pair[1].generated_index, pair[1].function_id.as_bytes())
    }) {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) fn delivery_evidence(
    receipts: &[GeneratedEventDeliveryReceipt],
) -> Result<Vec<GeneratedDeliveryEvidenceV1>, PostgresTerminalError> {
    receipts
        .iter()
        .map(|receipt| {
            Ok(GeneratedDeliveryEvidenceV1 {
                generated_index: u16::try_from(receipt.generated_index)
                    .map_err(|_| PostgresTerminalError::InvalidSource)?,
                event_row_id: receipt.event_row_id,
                event_internal_id: ulid::Ulid::from_bytes(receipt.event_internal_id).to_string(),
                event_external_id: receipt.event_external_id.clone(),
                delivery_sha256: receipt.delivery_sha256.clone(),
            })
        })
        .collect()
}

pub(crate) fn validate_no_match_evidence_shape(
    evidence: &GeneratedNoMatchEvidenceV1,
    generated_count: usize,
) -> Result<(), PostgresTerminalError> {
    if evidence.v != 1
        || generated_count == 0
        || evidence.generated_events.len() != generated_count
        || evidence.registration_count > usize::try_from(MAX_INVENTORY_COUNT).unwrap_or(0)
        || !is_sha256(&evidence.inventory_sha256)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let expected_pair_count = generated_count
        .checked_mul(evidence.registration_count)
        .filter(|count| {
            *count <= crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2
        })
        .ok_or(PostgresTerminalError::Conflict)?;
    if evidence.decisions.len() != expected_pair_count {
        return Err(PostgresTerminalError::Conflict);
    }
    let mut registered_ids: Option<Vec<&str>> = None;
    for index in 0..generated_count {
        let expected_index = u16::try_from(index).map_err(|_| PostgresTerminalError::Conflict)?;
        let start = index
            .checked_mul(evidence.registration_count)
            .ok_or(PostgresTerminalError::Conflict)?;
        let end = start
            .checked_add(evidence.registration_count)
            .ok_or(PostgresTerminalError::Conflict)?;
        let decisions = evidence
            .decisions
            .get(start..end)
            .ok_or(PostgresTerminalError::Conflict)?;
        if decisions.iter().any(|decision| {
            decision.generated_index != expected_index
                || decision.function_id.is_empty()
                || decision.reason != "no_matching_trigger"
        }) || decisions
            .windows(2)
            .any(|pair| pair[0].function_id.as_bytes() >= pair[1].function_id.as_bytes())
        {
            return Err(PostgresTerminalError::Conflict);
        }
        let ids = decisions
            .iter()
            .map(|decision| decision.function_id.as_str())
            .collect::<Vec<_>>();
        if registered_ids
            .as_ref()
            .is_some_and(|expected| expected != &ids)
        {
            return Err(PostgresTerminalError::Conflict);
        }
        registered_ids.get_or_insert(ids);
        let generated = evidence
            .generated_events
            .get(index)
            .ok_or(PostgresTerminalError::Conflict)?;
        if generated.generated_index != expected_index
            || generated.event_row_id <= 0
            || !is_sha256(&generated.delivery_sha256)
            || !is_canonical_ulid(&generated.event_internal_id)
            || !is_canonical_ulid(&generated.event_external_id)
        {
            return Err(PostgresTerminalError::Conflict);
        }
    }
    if registered_ids
        .as_ref()
        .is_some_and(|ids| ids.len() != evidence.registration_count)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(crate) fn is_canonical_ulid(value: &str) -> bool {
    ulid::Ulid::from_string(value).is_ok_and(|parsed| parsed.to_string() == value)
}

pub(crate) fn expected_generated_links(
    parent: &RetainedParent,
    finish_row_id: i64,
    pauses: &[CancelPauseEvidence],
    trace: &TraceRef,
    receipts: &[GeneratedEventDeliveryReceipt],
) -> Result<Vec<Link>, PostgresTerminalError> {
    let mut links = expected_links(parent, finish_row_id, pauses, trace);
    for receipt in receipts {
        if receipt.event_row_id <= 0 {
            return Err(PostgresTerminalError::Conflict);
        }
        links.push(Link {
            kind: "event".into(),
            role: format!("generated:{}", receipt.generated_index),
            source_outbox_id: None,
            status_run_id: None,
            run_row_id: None,
            event_row_id: Some(receipt.event_row_id),
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        });
    }
    links.sort_by(|left, right| (&left.kind, &left.role).cmp(&(&right.kind, &right.role)));
    Ok(links)
}

pub(crate) fn expected_generated_child_links(
    parent: &RetainedParent,
    finish_row_id: i64,
    pauses: &[CancelPauseEvidence],
    trace: &TraceRef,
    receipts: &[GeneratedEventDeliveryReceipt],
    child: &GeneratedChildReceiptV1,
) -> Result<Vec<Link>, PostgresTerminalError> {
    let mut links = expected_generated_links(parent, finish_row_id, pauses, trace, receipts)?;
    let child_run_id =
        ulid::Ulid::from_string(&child.run_id).map_err(|_| PostgresTerminalError::Conflict)?;
    let role = format!("child:{}:{}", child.generated_index, child.function_id);
    links.extend([
        Link {
            kind: "source".into(),
            role: role.clone(),
            source_outbox_id: Some(child.source_outbox_id),
            status_run_id: None,
            run_row_id: None,
            event_row_id: None,
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        },
        Link {
            kind: "run".into(),
            role: role.clone(),
            source_outbox_id: None,
            status_run_id: None,
            run_row_id: Some(child.function_run_row_id),
            event_row_id: None,
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        },
        Link {
            kind: "status".into(),
            role,
            source_outbox_id: None,
            status_run_id: Some(child_run_id.to_bytes().to_vec()),
            run_row_id: None,
            event_row_id: None,
            finish_row_id: None,
            pause_run_id: None,
            pause_step_id: None,
            trace_run_id: None,
            trace_id: None,
            span_id: None,
        },
    ]);
    links.sort_by(|left, right| (&left.kind, &left.role).cmp(&(&right.kind, &right.role)));
    Ok(links)
}

pub(crate) fn expected_generated_multiple_child_links(
    parent: &RetainedParent,
    finish_row_id: i64,
    pauses: &[CancelPauseEvidence],
    trace: &TraceRef,
    receipts: &[GeneratedEventDeliveryReceipt],
    children: &[GeneratedChildReceiptV1],
) -> Result<Vec<Link>, PostgresTerminalError> {
    let mut links = expected_generated_links(parent, finish_row_id, pauses, trace, receipts)?;
    for child in children {
        let child_run_id =
            ulid::Ulid::from_string(&child.run_id).map_err(|_| PostgresTerminalError::Conflict)?;
        let role = format!("child:{}:{}", child.generated_index, child.function_id);
        links.extend([
            Link {
                kind: "source".into(),
                role: role.clone(),
                source_outbox_id: Some(child.source_outbox_id),
                status_run_id: None,
                run_row_id: None,
                event_row_id: None,
                finish_row_id: None,
                pause_run_id: None,
                pause_step_id: None,
                trace_run_id: None,
                trace_id: None,
                span_id: None,
            },
            Link {
                kind: "run".into(),
                role: role.clone(),
                source_outbox_id: None,
                status_run_id: None,
                run_row_id: Some(child.function_run_row_id),
                event_row_id: None,
                finish_row_id: None,
                pause_run_id: None,
                pause_step_id: None,
                trace_run_id: None,
                trace_id: None,
                span_id: None,
            },
            Link {
                kind: "status".into(),
                role,
                source_outbox_id: None,
                status_run_id: Some(child_run_id.to_bytes().to_vec()),
                run_row_id: None,
                event_row_id: None,
                finish_row_id: None,
                pause_run_id: None,
                pause_step_id: None,
                trace_run_id: None,
                trace_id: None,
                span_id: None,
            },
        ]);
    }
    links.sort_by(|left, right| (&left.kind, &left.role).cmp(&(&right.kind, &right.role)));
    Ok(links)
}

pub(crate) async fn verify_generated_replay(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    pauses: &[CancelPauseEvidence],
    run_status: &str,
    row: PgRow,
) -> Result<
    (
        PostgresConfirmedTerminal,
        Vec<GeneratedEventDeliveryReceipt>,
    ),
    PostgresTerminalError,
> {
    if terminal.payload().status == TerminalStatus::Cancelled
        || !pauses.is_empty()
        || run_status != terminal.payload().status.native_status()
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let receipt_id: i64 = row.try_get("receipt_id")?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let payload_sha256: String = row.try_get("payload_sha256")?;
    let stored_evidence: Option<Vec<u8>> = row.try_get("match_evidence")?;
    let evidence_sha256: Option<String> = row.try_get("match_evidence_sha256")?;
    let stored_binding: Option<Vec<u8>> = row.try_get("receipt_binding")?;
    let binding_sha256: Option<String> = row.try_get("receipt_binding_sha256")?;
    let evidence_bytes = stored_evidence.ok_or(PostgresTerminalError::Conflict)?;
    let evidence_sha256 = evidence_sha256.ok_or(PostgresTerminalError::Conflict)?;
    let binding_bytes = stored_binding.ok_or(PostgresTerminalError::Conflict)?;
    let binding_sha256 = binding_sha256.ok_or(PostgresTerminalError::Conflict)?;
    if payload != terminal.as_bytes()
        || payload_sha256 != terminal.digest()
        || digest(&evidence_bytes) != evidence_sha256
        || digest(&binding_bytes) != binding_sha256
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let evidence: GeneratedNoMatchEvidenceV1 =
        serde_json::from_slice(&evidence_bytes).map_err(|_| PostgresTerminalError::Conflict)?;
    if serde_json::to_vec(&evidence).map_err(|_| PostgresTerminalError::Conflict)? != evidence_bytes
    {
        return Err(PostgresTerminalError::Conflict);
    }
    validate_no_match_evidence_shape(&evidence, terminal.payload().all_generated_events().count())?;
    let projection = &evidence.terminal;
    if projection.v != 1
        || projection.terminal_sha256 != terminal.digest()
        || projection.source_sha256 != parent.facts.source_sha256
        || projection.schedule_sha256 != parent.facts.schedule_sha256
        || projection.run_id != parent.source.identity().run_id
        || projection.outbox_id != source_outbox_id(&parent.facts)?
        || projection.function_run_row_id != parent.run_row_id
        || projection.event_row_id != parent.event_row_id
        || projection.cancel_pauses != pauses
        || projection.trace_id != crate::run_trace::trace_id(&projection.run_id)
        || projection.root_span_id != crate::run_trace::root_span_id(&projection.run_id)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let binding = TerminalReceiptBinding::from_bytes(&binding_bytes, &binding_sha256)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    if binding.data().receipt_rowid != receipt_id
        || binding.data().parent_run_id != projection.run_id
        || binding.data().parent_outbox_id != projection.outbox_id
        || binding.data().source_sha256 != projection.source_sha256
        || binding.data().schedule_sha256 != projection.schedule_sha256
        || binding.data().terminal_sha256 != terminal.digest()
        || binding.data().finished_at_ms != terminal.payload().finished_at_ms
        || binding.data().evidence_sha256 != evidence_sha256
    {
        return Err(PostgresTerminalError::Conflict);
    }

    // This verifier only reads. It neither loads the current registry nor calls
    // the enqueue path, so registration changes cannot rematch or repair a seal.
    let delivery_receipts =
        PostgresGeneratedEventDeliveryRepository::verify_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if delivery_evidence(&delivery_receipts)? != evidence.generated_events {
        return Err(PostgresTerminalError::Conflict);
    }
    let trace = TraceRef {
        trace_id: projection.trace_id.clone(),
        root_span_id: projection.root_span_id.clone(),
        output_span_id: projection.trace_output_span_id.clone(),
    };
    verify_finished_trace(connection, parent, terminal, &trace).await?;
    verify_terminal_rows(connection, terminal, parent, projection).await?;
    let links = expected_generated_links(
        parent,
        projection.finish_row_id,
        pauses,
        &trace,
        &delivery_receipts,
    )?;
    validate_generated_no_match_seal(
        connection,
        &GeneratedNoMatchSealValidation {
            terminal,
            parent,
            receipt_id,
            evidence: &evidence,
            evidence_bytes: &evidence_bytes,
            binding: &binding,
            links: &links,
        },
    )
    .await?;
    Ok((
        PostgresConfirmedTerminal {
            terminal: terminal.clone(),
            receipt_id,
            binding,
            replayed: true,
        },
        delivery_receipts,
    ))
}

pub(crate) async fn verify_generated_child_replay(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    pauses: &[CancelPauseEvidence],
    run_status: &str,
    row: PgRow,
    child_check_mode: GeneratedChildCheckMode,
) -> Result<
    (
        PostgresConfirmedTerminal,
        Vec<GeneratedEventDeliveryReceipt>,
    ),
    PostgresTerminalError,
> {
    if terminal.payload().status == TerminalStatus::Cancelled
        || !pauses.is_empty()
        || run_status != terminal.payload().status.native_status()
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let receipt_id: i64 = row.try_get("receipt_id")?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let payload_sha256: String = row.try_get("payload_sha256")?;
    let stored_evidence: Option<Vec<u8>> = row.try_get("match_evidence")?;
    let evidence_sha256: Option<String> = row.try_get("match_evidence_sha256")?;
    let stored_binding: Option<Vec<u8>> = row.try_get("receipt_binding")?;
    let binding_sha256: Option<String> = row.try_get("receipt_binding_sha256")?;
    let evidence_bytes = stored_evidence.ok_or(PostgresTerminalError::Conflict)?;
    let evidence_sha256 = evidence_sha256.ok_or(PostgresTerminalError::Conflict)?;
    let binding_bytes = stored_binding.ok_or(PostgresTerminalError::Conflict)?;
    let binding_sha256 = binding_sha256.ok_or(PostgresTerminalError::Conflict)?;
    if payload != terminal.as_bytes()
        || payload_sha256 != terminal.digest()
        || digest(&evidence_bytes) != evidence_sha256
        || digest(&binding_bytes) != binding_sha256
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let evidence: GeneratedSingleChildEvidenceV1 =
        serde_json::from_slice(&evidence_bytes).map_err(|_| PostgresTerminalError::Conflict)?;
    if serde_json::to_vec(&evidence).map_err(|_| PostgresTerminalError::Conflict)? != evidence_bytes
    {
        return Err(PostgresTerminalError::Conflict);
    }
    validate_generated_child_evidence_shape(
        &evidence,
        terminal.payload().all_generated_events().count(),
    )?;
    let projection = &evidence.terminal;
    if projection.v != 1
        || projection.terminal_sha256 != terminal.digest()
        || projection.source_sha256 != parent.facts.source_sha256
        || projection.schedule_sha256 != parent.facts.schedule_sha256
        || projection.run_id != parent.source.identity().run_id
        || projection.outbox_id != source_outbox_id(&parent.facts)?
        || projection.function_run_row_id != parent.run_row_id
        || projection.event_row_id != parent.event_row_id
        || projection.cancel_pauses != pauses
        || projection.trace_id != crate::run_trace::trace_id(&projection.run_id)
        || projection.root_span_id != crate::run_trace::root_span_id(&projection.run_id)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let binding = TerminalReceiptBinding::from_bytes(&binding_bytes, &binding_sha256)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    if binding.data().receipt_rowid != receipt_id
        || binding.data().parent_run_id != projection.run_id
        || binding.data().parent_outbox_id != projection.outbox_id
        || binding.data().source_sha256 != projection.source_sha256
        || binding.data().schedule_sha256 != projection.schedule_sha256
        || binding.data().terminal_sha256 != terminal.digest()
        || binding.data().finished_at_ms != terminal.payload().finished_at_ms
        || binding.data().evidence_sha256 != evidence_sha256
    {
        return Err(PostgresTerminalError::Conflict);
    }

    // Replay follows only immutable delivery, terminal, and child snapshots.
    // It neither reads current registrations nor depends on the live dedupe row.
    let delivery_receipts =
        PostgresGeneratedEventDeliveryRepository::verify_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if delivery_evidence(&delivery_receipts)? != evidence.generated_events {
        return Err(PostgresTerminalError::Conflict);
    }
    verify_finished_trace(
        connection,
        parent,
        terminal,
        &TraceRef {
            trace_id: projection.trace_id.clone(),
            root_span_id: projection.root_span_id.clone(),
            output_span_id: projection.trace_output_span_id.clone(),
        },
    )
    .await?;
    verify_terminal_rows(connection, terminal, parent, projection).await?;
    verify_generated_child_rows(
        connection,
        terminal,
        parent,
        &evidence.child,
        child_check_mode,
    )
    .await?;
    let trace = TraceRef {
        trace_id: projection.trace_id.clone(),
        root_span_id: projection.root_span_id.clone(),
        output_span_id: projection.trace_output_span_id.clone(),
    };
    let links = expected_generated_child_links(
        parent,
        projection.finish_row_id,
        pauses,
        &trace,
        &delivery_receipts,
        &evidence.child,
    )?;
    validate_generated_child_seal(
        connection,
        &GeneratedChildSealValidation {
            terminal,
            parent,
            receipt_id,
            evidence: &evidence,
            evidence_bytes: &evidence_bytes,
            binding: &binding,
            links: &links,
        },
    )
    .await?;
    Ok((
        PostgresConfirmedTerminal {
            terminal: terminal.clone(),
            receipt_id,
            binding,
            replayed: true,
        },
        delivery_receipts,
    ))
}

pub(crate) async fn verify_generated_multiple_children_replay(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    pauses: &[CancelPauseEvidence],
    run_status: &str,
    row: PgRow,
    child_check_mode: GeneratedChildCheckMode,
) -> Result<
    (
        PostgresConfirmedTerminal,
        Vec<GeneratedEventDeliveryReceipt>,
    ),
    PostgresTerminalError,
> {
    if terminal.payload().status == TerminalStatus::Cancelled
        || !pauses.is_empty()
        || run_status != terminal.payload().status.native_status()
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let receipt_id: i64 = row.try_get("receipt_id")?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let payload_sha256: String = row.try_get("payload_sha256")?;
    let stored_evidence: Option<Vec<u8>> = row.try_get("match_evidence")?;
    let evidence_sha256: Option<String> = row.try_get("match_evidence_sha256")?;
    let stored_binding: Option<Vec<u8>> = row.try_get("receipt_binding")?;
    let binding_sha256: Option<String> = row.try_get("receipt_binding_sha256")?;
    let evidence_bytes = stored_evidence.ok_or(PostgresTerminalError::Conflict)?;
    let evidence_sha256 = evidence_sha256.ok_or(PostgresTerminalError::Conflict)?;
    let binding_bytes = stored_binding.ok_or(PostgresTerminalError::Conflict)?;
    let binding_sha256 = binding_sha256.ok_or(PostgresTerminalError::Conflict)?;
    if payload != terminal.as_bytes()
        || payload_sha256 != terminal.digest()
        || digest(&evidence_bytes) != evidence_sha256
        || digest(&binding_bytes) != binding_sha256
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let evidence: GeneratedMultipleChildrenEvidenceV2 =
        serde_json::from_slice(&evidence_bytes).map_err(|_| PostgresTerminalError::Conflict)?;
    if serde_json::to_vec(&evidence).map_err(|_| PostgresTerminalError::Conflict)? != evidence_bytes
    {
        return Err(PostgresTerminalError::Conflict);
    }
    validate_multiple_children_evidence_shape(
        &evidence,
        terminal.payload().all_generated_events().count(),
        terminal.payload().finished_at_ms,
    )?;
    let projection = &evidence.terminal;
    if projection.v != 1
        || projection.terminal_sha256 != terminal.digest()
        || projection.source_sha256 != parent.facts.source_sha256
        || projection.schedule_sha256 != parent.facts.schedule_sha256
        || projection.run_id != parent.source.identity().run_id
        || projection.outbox_id != source_outbox_id(&parent.facts)?
        || projection.function_run_row_id != parent.run_row_id
        || projection.event_row_id != parent.event_row_id
        || projection.cancel_pauses != pauses
        || projection.trace_id != crate::run_trace::trace_id(&projection.run_id)
        || projection.root_span_id != crate::run_trace::root_span_id(&projection.run_id)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let binding = TerminalReceiptBinding::from_bytes(&binding_bytes, &binding_sha256)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    if binding.data().receipt_rowid != receipt_id
        || binding.data().parent_run_id != projection.run_id
        || binding.data().parent_outbox_id != projection.outbox_id
        || binding.data().source_sha256 != projection.source_sha256
        || binding.data().schedule_sha256 != projection.schedule_sha256
        || binding.data().terminal_sha256 != terminal.digest()
        || binding.data().finished_at_ms != terminal.payload().finished_at_ms
        || binding.data().evidence_sha256 != evidence_sha256
    {
        return Err(PostgresTerminalError::Conflict);
    }

    // Replay follows only immutable delivery, terminal, and child snapshots.
    // It neither reads current registrations nor depends on the live dedupe row.
    let delivery_receipts =
        PostgresGeneratedEventDeliveryRepository::verify_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if delivery_evidence(&delivery_receipts)? != evidence.generated_events {
        return Err(PostgresTerminalError::Conflict);
    }
    verify_finished_trace(
        connection,
        parent,
        terminal,
        &TraceRef {
            trace_id: projection.trace_id.clone(),
            root_span_id: projection.root_span_id.clone(),
            output_span_id: projection.trace_output_span_id.clone(),
        },
    )
    .await?;
    verify_terminal_rows(connection, terminal, parent, projection).await?;
    for child in &evidence.children {
        verify_generated_child_rows(connection, terminal, parent, child, child_check_mode).await?;
    }
    let trace = TraceRef {
        trace_id: projection.trace_id.clone(),
        root_span_id: projection.root_span_id.clone(),
        output_span_id: projection.trace_output_span_id.clone(),
    };
    let links = expected_generated_multiple_child_links(
        parent,
        projection.finish_row_id,
        pauses,
        &trace,
        &delivery_receipts,
        &evidence.children,
    )?;
    validate_generated_multiple_children_seal(
        connection,
        &GeneratedMultipleChildrenSealValidation {
            terminal,
            parent,
            receipt_id,
            evidence: &evidence,
            evidence_bytes: &evidence_bytes,
            binding: &binding,
            links: &links,
        },
    )
    .await?;
    Ok((
        PostgresConfirmedTerminal {
            terminal: terminal.clone(),
            receipt_id,
            binding,
            replayed: true,
        },
        delivery_receipts,
    ))
}

pub(crate) async fn verify_generated_child_rows(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    child: &GeneratedChildReceiptV1,
    child_check_mode: GeneratedChildCheckMode,
) -> Result<(), PostgresTerminalError> {
    let run_id =
        ulid::Ulid::from_string(&child.run_id).map_err(|_| PostgresTerminalError::Conflict)?;
    let outbox = sqlx::query(
        "SELECT o.id,o.account_id::text AS account_id,o.workspace_id::text AS workspace_id,
                o.dedupe_key,o.kind,o.payload,o.prepared_payload,o.prepared_sha256,
                round(EXTRACT(EPOCH FROM o.available_at)*1000)::bigint AS available_at_ms,
                o.attempts::bigint AS attempts,o.claim_token,o.claim_until_ms,o.outcome,
                (o.completed_at IS NOT NULL) AS completed,o.recovery_halt,
                owner.run_id AS owner_run_id,owner.owner AS owner_name
         FROM native_outbox o LEFT JOIN native_run_owners owner ON owner.outbox_id=o.id
         WHERE o.id=$1",
    )
    .bind(child.source_outbox_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let source_payload: String = outbox.try_get("payload")?;
    let prepared_payload: Option<String> = outbox.try_get("prepared_payload")?;
    let prepared_sha256: Option<String> = outbox.try_get("prepared_sha256")?;
    let prepared_payload = prepared_payload.ok_or(PostgresTerminalError::Conflict)?;
    let prepared_sha256 = prepared_sha256.ok_or(PostgresTerminalError::Conflict)?;
    if digest(source_payload.as_bytes()) != child.source_sha256
        || prepared_sha256 != child.schedule_sha256
        || digest(prepared_payload.as_bytes()) != child.schedule_sha256
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let source =
        InternalSourceVersionedV2::from_bytes(source_payload.as_bytes(), &child.source_sha256)
            .map_err(|_| PostgresTerminalError::Conflict)?;
    if source.v != 2 {
        return Err(PostgresTerminalError::Conflict);
    }
    let generated = terminal
        .payload()
        .all_generated_events()
        .nth(usize::from(child.generated_index))
        .ok_or(PostgresTerminalError::Conflict)?;
    let expected_parent_outbox_id = source_outbox_id(&parent.facts)?;
    let TerminalProvenanceWire::V2(provenance) = &source.provenance else {
        return Err(PostgresTerminalError::Conflict);
    };
    if source.identity.run_id != child.run_id
        || source.identity.function_id != child.function_id
        || source.identity.account_id != parent.source.identity().account_id
        || source.identity.env_id != parent.source.identity().env_id
        || source.internal_event_id != generated.internal_id
        || source.event_json != generated.delivery_event_json
        || source.received_at_ms != child.reservation_created_at_ms
        || source.scheduled_at_ms < source.received_at_ms
        || provenance.v != 2
        || provenance.parent_run_id != parent.source.identity().run_id
        || provenance.parent_outbox_id != expected_parent_outbox_id
        || provenance.parent_source_sha256 != parent.facts.source_sha256
        || provenance.parent_schedule_sha256 != parent.facts.schedule_sha256
        || provenance.terminal_sha256 != terminal.digest()
        || provenance.status != terminal.payload().status
        || provenance.generated_index != child.generated_index
        || provenance.event_rowid != child.event_row_id
        || provenance.external_event_id != generated.external_id
        || provenance.internal_event_id != generated.internal_id
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared_payload.as_bytes(),
        &prepared_sha256,
    )
    .map_err(|_| PostgresTerminalError::Conflict)?;
    let versioned =
        native_step_state::schedule::VersionedScheduleSource::from_bytes(source_payload.as_bytes())
            .map_err(|_| PostgresTerminalError::Conflict)?;
    if witness.source_digest() != child.source_sha256
        || witness.run_id() != child.run_id
        || witness.queue_item().is_empty()
        || digest(witness.queue_item().as_bytes()) != child.queue_item_sha256
        || versioned
            .to_bytes()
            .map_err(|_| PostgresTerminalError::Conflict)?
            != source_payload.as_bytes()
        || outbox.try_get::<i64, _>("id")? != child.source_outbox_id
        || outbox.try_get::<String, _>("account_id")? != source.identity.account_id
        || outbox.try_get::<String, _>("workspace_id")? != source.identity.env_id
        || outbox.try_get::<String, _>("dedupe_key")? != format!("schedule:{}", child.run_id)
        || outbox.try_get::<String, _>("kind")? != "schedule_run"
        || outbox.try_get::<i64, _>("available_at_ms")? != child.available_at_ms
    {
        return Err(PostgresTerminalError::Conflict);
    }

    let owner_run_id: Option<String> = outbox.try_get("owner_run_id")?;
    let owner_name: Option<String> = outbox.try_get("owner_name")?;
    let owner_name = owner_name.ok_or(PostgresTerminalError::Conflict)?;
    if owner_run_id.as_deref() != Some(child.run_id.as_str())
        || !matches!(owner_name.as_str(), "legacy" | "direct")
    {
        return Err(PostgresTerminalError::Conflict);
    }

    let run_row = sqlx::query(
        "SELECT rust_row_id,run_id,function_id,function_version::bigint AS function_version,
                trigger_type,event_id,workspace_id::text AS workspace_id
         FROM function_runs WHERE rust_row_id=$1",
    )
    .bind(child.function_run_row_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let stored_run_id: Vec<u8> = run_row.try_get("run_id")?;
    let stored_event_id: Vec<u8> = run_row.try_get("event_id")?;
    if stored_run_id.as_slice() != run_id.to_bytes()
        || run_row.try_get::<String, _>("function_id")? != child.function_id
        || run_row.try_get::<i64, _>("function_version")? != i64::from(source.function.version)
        || run_row.try_get::<String, _>("trigger_type")? != "event"
        || stored_event_id.as_slice()
            != ulid::Ulid::from_string(&child.event_internal_id)
                .map_err(|_| PostgresTerminalError::Conflict)?
                .to_bytes()
        || run_row.try_get::<String, _>("workspace_id")? != source.identity.env_id
    {
        return Err(PostgresTerminalError::Conflict);
    }

    let status = sqlx::query(
        "SELECT function_id,event_internal_id,status,blocked_reason
         FROM native_run_status WHERE run_id=$1",
    )
    .bind(run_id.to_bytes().as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let status_event_id: Vec<u8> = status.try_get("event_internal_id")?;
    let run_status: String = status.try_get("status")?;
    let blocked_reason: Option<String> = status.try_get("blocked_reason")?;
    if status.try_get::<String, _>("function_id")? != child.function_id
        || status_event_id.as_slice()
            != ulid::Ulid::from_string(&child.event_internal_id)
                .map_err(|_| PostgresTerminalError::Conflict)?
                .to_bytes()
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let finish_statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM function_finishes WHERE run_id=$1 ORDER BY rust_row_id",
    )
    .bind(run_id.to_bytes().as_slice())
    .fetch_all(&mut *connection)
    .await?;

    let attempts = outbox.try_get::<i64, _>("attempts")?;
    let claim_token: Option<String> = outbox.try_get("claim_token")?;
    let claim_until_ms: Option<i64> = outbox.try_get("claim_until_ms")?;
    let outcome: Option<String> = outbox.try_get("outcome")?;
    let completed = outbox.try_get::<bool, _>("completed")?;
    let recovery_halt: Option<String> = outbox.try_get("recovery_halt")?;
    validate_generated_child_lifecycle(
        child_check_mode,
        GeneratedChildLifecycleState {
            owner: &owner_name,
            attempts,
            claim_token: claim_token.as_deref(),
            claim_until_ms,
            outcome: outcome.as_deref(),
            completed,
            recovery_halt: recovery_halt.as_deref(),
            run_status: &run_status,
            blocked_reason: blocked_reason.as_deref(),
            finish_statuses: &finish_statuses,
        },
    )
}

pub(crate) struct GeneratedChildLifecycleState<'a> {
    pub(crate) owner: &'a str,
    pub(crate) attempts: i64,
    pub(crate) claim_token: Option<&'a str>,
    pub(crate) claim_until_ms: Option<i64>,
    pub(crate) outcome: Option<&'a str>,
    pub(crate) completed: bool,
    pub(crate) recovery_halt: Option<&'a str>,
    pub(crate) run_status: &'a str,
    pub(crate) blocked_reason: Option<&'a str>,
    pub(crate) finish_statuses: &'a [String],
}

pub(crate) fn validate_generated_child_lifecycle(
    mode: GeneratedChildCheckMode,
    state: GeneratedChildLifecycleState<'_>,
) -> Result<(), PostgresTerminalError> {
    let GeneratedChildLifecycleState {
        owner,
        attempts,
        claim_token,
        claim_until_ms,
        outcome,
        completed,
        recovery_halt,
        run_status,
        blocked_reason,
        finish_statuses,
    } = state;
    if recovery_halt.is_some() || blocked_reason.is_some() {
        return Err(PostgresTerminalError::Conflict);
    }

    let pending = attempts == 0
        && claim_token.is_none()
        && claim_until_ms.is_none()
        && outcome.is_none()
        && !completed;
    let claimed = attempts > 0
        && claim_token.is_some_and(|token| !token.is_empty())
        && claim_until_ms.is_some()
        && outcome.is_none()
        && !completed;
    let applied = attempts > 0
        && claim_token.is_some_and(|token| !token.is_empty())
        && claim_until_ms.is_some()
        && outcome == Some("applied")
        && completed;

    let state_valid = match mode {
        GeneratedChildCheckMode::SchedulingReady => {
            owner == "legacy" && pending && run_status == "queued" && finish_statuses.is_empty()
        }
        GeneratedChildCheckMode::DurableDeliveryLookup => {
            let outbox_state_valid = match owner {
                "legacy" => pending,
                "direct" => pending || claimed || applied,
                _ => false,
            };
            let run_state_valid = match run_status {
                "queued" => finish_statuses.is_empty(),
                "running" => finish_statuses.is_empty(),
                "completed" => finish_statuses.len() == 1 && finish_statuses[0] == "Completed",
                "failed" => finish_statuses.len() == 1 && finish_statuses[0] == "Failed",
                "cancelled" => finish_statuses.len() == 1 && finish_statuses[0] == "Cancelled",
                _ => false,
            };
            let progressed_run_has_direct_claim =
                run_status == "queued" || (owner == "direct" && attempts > 0);
            outbox_state_valid && run_state_valid && progressed_run_has_direct_claim
        }
    };
    if !state_valid {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) async fn validate_generated_child_seal(
    connection: &mut PgConnection,
    validation: &GeneratedChildSealValidation<'_>,
) -> Result<(), PostgresTerminalError> {
    let GeneratedChildSealValidation {
        terminal,
        parent,
        receipt_id,
        evidence,
        evidence_bytes,
        binding,
        links,
    } = validation;
    let row = sqlx::query(
        "SELECT f.receipt_id,f.payload,f.payload_sha256,f.match_evidence,f.match_evidence_sha256,
                f.receipt_binding,f.receipt_binding_sha256,a.sealed,a.legacy_unknown,
                a.source_outbox_id,a.source_sha256,a.schedule_sha256,a.terminal_sha256,a.evidence_sha256
         FROM native_finalizations f JOIN native_terminal_anchors a
           ON a.run_id=f.run_id AND a.receipt_id=f.receipt_id WHERE f.run_id=$1",
    )
    .bind(parent.facts.run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let stored_evidence: Option<Vec<u8>> = row.try_get("match_evidence")?;
    let stored_binding: Option<Vec<u8>> = row.try_get("receipt_binding")?;
    let stored_binding_sha256: Option<String> = row.try_get("receipt_binding_sha256")?;
    let expected_evidence_sha256 = digest(evidence_bytes);
    if row.try_get::<i64, _>("receipt_id")? != *receipt_id
        || payload != terminal.as_bytes()
        || row.try_get::<String, _>("payload_sha256")? != terminal.digest()
        || stored_evidence.as_deref() != Some(evidence_bytes)
        || row
            .try_get::<Option<String>, _>("match_evidence_sha256")?
            .as_deref()
            != Some(expected_evidence_sha256.as_str())
        || stored_binding.as_deref() != Some(binding.as_bytes())
        || stored_binding_sha256.as_deref() != Some(binding.digest())
        || !row.try_get::<bool, _>("sealed")?
        || row.try_get::<bool, _>("legacy_unknown")?
        || row.try_get::<i64, _>("source_outbox_id")? != evidence.terminal.outbox_id
        || row.try_get::<String, _>("source_sha256")? != parent.facts.source_sha256
        || row.try_get::<String, _>("schedule_sha256")? != parent.facts.schedule_sha256
        || row.try_get::<String, _>("terminal_sha256")? != terminal.digest()
        || row.try_get::<String, _>("evidence_sha256")? != expected_evidence_sha256
        || read_links(connection, &parent.facts.run_id).await? != *links
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) async fn validate_generated_multiple_children_seal(
    connection: &mut PgConnection,
    validation: &GeneratedMultipleChildrenSealValidation<'_>,
) -> Result<(), PostgresTerminalError> {
    let GeneratedMultipleChildrenSealValidation {
        terminal,
        parent,
        receipt_id,
        evidence,
        evidence_bytes,
        binding,
        links,
    } = validation;
    let row = sqlx::query(
        "SELECT f.receipt_id,f.payload,f.payload_sha256,f.match_evidence,f.match_evidence_sha256,
                f.receipt_binding,f.receipt_binding_sha256,a.sealed,a.legacy_unknown,
                a.source_outbox_id,a.source_sha256,a.schedule_sha256,a.terminal_sha256,a.evidence_sha256
         FROM native_finalizations f JOIN native_terminal_anchors a
           ON a.run_id=f.run_id AND a.receipt_id=f.receipt_id WHERE f.run_id=$1",
    )
    .bind(parent.facts.run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let stored_evidence: Option<Vec<u8>> = row.try_get("match_evidence")?;
    let stored_binding: Option<Vec<u8>> = row.try_get("receipt_binding")?;
    let stored_binding_sha256: Option<String> = row.try_get("receipt_binding_sha256")?;
    let expected_evidence_sha256 = digest(evidence_bytes);
    if row.try_get::<i64, _>("receipt_id")? != *receipt_id
        || payload != terminal.as_bytes()
        || row.try_get::<String, _>("payload_sha256")? != terminal.digest()
        || stored_evidence.as_deref() != Some(evidence_bytes)
        || row
            .try_get::<Option<String>, _>("match_evidence_sha256")?
            .as_deref()
            != Some(expected_evidence_sha256.as_str())
        || stored_binding.as_deref() != Some(binding.as_bytes())
        || stored_binding_sha256.as_deref() != Some(binding.digest())
        || !row.try_get::<bool, _>("sealed")?
        || row.try_get::<bool, _>("legacy_unknown")?
        || row.try_get::<i64, _>("source_outbox_id")? != evidence.terminal.outbox_id
        || row.try_get::<String, _>("source_sha256")? != parent.facts.source_sha256
        || row.try_get::<String, _>("schedule_sha256")? != parent.facts.schedule_sha256
        || row.try_get::<String, _>("terminal_sha256")? != terminal.digest()
        || row.try_get::<String, _>("evidence_sha256")? != expected_evidence_sha256
        || read_links(connection, &parent.facts.run_id).await? != *links
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) async fn verify_terminal_rows(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    projection: &TerminalProjectionEvidenceV1,
) -> Result<(), PostgresTerminalError> {
    let write = terminal_write(&parent.source, &parent.witness, terminal)?;
    let run_status: Option<String> =
        sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=$1")
            .bind(parent.facts.run_id.as_slice())
            .fetch_optional(&mut *connection)
            .await?;
    let finish = sqlx::query(
        "SELECT run_id,status,output,completed_step_count,
                round(EXTRACT(EPOCH FROM created_at)*1000)::bigint AS created_at_ms
         FROM function_finishes WHERE rust_row_id=$1",
    )
    .bind(projection.finish_row_id)
    .fetch_optional(&mut *connection)
    .await?;
    let operation = sqlx::query(
        "SELECT run_id,finish_status,completed_step_count,created_at_ms,output
         FROM inngest_rust_terminal_operations WHERE operation_key=$1",
    )
    .bind(&write.operation_key)
    .fetch_optional(&mut *connection)
    .await?;
    let Some(finish) = finish else {
        return Err(PostgresTerminalError::Conflict);
    };
    let Some(operation) = operation else {
        return Err(PostgresTerminalError::Conflict);
    };
    let expected_run_id = parent.facts.run_id.to_vec();
    let completed_step_count = i32::try_from(write.finish.completed_step_count)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    if run_status.as_deref() != Some(terminal.payload().status.native_status())
        || finish.try_get::<Vec<u8>, _>("run_id")? != expected_run_id
        || finish.try_get::<String, _>("status")? != terminal.payload().status.as_str()
        || finish.try_get::<String, _>("output")? != write.finish.output
        || finish.try_get::<i32, _>("completed_step_count")? != completed_step_count
        || finish.try_get::<i64, _>("created_at_ms")? != write.finish.created_at_ms
        || operation.try_get::<Vec<u8>, _>("run_id")? != expected_run_id
        || operation.try_get::<String, _>("finish_status")? != terminal.payload().status.as_str()
        || operation.try_get::<i32, _>("completed_step_count")? != completed_step_count
        || operation.try_get::<i64, _>("created_at_ms")? != write.finish.created_at_ms
        || operation.try_get::<String, _>("output")? != write.finish.output
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) async fn validate_generated_no_match_seal(
    connection: &mut PgConnection,
    validation: &GeneratedNoMatchSealValidation<'_>,
) -> Result<(), PostgresTerminalError> {
    let GeneratedNoMatchSealValidation {
        terminal,
        parent,
        receipt_id,
        evidence,
        evidence_bytes,
        binding,
        links,
    } = validation;
    let row = sqlx::query(
        "SELECT f.receipt_id,f.payload,f.payload_sha256,f.match_evidence,f.match_evidence_sha256,
                f.receipt_binding,f.receipt_binding_sha256,a.sealed,a.legacy_unknown,
                a.source_outbox_id,a.source_sha256,a.schedule_sha256,a.terminal_sha256,a.evidence_sha256
         FROM native_finalizations f JOIN native_terminal_anchors a
           ON a.run_id=f.run_id AND a.receipt_id=f.receipt_id WHERE f.run_id=$1",
    )
    .bind(parent.facts.run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let payload: Vec<u8> = row.try_get("payload")?;
    let stored_evidence: Option<Vec<u8>> = row.try_get("match_evidence")?;
    let stored_binding: Option<Vec<u8>> = row.try_get("receipt_binding")?;
    let stored_binding_sha256: Option<String> = row.try_get("receipt_binding_sha256")?;
    let expected_evidence_sha256 = digest(evidence_bytes);
    if row.try_get::<i64, _>("receipt_id")? != *receipt_id
        || payload != terminal.as_bytes()
        || row.try_get::<String, _>("payload_sha256")? != terminal.digest()
        || stored_evidence.as_deref() != Some(evidence_bytes)
        || row
            .try_get::<Option<String>, _>("match_evidence_sha256")?
            .as_deref()
            != Some(expected_evidence_sha256.as_str())
        || stored_binding.as_deref() != Some(binding.as_bytes())
        || stored_binding_sha256.as_deref() != Some(binding.digest())
        || !row.try_get::<bool, _>("sealed")?
        || row.try_get::<bool, _>("legacy_unknown")?
        || row.try_get::<i64, _>("source_outbox_id")? != evidence.terminal.outbox_id
        || row.try_get::<String, _>("source_sha256")? != parent.facts.source_sha256
        || row.try_get::<String, _>("schedule_sha256")? != parent.facts.schedule_sha256
        || row.try_get::<String, _>("terminal_sha256")? != terminal.digest()
        || row.try_get::<String, _>("evidence_sha256")? != expected_evidence_sha256
        || read_links(connection, &parent.facts.run_id).await? != *links
    {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(())
}

pub(crate) fn map_delivery_error(error: GeneratedEventDeliveryError) -> PostgresTerminalError {
    match error {
        GeneratedEventDeliveryError::Sql(error) => PostgresTerminalError::Sql(error),
        _ => PostgresTerminalError::Conflict,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DeliveryLease {
    pub(crate) receipt: crate::postgres_event_delivery::GeneratedEventDeliveryReceipt,
    pub(crate) token: Uuid,
    pub(crate) generation: i64,
    pub(crate) lease_until_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ClaimOutcome {
    Claimed(DeliveryLease),
    Busy,
    Acknowledged { generation: i64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AckOutcome {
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
#[cfg(test)]
pub(crate) async fn migrate(pool: &PgPool) -> Result<(), String> {
    PostgresGeneratedEventDeliveryRepository::migrate(pool).await
}

/// Claims a receipt after authenticating the sealed terminal in the caller's
/// transaction. The first state row is inserted only after that proof succeeds.
pub(crate) async fn claim_in(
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

pub(crate) async fn claim_single_child_delivery_in(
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

pub(crate) async fn claim_multiple_children_delivery_in(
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

/// Renews one authenticated live generation without changing its identity.
/// The caller owns the transaction, and the clock is sampled after the lease row lock.
#[allow(clippy::too_many_arguments)] // Keep the exact tenant, receipt, and generation inputs explicit.
pub(crate) async fn renew_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
    lease_duration_ms: i64,
) -> Result<DeliveryLease, PostgresTerminalError> {
    renew_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::NoMatch,
        token,
        generation,
        now_ms,
        lease_duration_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn renew_single_child_delivery_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
    lease_duration_ms: i64,
) -> Result<DeliveryLease, PostgresTerminalError> {
    renew_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::SingleChild,
        token,
        generation,
        now_ms,
        lease_duration_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn renew_multiple_children_delivery_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
    lease_duration_ms: i64,
) -> Result<DeliveryLease, PostgresTerminalError> {
    renew_for_seal_in(
        connection,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        ReceiptSealKind::MultipleChildren,
        token,
        generation,
        now_ms,
        lease_duration_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn renew_for_seal_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    seal_kind: ReceiptSealKind,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
    lease_duration_ms: i64,
) -> Result<DeliveryLease, PostgresTerminalError> {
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
    let existing_until_ms = state
        .lease_until_ms
        .ok_or(PostgresTerminalError::Conflict)?;
    if state.acknowledged_at_ms.is_some()
        || state.lease_token != Some(token)
        || state.generation != generation
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let lease_until_ms = checked_renewal_deadline(existing_until_ms, now_ms, lease_duration_ms)?;
    let updated = sqlx::query(
        "UPDATE native_generated_event_delivery_leases
         SET lease_until_ms=$8
         WHERE receipt_id=$1 AND account_id=$2 AND workspace_id=$3
           AND parent_run_id=$4 AND generated_index=$5 AND lease_token=$6
           AND generation=$7 AND acknowledged_at_ms IS NULL
           AND lease_until_ms=$9 AND lease_until_ms > $10",
    )
    .bind(authorized.receipt_id)
    .bind(account_id)
    .bind(workspace_id)
    .bind(&run_id)
    .bind(i32::from(generated_index))
    .bind(token)
    .bind(generation)
    .bind(lease_until_ms)
    .bind(existing_until_ms)
    .bind(now_ms)
    .execute(&mut *connection)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(DeliveryLease {
        receipt: authorized.receipt,
        token,
        generation,
        lease_until_ms,
    })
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
pub(crate) async fn retry_in(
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
pub(crate) async fn retry_single_child_delivery_in(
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
pub(crate) async fn retry_multiple_children_delivery_in(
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

/// Reads the exact stored payload only while the matching no-match claim is live.
#[allow(clippy::too_many_arguments)] // Tenant, receipt index, and claim identity stay explicit.
pub(crate) async fn read_claimed_payload_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<String, PostgresTerminalError> {
    read_claimed_payload_for_seal_in(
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

#[allow(clippy::too_many_arguments)] // Tenant, receipt index, and claim identity stay explicit.
pub(crate) async fn read_single_child_claimed_payload_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<String, PostgresTerminalError> {
    read_claimed_payload_for_seal_in(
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

#[allow(clippy::too_many_arguments)] // Tenant, receipt index, and claim identity stay explicit.
pub(crate) async fn read_multiple_children_claimed_payload_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<String, PostgresTerminalError> {
    read_claimed_payload_for_seal_in(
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

#[allow(clippy::too_many_arguments)] // Tenant, seal, and lease identity stay explicit.
async fn read_claimed_payload_for_seal_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    seal_kind: ReceiptSealKind,
    token: Uuid,
    generation: i64,
    now_ms: impl FnOnce() -> i64,
) -> Result<String, PostgresTerminalError> {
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

    // Authentication locks the sealed delivery row before the lease row. Read
    // it again here to return its original text only after the claim is live.
    let row = sqlx::query(
        "SELECT account_id::text AS account_id, workspace_id::text AS workspace_id,
                parent_run_id, generated_index, event_row_id, event_internal_id,
                event_external_id, event_ts_ms, delivery_payload, delivery_sha256
         FROM native_generated_event_deliveries
         WHERE id=$1 AND account_id=$2 AND workspace_id=$3 AND parent_run_id=$4
           AND generated_index=$5 AND event_row_id=$6 AND event_internal_id=$7
           AND event_external_id=$8 AND delivery_sha256=$9",
    )
    .bind(authorized.receipt_id)
    .bind(account_id)
    .bind(workspace_id)
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated_index))
    .bind(authorized.receipt.event_row_id)
    .bind(authorized.receipt.event_internal_id.as_slice())
    .bind(&authorized.receipt.event_external_id)
    .bind(&authorized.receipt.delivery_sha256)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let stored_account_id: String = row.try_get("account_id")?;
    let stored_workspace_id: String = row.try_get("workspace_id")?;
    let stored_parent_run_id: Vec<u8> = row.try_get("parent_run_id")?;
    let stored_index: i32 = row.try_get("generated_index")?;
    let stored_event_row_id: i64 = row.try_get("event_row_id")?;
    let stored_event_internal_id: Vec<u8> = row.try_get("event_internal_id")?;
    let stored_event_external_id: String = row.try_get("event_external_id")?;
    let stored_event_ts_ms: i64 = row.try_get("event_ts_ms")?;
    let stored_payload: String = row.try_get("delivery_payload")?;
    let stored_sha256: String = row.try_get("delivery_sha256")?;
    if stored_account_id.trim() != account_id
        || stored_workspace_id.trim() != workspace_id
        || stored_parent_run_id.as_slice() != parent_run_id
        || stored_index != i32::from(generated_index)
        || stored_event_row_id != authorized.receipt.event_row_id
        || stored_event_internal_id.as_slice() != authorized.receipt.event_internal_id
        || stored_event_external_id != authorized.receipt.event_external_id
        || stored_sha256 != authorized.receipt.delivery_sha256
        || digest(stored_payload.as_bytes()) != stored_sha256
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let event = ProjectionEventV1::from_json(&stored_payload)
        .map_err(|_| PostgresTerminalError::Conflict)?;
    if event.id != stored_event_external_id || event.ts != stored_event_ts_ms {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(stored_payload)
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
pub(crate) async fn ack_in(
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
pub(crate) async fn ack_single_child_delivery_in(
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
pub(crate) async fn ack_multiple_children_delivery_in(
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
            generated_event_delivery_receipt_in(
                connection,
                account_id,
                workspace_id,
                parent_run_id,
                generated_index,
            )
            .await?
        }
        ReceiptSealKind::SingleChild => {
            generated_single_child_delivery_receipt_in(
                connection,
                account_id,
                workspace_id,
                parent_run_id,
                generated_index,
            )
            .await?
        }
        ReceiptSealKind::MultipleChildren => {
            generated_multiple_children_delivery_receipt_in(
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

fn checked_renewal_deadline(
    existing_until_ms: i64,
    now_ms: i64,
    lease_duration_ms: i64,
) -> Result<i64, PostgresTerminalError> {
    validate_now(now_ms)?;
    if existing_until_ms <= now_ms || existing_until_ms > MAX_EXACT_MS {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(existing_until_ms.max(checked_deadline(now_ms, lease_duration_ms)?))
}

fn validate_now(now_ms: i64) -> Result<(), PostgresTerminalError> {
    if (0..=MAX_EXACT_MS).contains(&now_ms) {
        Ok(())
    } else {
        Err(PostgresTerminalError::Conflict)
    }
}

#[cfg(test)]
mod renewal_deadline_tests {
    use super::*;

    #[test]
    fn postgres_generated_delivery_renewal_deadline_is_live_positive_checked_and_never_shortens() {
        assert_eq!(checked_renewal_deadline(120, 110, 3).unwrap(), 120);
        assert_eq!(checked_renewal_deadline(120, 110, 50).unwrap(), 160);
        assert_eq!(
            checked_renewal_deadline(MAX_EXACT_MS, MAX_EXACT_MS - 1, 1).unwrap(),
            MAX_EXACT_MS
        );
        assert!(matches!(
            checked_renewal_deadline(120, 110, 0),
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            checked_renewal_deadline(120, 110, -1),
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            checked_renewal_deadline(120, 110, MAX_EXACT_MS),
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            checked_renewal_deadline(MAX_EXACT_MS, MAX_EXACT_MS - 1, 2),
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            checked_renewal_deadline(120, 120, 1),
            Err(PostgresTerminalError::Conflict)
        ));
    }
}
