//! Test-only PostgreSQL generated terminal projection for complete no-match sets.
//!
//! This path exercises the PG seal and replay contract while production still
//! rejects generated-event fanout until all consumers share a runtime writer.

use super::*;
use crate::{
    event_run_store::{EventRunSchedulingRepository, FunctionEventReservation},
    postgres_event_delivery::{
        EnqueueOutcome, GeneratedEventDeliveryError, GeneratedEventDeliveryReceipt,
        PostgresGeneratedEventDeliveryRepository,
    },
    postgres_event_run_store::{
        PostgresEventRunRepository, persist_postgres_versioned_child_for_test,
    },
};
use native_step_state::terminal::{
    InternalSourceVersionedV2, ProjectionEventV1, TerminalProvenanceV2, TerminalProvenanceWire,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Row, postgres::PgRow};

const SAVEPOINT: &str = "native_no_match_generated_terminal_v1";
const MAX_INVENTORY_BYTES: i64 = crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64;
const MAX_INVENTORY_COUNT: i64 = MAX_INVENTORY_BYTES / 128;

#[path = "generated_no_match_lease.rs"]
mod lease;

#[cfg(test)]
#[path = "generated_no_match_invoke_caller.rs"]
mod invoke_caller_proof;

#[derive(Clone, Debug)]
struct Registration {
    function_id: String,
    app_id: Option<String>,
    app_method: Option<String>,
    config: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct NoMatchDecisionV1 {
    generated_index: u16,
    function_id: String,
    reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct GeneratedDeliveryEvidenceV1 {
    generated_index: u16,
    event_row_id: i64,
    event_internal_id: String,
    event_external_id: String,
    delivery_sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct GeneratedNoMatchEvidenceV1 {
    v: u32,
    terminal: TerminalProjectionEvidenceV1,
    registration_count: usize,
    inventory_sha256: String,
    decisions: Vec<NoMatchDecisionV1>,
    generated_events: Vec<GeneratedDeliveryEvidenceV1>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct GeneratedChildDecisionV1 {
    generated_index: u16,
    function_id: String,
    disposition: String,
    matching_trigger_indices: Vec<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct GeneratedChildReceiptV1 {
    generated_index: u16,
    function_id: String,
    event_row_id: i64,
    event_internal_id: String,
    event_external_id: String,
    run_id: String,
    function_run_row_id: i64,
    source_outbox_id: i64,
    source_sha256: String,
    schedule_sha256: String,
    queue_item_sha256: String,
    reservation_created_at_ms: i64,
    reservation_expires_at_ms: i64,
    available_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct GeneratedSingleChildEvidenceV1 {
    v: u32,
    terminal: TerminalProjectionEvidenceV1,
    registration_count: usize,
    inventory_sha256: String,
    decisions: Vec<GeneratedChildDecisionV1>,
    generated_events: Vec<GeneratedDeliveryEvidenceV1>,
    child: GeneratedChildReceiptV1,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct GeneratedReservationWinnerV1 {
    run_id: String,
    created_at_ms: i64,
    expires_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct GeneratedMultipleChildDecisionV2 {
    generated_index: u16,
    function_id: String,
    disposition: String,
    matching_trigger_indices: Vec<u32>,
    dedupe_winner: Option<GeneratedReservationWinnerV1>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct GeneratedMultipleChildrenEvidenceV2 {
    v: u32,
    terminal: TerminalProjectionEvidenceV1,
    registration_count: usize,
    inventory_sha256: String,
    decisions: Vec<GeneratedMultipleChildDecisionV2>,
    generated_events: Vec<GeneratedDeliveryEvidenceV1>,
    children: Vec<GeneratedChildReceiptV1>,
}

struct GeneratedChildCandidate {
    generated_index: usize,
    registration: Registration,
    schedule: crate::intake::FunctionSchedule,
    matching_trigger_indices: Vec<u32>,
}

struct GeneratedChildProjectionPlan {
    registration_count: usize,
    inventory_sha256: String,
    decisions: Vec<GeneratedChildDecisionV1>,
    delivery_receipts: Vec<GeneratedEventDeliveryReceipt>,
    child: GeneratedChildReceiptV1,
}

struct GeneratedMultipleChildProjectionPlan {
    registration_count: usize,
    inventory_sha256: String,
    decisions: Vec<GeneratedMultipleChildDecisionV2>,
    delivery_receipts: Vec<GeneratedEventDeliveryReceipt>,
    children: Vec<GeneratedChildReceiptV1>,
    aggregate_payload_bytes: usize,
}

struct GeneratedMultipleChildSelection {
    matrix_index: usize,
    candidate: GeneratedChildCandidate,
}

struct GeneratedMultipleChildCandidate {
    matrix_index: usize,
    candidate: GeneratedChildCandidate,
    run_id: String,
    reservation: FunctionEventReservation,
}

struct GeneratedReservationOutcome {
    inserted: bool,
    winner: Option<GeneratedReservationWinnerV1>,
}

struct GeneratedChildSealValidation<'a> {
    terminal: &'a TerminalPayload,
    parent: &'a RetainedParent,
    receipt_id: i64,
    evidence: &'a GeneratedSingleChildEvidenceV1,
    evidence_bytes: &'a [u8],
    binding: &'a TerminalReceiptBinding,
    links: &'a [Link],
}

struct GeneratedMultipleChildrenSealValidation<'a> {
    terminal: &'a TerminalPayload,
    parent: &'a RetainedParent,
    receipt_id: i64,
    evidence: &'a GeneratedMultipleChildrenEvidenceV2,
    evidence_bytes: &'a [u8],
    binding: &'a TerminalReceiptBinding,
    links: &'a [Link],
}

struct NoMatchProjectionPlan {
    registration_count: usize,
    inventory_sha256: String,
    decisions: Vec<NoMatchDecisionV1>,
    delivery_receipts: Vec<GeneratedEventDeliveryReceipt>,
}

struct GeneratedNoMatchSealValidation<'a> {
    terminal: &'a TerminalPayload,
    parent: &'a RetainedParent,
    receipt_id: i64,
    evidence: &'a GeneratedNoMatchEvidenceV1,
    evidence_bytes: &'a [u8],
    binding: &'a TerminalReceiptBinding,
    links: &'a [Link],
}

/// Reconstructs and verifies a sealed no-match delivery from retained PostgreSQL
/// state. The caller supplies only the tenant binding, parent run ID, and index;
/// terminal bytes and registration evidence always come from the sealed receipt.
pub(crate) async fn generated_event_delivery_receipt_for_test_in(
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
pub(crate) async fn generated_single_child_delivery_receipt_for_test_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
) -> Result<GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    generated_child_delivery_receipt_for_test_in(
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
pub(crate) async fn generated_multiple_children_delivery_receipt_for_test_in(
    connection: &mut PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
) -> Result<GeneratedEventDeliveryReceipt, PostgresTerminalError> {
    generated_child_delivery_receipt_for_test_in(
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
enum GeneratedChildCheckMode {
    SchedulingReady,
    DurableDeliveryLookup,
}

async fn generated_child_delivery_receipt_for_test_in(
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

async fn lock_sealed_generated_no_match_anchor(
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

/// Test-only transactional projection entry point. The caller owns the
/// transaction; replay verifies retained evidence and never rematches or writes.
pub(crate) async fn project_no_matching_generated_for_test_in(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    sqlx::query("SAVEPOINT native_no_match_generated_terminal_v1")
        .execute(&mut *connection)
        .await?;
    let result = project_no_matching_generated_inner(connection, terminal).await;
    finish_savepoint(connection, result).await
}

pub(crate) async fn project_single_generated_child_for_test_in(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    sqlx::query("SAVEPOINT native_single_generated_child_terminal_v1")
        .execute(&mut *connection)
        .await?;
    let result = project_single_generated_child_inner(connection, terminal).await;
    finish_child_savepoint(connection, result).await
}

pub(crate) async fn project_multiple_generated_children_for_test_in(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    sqlx::query("SAVEPOINT native_multiple_generated_children_terminal_v2")
        .execute(&mut *connection)
        .await?;
    let result = project_multiple_generated_children_inner(connection, terminal).await;
    finish_multiple_children_savepoint(connection, result).await
}

async fn finish_multiple_children_savepoint(
    connection: &mut PgConnection,
    result: Result<PostgresConfirmedTerminal, PostgresTerminalError>,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    match result {
        Ok(confirmed) => {
            sqlx::query("RELEASE SAVEPOINT native_multiple_generated_children_terminal_v2")
                .execute(&mut *connection)
                .await?;
            Ok(confirmed)
        }
        Err(error) => {
            sqlx::query("ROLLBACK TO SAVEPOINT native_multiple_generated_children_terminal_v2")
                .execute(&mut *connection)
                .await?;
            sqlx::query("RELEASE SAVEPOINT native_multiple_generated_children_terminal_v2")
                .execute(&mut *connection)
                .await?;
            Err(error)
        }
    }
}

async fn finish_child_savepoint(
    connection: &mut PgConnection,
    result: Result<PostgresConfirmedTerminal, PostgresTerminalError>,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    match result {
        Ok(confirmed) => {
            sqlx::query("RELEASE SAVEPOINT native_single_generated_child_terminal_v1")
                .execute(&mut *connection)
                .await?;
            Ok(confirmed)
        }
        Err(error) => {
            sqlx::query("ROLLBACK TO SAVEPOINT native_single_generated_child_terminal_v1")
                .execute(&mut *connection)
                .await?;
            sqlx::query("RELEASE SAVEPOINT native_single_generated_child_terminal_v1")
                .execute(&mut *connection)
                .await?;
            Err(error)
        }
    }
}

async fn finish_savepoint(
    connection: &mut PgConnection,
    result: Result<PostgresConfirmedTerminal, PostgresTerminalError>,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    match result {
        Ok(confirmed) => {
            sqlx::query("RELEASE SAVEPOINT native_no_match_generated_terminal_v1")
                .execute(&mut *connection)
                .await?;
            Ok(confirmed)
        }
        Err(error) => {
            sqlx::query("ROLLBACK TO SAVEPOINT native_no_match_generated_terminal_v1")
                .execute(&mut *connection)
                .await?;
            sqlx::query("RELEASE SAVEPOINT native_no_match_generated_terminal_v1")
                .execute(&mut *connection)
                .await?;
            Err(error)
        }
    }
}

async fn project_no_matching_generated_inner(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    // Parent authentication and finalization serialization precede every
    // registration inventory read, including on an already sealed replay.
    let parent = load_parent(connection, terminal).await?;
    let pauses = consumed_cancel_rows(connection, &parent).await?;
    let run_status: String =
        sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=$1 FOR UPDATE")
            .bind(parent.facts.run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    let existing = sqlx::query(
        "SELECT receipt_id,payload,payload_sha256,match_evidence,match_evidence_sha256,
                receipt_binding,receipt_binding_sha256
         FROM native_finalizations WHERE run_id=$1 FOR UPDATE",
    )
    .bind(parent.facts.run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?;
    if let Some(row) = existing {
        let receipt_id: i64 = row.try_get("receipt_id")?;
        lock_sealed_generated_no_match_anchor(connection, &parent.facts.run_id, receipt_id).await?;
        let (confirmed, _) =
            verify_generated_replay(connection, terminal, &parent, &pauses, &run_status, row)
                .await?;
        return Ok(confirmed);
    }

    if terminal.payload().status == TerminalStatus::Cancelled
        || terminal.payload().finished_at_ms > MAX_EXACT_MS
        || terminal.payload().all_generated_events().next().is_none()
        || !pauses.is_empty()
        || !matches!(run_status.as_str(), "queued" | "running")
    {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    let finish_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM function_finishes WHERE run_id=$1")
            .bind(parent.facts.run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    if finish_count != 0 {
        return Err(PostgresTerminalError::Conflict);
    }

    let generated_count = terminal.payload().all_generated_events().count();
    lock_registration_inventory(connection).await?;
    let registrations = load_complete_registration_inventory(connection, generated_count).await?;
    let inventory_sha256 = registration_inventory_digest(&registrations);
    let decisions = no_match_decisions(terminal, &registrations)?;

    // Any pre-existing or partial delivery set is a conflict for a new seal.
    // This transaction must create the complete event set itself.
    let enqueue =
        PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if enqueue != EnqueueOutcome::Inserted {
        return Err(PostgresTerminalError::Conflict);
    }
    let delivery_receipts =
        PostgresGeneratedEventDeliveryRepository::verify_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if delivery_receipts.len() != generated_count {
        return Err(PostgresTerminalError::Conflict);
    }

    project_terminal_and_seal(
        connection,
        terminal,
        &parent,
        &pauses,
        &run_status,
        NoMatchProjectionPlan {
            registration_count: registrations.len(),
            inventory_sha256,
            decisions,
            delivery_receipts,
        },
    )
    .await
}

async fn project_single_generated_child_inner(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    let parent = load_parent(connection, terminal).await?;
    let pauses = consumed_cancel_rows(connection, &parent).await?;
    let run_status: String =
        sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=$1 FOR UPDATE")
            .bind(parent.facts.run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    let existing = sqlx::query(
        "SELECT receipt_id,payload,payload_sha256,match_evidence,match_evidence_sha256,
                receipt_binding,receipt_binding_sha256
         FROM native_finalizations WHERE run_id=$1 FOR UPDATE",
    )
    .bind(parent.facts.run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?;
    if let Some(row) = existing {
        return verify_generated_child_replay(
            connection,
            terminal,
            &parent,
            &pauses,
            &run_status,
            row,
            GeneratedChildCheckMode::SchedulingReady,
        )
        .await
        .map(|(confirmed, _)| confirmed);
    }

    if terminal.payload().status == TerminalStatus::Cancelled
        || terminal.payload().finished_at_ms > MAX_EXACT_MS
        || terminal.payload().all_generated_events().next().is_none()
        || !pauses.is_empty()
        || !matches!(run_status.as_str(), "queued" | "running")
    {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    let finish_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM function_finishes WHERE run_id=$1")
            .bind(parent.facts.run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    if finish_count != 0 {
        return Err(PostgresTerminalError::Conflict);
    }

    let generated_count = terminal.payload().all_generated_events().count();
    lock_registration_inventory(connection).await?;
    let registrations = load_complete_registration_inventory(connection, generated_count).await?;
    let inventory_sha256 = registration_inventory_digest(&registrations);
    let (decisions, candidate) = select_single_generated_child(terminal, &registrations)?;
    let generated = terminal
        .payload()
        .all_generated_events()
        .nth(candidate.generated_index)
        .ok_or(PostgresTerminalError::Conflict)?;
    let now = terminal.payload().finished_at_ms;
    let child_run_id = ulid::Ulid::new();
    let source = versioned_child_source(
        terminal,
        &parent,
        &candidate,
        generated,
        1,
        child_run_id.to_string(),
        now,
    )?;
    let preflight = crate::internal_child::prepare_internal_child_versioned(&source, now)
        .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
    let size_bound = serde_json::to_vec(&decisions)
        .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?
        .len()
        .checked_add(preflight.source_bytes().len())
        .and_then(|size| size.checked_add(preflight.witness().as_bytes().len()))
        .and_then(|size| size.checked_add(generated_count.checked_mul(256)?))
        .and_then(|size| size.checked_add(2048))
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    if size_bound > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }

    // Event rows and their complete delivery set are transaction-scoped with
    // the child reservation, run, source, links, and final seal.
    let enqueue =
        PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if enqueue != EnqueueOutcome::Inserted {
        return Err(PostgresTerminalError::Conflict);
    }
    let delivery_receipts =
        PostgresGeneratedEventDeliveryRepository::verify_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if delivery_receipts.len() != generated_count {
        return Err(PostgresTerminalError::Conflict);
    }
    let selected_delivery = delivery_receipts
        .get(candidate.generated_index)
        .filter(|receipt| {
            usize::try_from(receipt.generated_index).ok() == Some(candidate.generated_index)
                && receipt.event_internal_id.to_vec()
                    == ulid::Ulid::from_string(&generated.internal_id)
                        .map(|id| id.to_bytes().to_vec())
                        .unwrap_or_default()
                && receipt.event_external_id == generated.external_id
        })
        .ok_or(PostgresTerminalError::Conflict)?;
    let source = versioned_child_source(
        terminal,
        &parent,
        &candidate,
        generated,
        selected_delivery.event_row_id,
        child_run_id.to_string(),
        now,
    )?;
    let prepared = crate::internal_child::prepare_internal_child_versioned(&source, now)
        .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;

    let repository = PostgresEventRunRepository;
    repository
        .prune_expired_function_events(connection, now)
        .await
        .map_err(map_event_run_error)?;
    let identity = parent.source.identity();
    let reservation_key = (
        identity.account_id.as_str(),
        identity.env_id.as_str(),
        candidate.registration.function_id.as_str(),
        generated.external_id.as_str(),
    );
    if read_function_event_reservation(connection, reservation_key)
        .await?
        .is_some_and(|existing| existing.expires_at_ms >= now)
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let expires_at_ms = now
        .checked_add(86_400_000)
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    let reservation = FunctionEventReservation {
        account_id: identity.account_id.clone(),
        workspace_id: identity.env_id.clone(),
        function_id: candidate.registration.function_id.clone(),
        event_id: generated.external_id.clone(),
        run_id: child_run_id.to_bytes(),
        created_at_ms: now,
        expires_at_ms,
    };
    if !repository
        .reserve_function_event(connection, &reservation)
        .await
        .map_err(map_event_run_error)?
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let readback = read_function_event_reservation(connection, reservation_key)
        .await?
        .ok_or(PostgresTerminalError::Conflict)?;
    if readback.account_id != reservation.account_id
        || readback.workspace_id != reservation.workspace_id
        || readback.function_id != reservation.function_id
        || readback.event_id != reservation.event_id
        || readback.run_id != reservation.run_id
        || readback.created_at_ms != reservation.created_at_ms
        || readback.expires_at_ms != reservation.expires_at_ms
    {
        return Err(PostgresTerminalError::Conflict);
    }

    persist_postgres_versioned_child_for_test(connection, &source, &prepared, now)
        .await
        .map_err(map_event_run_error)?;
    let child = capture_generated_child_receipt(
        connection,
        &candidate,
        generated,
        selected_delivery.event_row_id,
        &source,
        &prepared,
        &reservation,
    )
    .await?;
    project_terminal_and_seal_single_child(
        connection,
        terminal,
        &parent,
        &pauses,
        &run_status,
        GeneratedChildProjectionPlan {
            registration_count: registrations.len(),
            inventory_sha256,
            decisions,
            delivery_receipts,
            child,
        },
    )
    .await
}

async fn project_multiple_generated_children_inner(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    let parent = load_parent(connection, terminal).await?;
    let pauses = consumed_cancel_rows(connection, &parent).await?;
    let run_status: String =
        sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=$1 FOR UPDATE")
            .bind(parent.facts.run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    let existing = sqlx::query(
        "SELECT receipt_id,payload,payload_sha256,match_evidence,match_evidence_sha256,
                receipt_binding,receipt_binding_sha256
         FROM native_finalizations WHERE run_id=$1 FOR UPDATE",
    )
    .bind(parent.facts.run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?;
    if let Some(row) = existing {
        return verify_generated_multiple_children_replay(
            connection,
            terminal,
            &parent,
            &pauses,
            &run_status,
            row,
            GeneratedChildCheckMode::SchedulingReady,
        )
        .await
        .map(|(confirmed, _)| confirmed);
    }

    if terminal.payload().status == TerminalStatus::Cancelled
        || terminal.payload().finished_at_ms > MAX_EXACT_MS
        || terminal.payload().all_generated_events().next().is_none()
        || !pauses.is_empty()
        || !matches!(run_status.as_str(), "queued" | "running")
    {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    let finish_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM function_finishes WHERE run_id=$1")
            .bind(parent.facts.run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    if finish_count != 0 {
        return Err(PostgresTerminalError::Conflict);
    }

    let generated_count = terminal.payload().all_generated_events().count();
    lock_registration_inventory(connection).await?;
    let registrations = load_complete_registration_inventory(connection, generated_count).await?;
    let registration_bytes = registration_inventory_bytes(&registrations)?;
    let inventory_sha256 = registration_inventory_digest(&registrations);
    let (mut decisions, selections) = select_multiple_generated_children(terminal, &registrations)?;
    validate_multiple_child_reservation_keys(terminal, &selections)?;

    let enqueue =
        PostgresGeneratedEventDeliveryRepository::enqueue_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if enqueue != EnqueueOutcome::Inserted {
        return Err(PostgresTerminalError::Conflict);
    }
    let delivery_receipts =
        PostgresGeneratedEventDeliveryRepository::verify_terminal_in(connection, terminal)
            .await
            .map_err(map_delivery_error)?;
    if delivery_receipts.len() != generated_count
        || delivery_receipts
            .iter()
            .enumerate()
            .any(|(index, receipt)| {
                usize::try_from(receipt.generated_index).ok() != Some(index)
                    || terminal
                        .payload()
                        .all_generated_events()
                        .nth(index)
                        .is_none_or(|generated| {
                            ulid::Ulid::from_string(&generated.internal_id)
                                .map_or(true, |internal_id| {
                                    internal_id.to_bytes() != receipt.event_internal_id
                                })
                                || generated.external_id != receipt.event_external_id
                        })
            })
    {
        return Err(PostgresTerminalError::Conflict);
    }

    let identity = parent.source.identity();
    let mut candidates = Vec::with_capacity(selections.len());
    for selection in selections {
        let generated = terminal
            .payload()
            .all_generated_events()
            .nth(selection.candidate.generated_index)
            .ok_or(PostgresTerminalError::Conflict)?;
        let run_id = Ulid::new();
        let reservation = FunctionEventReservation {
            account_id: identity.account_id.clone(),
            workspace_id: identity.env_id.clone(),
            function_id: selection.candidate.registration.function_id.clone(),
            event_id: generated.external_id.clone(),
            run_id: run_id.to_bytes(),
            created_at_ms: terminal.payload().finished_at_ms,
            expires_at_ms: terminal
                .payload()
                .finished_at_ms
                .checked_add(86_400_000)
                .filter(|value| *value <= MAX_EXACT_MS)
                .ok_or(PostgresTerminalError::UnsupportedTerminal)?,
        };
        candidates.push(GeneratedMultipleChildCandidate {
            matrix_index: selection.matrix_index,
            candidate: selection.candidate,
            run_id: run_id.to_string(),
            reservation,
        });
    }

    // Reserve all keys in one global order before reading any reservation row.
    // The returned outcomes are restored to matrix order for evidence.
    let reservations = candidates
        .iter()
        .map(|candidate| candidate.reservation.clone())
        .collect::<Vec<_>>();
    let outcomes = reserve_generated_children_sorted(
        connection,
        &reservations,
        terminal.payload().finished_at_ms,
    )
    .await?;
    for (candidate, outcome) in candidates.iter().zip(&outcomes) {
        let decision = decisions
            .get_mut(candidate.matrix_index)
            .ok_or(PostgresTerminalError::Conflict)?;
        if outcome.inserted {
            if outcome.winner.is_some() {
                return Err(PostgresTerminalError::Conflict);
            }
            decision.disposition = "scheduled_child".into();
            decision.dedupe_winner = None;
        } else {
            decision.disposition = "deduplicated".into();
            decision.dedupe_winner = Some(
                outcome
                    .winner
                    .clone()
                    .ok_or(PostgresTerminalError::Conflict)?,
            );
        }
    }

    let mut prepared_children = Vec::new();
    let mut source_witness_bytes = 0_usize;
    for (candidate, outcome) in candidates.iter().zip(&outcomes) {
        if !outcome.inserted {
            continue;
        }
        let generated = terminal
            .payload()
            .all_generated_events()
            .nth(candidate.candidate.generated_index)
            .ok_or(PostgresTerminalError::Conflict)?;
        let receipt = delivery_receipts
            .get(candidate.candidate.generated_index)
            .ok_or(PostgresTerminalError::Conflict)?;
        let source = versioned_child_source(
            terminal,
            &parent,
            &candidate.candidate,
            generated,
            receipt.event_row_id,
            candidate.run_id.clone(),
            terminal.payload().finished_at_ms,
        )?;
        let prepared = crate::internal_child::prepare_internal_child_versioned(
            &source,
            terminal.payload().finished_at_ms,
        )
        .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
        source_witness_bytes = source_witness_bytes
            .checked_add(prepared.source_bytes().len())
            .and_then(|total| total.checked_add(prepared.witness().as_bytes().len()))
            .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
        prepared_children.push((candidate, source, prepared));
    }

    let aggregate_payload_bytes = registration_bytes
        .checked_add(source_witness_bytes)
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    preflight_multiple_children_evidence_bound(
        aggregate_payload_bytes,
        &decisions,
        &delivery_receipts,
        prepared_children.len(),
    )?;

    let mut children = Vec::with_capacity(prepared_children.len());
    for (candidate, source, prepared) in prepared_children {
        let reservation = &candidate.reservation;
        persist_postgres_versioned_child_for_test(
            connection,
            &source,
            &prepared,
            terminal.payload().finished_at_ms,
        )
        .await
        .map_err(map_event_run_error)?;
        let generated = terminal
            .payload()
            .all_generated_events()
            .nth(candidate.candidate.generated_index)
            .ok_or(PostgresTerminalError::Conflict)?;
        let receipt = delivery_receipts
            .get(candidate.candidate.generated_index)
            .ok_or(PostgresTerminalError::Conflict)?;
        children.push(
            capture_generated_child_receipt(
                connection,
                &candidate.candidate,
                generated,
                receipt.event_row_id,
                &source,
                &prepared,
                reservation,
            )
            .await?,
        );
    }

    project_terminal_and_seal_multiple_children(
        connection,
        terminal,
        &parent,
        &pauses,
        &run_status,
        GeneratedMultipleChildProjectionPlan {
            registration_count: registrations.len(),
            inventory_sha256,
            decisions,
            delivery_receipts,
            children,
            aggregate_payload_bytes,
        },
    )
    .await
}

fn select_multiple_generated_children(
    terminal: &TerminalPayload,
    registrations: &[Registration],
) -> Result<
    (
        Vec<GeneratedMultipleChildDecisionV2>,
        Vec<GeneratedMultipleChildSelection>,
    ),
    PostgresTerminalError,
> {
    let generated_count = terminal.payload().all_generated_events().count();
    let pair_count = generated_count
        .checked_mul(registrations.len())
        .filter(|pairs| {
            *pairs <= crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2
        })
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    let mut decisions = Vec::with_capacity(pair_count);
    let mut selections = Vec::new();
    for (index, generated) in terminal.payload().all_generated_events().enumerate() {
        let generated_index =
            u16::try_from(index).map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
        if usize::from(generated.generated_index) != index {
            return Err(PostgresTerminalError::InvalidSource);
        }
        let event = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
        let event_map: serde_json::Value = event
            .map_json()
            .ok()
            .and_then(|json| serde_json::from_str(&json).ok())
            .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
        for registration in registrations {
            let selection = crate::operation_store::terminal_store::matcher::select_postgres_generated_child_for_test(
                registration.function_id.clone(),
                registration.app_id.clone(),
                registration.app_method.clone(),
                registration.config.clone(),
                &event.name,
                &event_map,
            )
            .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
            let matrix_index = decisions.len();
            match selection {
                Some((schedule, matching_trigger_indices)) => {
                    selections.push(GeneratedMultipleChildSelection {
                        matrix_index,
                        candidate: GeneratedChildCandidate {
                            generated_index: index,
                            registration: registration.clone(),
                            schedule,
                            matching_trigger_indices: matching_trigger_indices.clone(),
                        },
                    });
                    decisions.push(GeneratedMultipleChildDecisionV2 {
                        generated_index,
                        function_id: registration.function_id.clone(),
                        disposition: "scheduled_child".into(),
                        matching_trigger_indices,
                        dedupe_winner: None,
                    });
                }
                None => decisions.push(GeneratedMultipleChildDecisionV2 {
                    generated_index,
                    function_id: registration.function_id.clone(),
                    disposition: "skipped".into(),
                    matching_trigger_indices: Vec::new(),
                    dedupe_winner: None,
                }),
            }
        }
    }
    if selections.is_empty() {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    validate_multiple_child_decision_matrix(&decisions, generated_count, registrations.len())?;
    Ok((decisions, selections))
}

fn validate_multiple_child_reservation_keys(
    terminal: &TerminalPayload,
    selections: &[GeneratedMultipleChildSelection],
) -> Result<(), PostgresTerminalError> {
    let mut keys = std::collections::HashSet::with_capacity(selections.len());
    for selection in selections {
        let generated = terminal
            .payload()
            .all_generated_events()
            .nth(selection.candidate.generated_index)
            .ok_or(PostgresTerminalError::Conflict)?;
        let key = (
            selection.candidate.registration.function_id.as_str(),
            generated.external_id.as_str(),
        );
        if !keys.insert(key) {
            return Err(PostgresTerminalError::Conflict);
        }
    }
    Ok(())
}

fn reservation_order_key(reservation: &FunctionEventReservation) -> (&str, &str, &str, &str) {
    (
        &reservation.account_id,
        &reservation.workspace_id,
        &reservation.function_id,
        &reservation.event_id,
    )
}

async fn reserve_generated_children_sorted(
    connection: &mut PgConnection,
    reservations: &[FunctionEventReservation],
    now_ms: i64,
) -> Result<Vec<GeneratedReservationOutcome>, PostgresTerminalError> {
    let mut seen_keys = std::collections::HashSet::with_capacity(reservations.len());
    if reservations
        .iter()
        .any(|reservation| !seen_keys.insert(reservation_order_key(reservation)))
    {
        return Err(PostgresTerminalError::Conflict);
    }

    let repository = PostgresEventRunRepository;
    let mut order = (0..reservations.len()).collect::<Vec<_>>();
    order.sort_by(|left, right| {
        reservation_order_key(&reservations[*left])
            .cmp(&reservation_order_key(&reservations[*right]))
            .then_with(|| left.cmp(right))
    });

    let mut inserted = vec![false; reservations.len()];
    for index in order {
        inserted[index] = repository
            .reserve_function_event(connection, &reservations[index])
            .await
            .map_err(map_event_run_error)?;
    }

    // Readbacks happen only after every atomic reservation has acquired its
    // row lock in the same full-key order.
    let mut outcomes = Vec::with_capacity(reservations.len());
    for (reservation, was_inserted) in reservations.iter().zip(inserted) {
        let key = (
            reservation.account_id.as_str(),
            reservation.workspace_id.as_str(),
            reservation.function_id.as_str(),
            reservation.event_id.as_str(),
        );
        let retained = read_function_event_reservation(connection, key)
            .await?
            .ok_or(PostgresTerminalError::Conflict)?;
        if !reservation_rows_share_key(&retained, reservation) {
            return Err(PostgresTerminalError::Conflict);
        }
        if was_inserted {
            if !reservation_rows_equal(&retained, reservation) {
                return Err(PostgresTerminalError::Conflict);
            }
            outcomes.push(GeneratedReservationOutcome {
                inserted: true,
                winner: None,
            });
        } else {
            let winner = validate_live_reservation_winner(&retained, now_ms)?;
            outcomes.push(GeneratedReservationOutcome {
                inserted: false,
                winner: Some(winner),
            });
        }
    }
    repository
        .prune_expired_function_events(connection, now_ms)
        .await
        .map_err(map_event_run_error)?;
    Ok(outcomes)
}

fn reservation_rows_share_key(
    left: &FunctionEventReservation,
    right: &FunctionEventReservation,
) -> bool {
    left.account_id == right.account_id
        && left.workspace_id == right.workspace_id
        && left.function_id == right.function_id
        && left.event_id == right.event_id
}

fn reservation_rows_equal(
    left: &FunctionEventReservation,
    right: &FunctionEventReservation,
) -> bool {
    reservation_rows_share_key(left, right)
        && left.run_id == right.run_id
        && left.created_at_ms == right.created_at_ms
        && left.expires_at_ms == right.expires_at_ms
}

fn validate_live_reservation_winner(
    reservation: &FunctionEventReservation,
    now_ms: i64,
) -> Result<GeneratedReservationWinnerV1, PostgresTerminalError> {
    if !(0..=now_ms).contains(&reservation.created_at_ms)
        || reservation.expires_at_ms < now_ms
        || reservation.expires_at_ms > MAX_EXACT_MS
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let run_id = Ulid::from_bytes(reservation.run_id).to_string();
    if !is_canonical_ulid(&run_id) {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(GeneratedReservationWinnerV1 {
        run_id,
        created_at_ms: reservation.created_at_ms,
        expires_at_ms: reservation.expires_at_ms,
    })
}

fn registration_inventory_bytes(
    registrations: &[Registration],
) -> Result<usize, PostgresTerminalError> {
    registrations
        .iter()
        .try_fold(0_usize, |total, registration| {
            total
                .checked_add(registration.function_id.len())
                .and_then(|value| {
                    value.checked_add(registration.app_id.as_deref().map_or(0, str::len))
                })
                .and_then(|value| {
                    value.checked_add(registration.app_method.as_deref().map_or(0, str::len))
                })
                .and_then(|value| value.checked_add(registration.config.len()))
                .ok_or(PostgresTerminalError::UnsupportedTerminal)
        })
}

fn preflight_multiple_children_evidence_bound(
    aggregate_payload_bytes: usize,
    decisions: &[GeneratedMultipleChildDecisionV2],
    deliveries: &[GeneratedEventDeliveryReceipt],
    scheduled_child_count: usize,
) -> Result<(), PostgresTerminalError> {
    let decision_bytes = serde_json::to_vec(decisions)
        .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?
        .len();
    let delivery_bytes = serde_json::to_vec(&delivery_evidence(deliveries)?)
        .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?
        .len();
    let child_receipt_bound = scheduled_child_count
        .checked_mul(512)
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    let total = aggregate_payload_bytes
        .checked_add(decision_bytes)
        .and_then(|value| value.checked_add(delivery_bytes))
        .and_then(|value| value.checked_add(child_receipt_bound))
        .and_then(|value| value.checked_add(2048))
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    if total > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    Ok(())
}

fn select_single_generated_child(
    terminal: &TerminalPayload,
    registrations: &[Registration],
) -> Result<(Vec<GeneratedChildDecisionV1>, GeneratedChildCandidate), PostgresTerminalError> {
    let generated_count = terminal.payload().all_generated_events().count();
    let pair_count = generated_count
        .checked_mul(registrations.len())
        .filter(|pairs| {
            *pairs <= crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2
        })
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    let mut decisions = Vec::with_capacity(pair_count);
    let mut candidate = None;
    for (index, generated) in terminal.payload().all_generated_events().enumerate() {
        let generated_index =
            u16::try_from(index).map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
        if usize::from(generated.generated_index) != index {
            return Err(PostgresTerminalError::InvalidSource);
        }
        let event = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
        let event_map: serde_json::Value = event
            .map_json()
            .ok()
            .and_then(|json| serde_json::from_str(&json).ok())
            .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
        for registration in registrations {
            let selection = crate::operation_store::terminal_store::matcher::select_postgres_generated_child_for_test(
                registration.function_id.clone(),
                registration.app_id.clone(),
                registration.app_method.clone(),
                registration.config.clone(),
                &event.name,
                &event_map,
            )
            .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
            match selection {
                Some((schedule, matching_trigger_indices)) => {
                    if candidate.is_some() {
                        return Err(PostgresTerminalError::UnsupportedTerminal);
                    }
                    candidate = Some(GeneratedChildCandidate {
                        generated_index: index,
                        registration: registration.clone(),
                        schedule,
                        matching_trigger_indices: matching_trigger_indices.clone(),
                    });
                    decisions.push(GeneratedChildDecisionV1 {
                        generated_index,
                        function_id: registration.function_id.clone(),
                        disposition: "scheduled_child".into(),
                        matching_trigger_indices,
                    });
                }
                None => decisions.push(GeneratedChildDecisionV1 {
                    generated_index,
                    function_id: registration.function_id.clone(),
                    disposition: "no_matching_trigger".into(),
                    matching_trigger_indices: Vec::new(),
                }),
            }
        }
    }
    let candidate = candidate.ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    validate_single_child_decisions(&decisions, generated_count, registrations.len(), &candidate)?;
    Ok((decisions, candidate))
}

fn versioned_child_source(
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    candidate: &GeneratedChildCandidate,
    generated: &native_step_state::terminal::GeneratedEventV1,
    event_row_id: i64,
    child_run_id: String,
    now: i64,
) -> Result<InternalSourceVersionedV2, PostgresTerminalError> {
    let version = u32::try_from(candidate.schedule.function_version)
        .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
    let internal_id = ulid::Ulid::from_string(&generated.internal_id)
        .map_err(|_| PostgresTerminalError::InvalidSource)?;
    let event: ProjectionEventV1 = ProjectionEventV1::from_json(&generated.delivery_event_json)
        .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
    let event_map: serde_json::Value = event
        .map_json()
        .ok()
        .and_then(|json| serde_json::from_str(&json).ok())
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    let function = &candidate.schedule;
    Ok(InternalSourceVersionedV2 {
        v: 2,
        identity: native_step_state::RunIdentity {
            run_id: child_run_id,
            function_id: candidate.registration.function_id.clone(),
            app_id: function.app_id.clone(),
            account_id: parent.source.identity().account_id.clone(),
            env_id: parent.source.identity().env_id.clone(),
        },
        internal_event_id: generated.internal_id.clone(),
        function: native_step_state::schedule::ScheduleFunction {
            version,
            name: function.name.clone(),
            slug: function.slug.clone(),
            step_id: function.step_id.clone(),
            step_name: function.step_name.clone(),
            step_uri: function.step_uri.clone(),
            retries: u32::try_from(function.retries)
                .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?,
            priority_factor: Some(function.priority_factor(&event_map))
                .filter(|factor| *factor != 0),
        },
        event_json: generated.delivery_event_json.clone(),
        received_at_ms: now,
        scheduled_at_ms: now.max(event.ts),
        provenance: TerminalProvenanceWire::V2(TerminalProvenanceV2 {
            v: 2,
            parent_run_id: parent.source.identity().run_id.clone(),
            parent_outbox_id: source_outbox_id(&parent.facts)?,
            parent_source_sha256: parent.facts.source_sha256.clone(),
            parent_schedule_sha256: parent.facts.schedule_sha256.clone(),
            terminal_sha256: terminal.digest().to_owned(),
            status: terminal.payload().status,
            generated_index: u16::from(generated.generated_index),
            event_rowid: event_row_id,
            external_event_id: generated.external_id.clone(),
            internal_event_id: internal_id.to_string(),
        }),
    })
}

async fn read_function_event_reservation(
    connection: &mut PgConnection,
    key: (&str, &str, &str, &str),
) -> Result<Option<FunctionEventReservation>, PostgresTerminalError> {
    let row = sqlx::query(
        "SELECT account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms
         FROM native_function_event_dedupe
         WHERE account_id=$1 AND workspace_id=$2 AND function_id=$3 AND event_id=$4",
    )
    .bind(key.0)
    .bind(key.1)
    .bind(key.2)
    .bind(key.3)
    .fetch_optional(&mut *connection)
    .await?;
    row.map(|row| {
        let run_id: Vec<u8> = row.try_get("run_id")?;
        let run_id: [u8; 16] = run_id
            .try_into()
            .map_err(|_| sqlx::Error::Protocol("reservation run ID is not 16 bytes".into()))?;
        Ok(FunctionEventReservation {
            account_id: row.try_get("account_id")?,
            workspace_id: row.try_get("workspace_id")?,
            function_id: row.try_get("function_id")?,
            event_id: row.try_get("event_id")?,
            run_id,
            created_at_ms: row.try_get("created_at_ms")?,
            expires_at_ms: row.try_get("expires_at_ms")?,
        })
    })
    .transpose()
    .map_err(PostgresTerminalError::Sql)
}

fn map_event_run_error(
    error: crate::event_run_store::EventRunRepositoryError,
) -> PostgresTerminalError {
    match error {
        crate::event_run_store::EventRunRepositoryError::Sql { source, .. } => {
            PostgresTerminalError::Sql(source)
        }
        crate::event_run_store::EventRunRepositoryError::InvalidSource(_) => {
            PostgresTerminalError::Conflict
        }
    }
}

async fn lock_registration_inventory(
    connection: &mut PgConnection,
) -> Result<(), PostgresTerminalError> {
    // Parent and finalization reads happen before we know this is a new seal.
    // Under repeatable-read or serializable, a lock wait cannot refresh their
    // transaction snapshot, so fail closed instead of sealing stale inventory.
    let isolation: String = sqlx::query_scalar("SHOW transaction_isolation")
        .fetch_one(&mut *connection)
        .await?;
    if isolation != "read committed" {
        return Err(PostgresTerminalError::Conflict);
    }

    // Go registration transactions acquire the app table before changing
    // functions. Keep the same table-lock order and hold both locks through
    // commit so raw SQL writers are serialized with the no-match inventory.
    sqlx::query("LOCK TABLE apps IN SHARE MODE")
        .execute(&mut *connection)
        .await?;
    sqlx::query("LOCK TABLE functions IN SHARE MODE")
        .execute(&mut *connection)
        .await?;
    Ok(())
}

async fn load_complete_registration_inventory(
    connection: &mut PgConnection,
    generated_count: usize,
) -> Result<Vec<Registration>, PostgresTerminalError> {
    let generated_count =
        i64::try_from(generated_count).map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
    if generated_count <= 0 {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    let max_pairs =
        i64::try_from(crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2)
            .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
    // The legacy apps/functions schema has no tenant columns, so its active
    // registration inventory is global, as it is in SQLite. Delivery rows are
    // still bound to the authenticated parent's account and workspace.
    let result = sqlx::query(
        "WITH active AS MATERIALIZED (
             SELECT rtrim(f.id::text) AS function_id,
                    rtrim(f.app_id::text) AS app_id,
                    convert_to(f.config,'UTF8') AS config_bytes,
                    a.method::text AS app_method,
                    octet_length(rtrim(f.id::text))::bigint
                      + coalesce(octet_length(rtrim(f.app_id::text)),0)
                      + octet_length(f.config)
                      + coalesce(octet_length(a.method),0) AS registration_bytes
             FROM functions f
             LEFT JOIN apps a ON a.id=f.app_id
             WHERE f.archived_at IS NULL AND a.archived_at IS NULL
         ), inventory_size AS (
             SELECT count(*)::bigint AS registration_count,
                    coalesce(sum(registration_bytes),0)::bigint AS inventory_bytes
             FROM active
         )
         SELECT inventory_size.registration_count, inventory_size.inventory_bytes,
                bounded.function_id, bounded.app_id, bounded.config_bytes, bounded.app_method
         FROM inventory_size
         LEFT JOIN LATERAL (
             SELECT function_id, app_id, config_bytes, app_method
             FROM active
             WHERE inventory_size.registration_count <= $1
               AND inventory_size.inventory_bytes <= $2
               AND inventory_size.registration_count <= $3 / $4
             ORDER BY function_id COLLATE \"C\"
             LIMIT $5
         ) AS bounded ON TRUE
         ORDER BY bounded.function_id COLLATE \"C\"",
    )
    .bind(MAX_INVENTORY_COUNT)
    .bind(MAX_INVENTORY_BYTES)
    .bind(max_pairs)
    .bind(generated_count)
    .bind(MAX_INVENTORY_COUNT + 1)
    .fetch_all(&mut *connection)
    .await?;

    let first = result.first().ok_or(PostgresTerminalError::Conflict)?;
    let count: i64 = first.try_get("registration_count")?;
    let bytes: i64 = first.try_get("inventory_bytes")?;
    validate_inventory_limits(count, bytes, generated_count)?;
    let mut registrations = Vec::with_capacity(
        usize::try_from(count).map_err(|_| PostgresTerminalError::UnsupportedTerminal)?,
    );
    for row in &result {
        let function_id: Option<String> = row.try_get("function_id")?;
        let Some(function_id) = function_id else {
            continue;
        };
        let app_id: Option<String> = row.try_get("app_id")?;
        let config: Vec<u8> = row.try_get("config_bytes")?;
        let app_method: Option<String> = row.try_get("app_method")?;
        registrations.push(Registration {
            function_id,
            app_id,
            app_method,
            config,
        });
    }
    if registrations.len() != usize::try_from(count).map_err(|_| PostgresTerminalError::Conflict)?
        || registrations
            .windows(2)
            .any(|pair| pair[0].function_id.as_bytes() >= pair[1].function_id.as_bytes())
    {
        return Err(PostgresTerminalError::Conflict);
    }
    let returned_bytes = registrations.iter().try_fold(0_i64, |total, registration| {
        let row_bytes = i64::try_from(registration.function_id.len())
            .ok()?
            .checked_add(i64::try_from(registration.app_id.as_deref().map_or(0, str::len)).ok()?)?
            .checked_add(i64::try_from(registration.config.len()).ok()?)?
            .checked_add(
                i64::try_from(registration.app_method.as_deref().map_or(0, str::len)).ok()?,
            )?;
        total.checked_add(row_bytes)
    });
    if returned_bytes != Some(bytes) {
        return Err(PostgresTerminalError::Conflict);
    }
    Ok(registrations)
}

fn validate_inventory_limits(
    registration_count: i64,
    inventory_bytes: i64,
    generated_count: i64,
) -> Result<(), PostgresTerminalError> {
    if registration_count < 0
        || inventory_bytes < 0
        || generated_count <= 0
        || registration_count > MAX_INVENTORY_COUNT
        || inventory_bytes > MAX_INVENTORY_BYTES
        || registration_count
            .checked_mul(generated_count)
            .is_none_or(|pairs| {
                pairs
                    > crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2
                        as i64
            })
    {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    Ok(())
}

fn registration_inventory_digest(registrations: &[Registration]) -> String {
    fn add_field(hasher: &mut Sha256, value: Option<&[u8]>) {
        if let Some(value) = value {
            hasher.update([1]);
            hasher.update((value.len() as u64).to_be_bytes());
            hasher.update(value);
        } else {
            hasher.update([0]);
        }
    }

    let mut hasher = Sha256::new();
    hasher.update(b"inngest-pg-active-registration-inventory-v1");
    hasher.update((registrations.len() as u64).to_be_bytes());
    for registration in registrations {
        add_field(&mut hasher, Some(registration.function_id.as_bytes()));
        add_field(
            &mut hasher,
            registration.app_id.as_deref().map(str::as_bytes),
        );
        add_field(
            &mut hasher,
            registration.app_method.as_deref().map(str::as_bytes),
        );
        add_field(&mut hasher, Some(registration.config.as_slice()));
    }
    format!("{:x}", hasher.finalize())
}

fn no_match_decisions(
    terminal: &TerminalPayload,
    registrations: &[Registration],
) -> Result<Vec<NoMatchDecisionV1>, PostgresTerminalError> {
    let pair_count = terminal
        .payload()
        .all_generated_events()
        .count()
        .checked_mul(registrations.len())
        .filter(|pairs| {
            *pairs <= crate::operation_store::terminal_store::matcher::MAX_TERMINAL_MATCH_PAIRS_V2
        })
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    let mut decisions = Vec::with_capacity(pair_count);
    for (index, generated) in terminal.payload().all_generated_events().enumerate() {
        let generated_index =
            u16::try_from(index).map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
        if usize::from(generated.generated_index) != index {
            return Err(PostgresTerminalError::InvalidSource);
        }
        let event = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
        let event_map: serde_json::Value = event
            .map_json()
            .ok()
            .and_then(|json| serde_json::from_str(&json).ok())
            .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
        for registration in registrations {
            crate::operation_store::terminal_store::matcher::require_no_matching_trigger(
                registration.function_id.clone(),
                registration.app_id.clone(),
                registration.app_method.clone(),
                registration.config.clone(),
                &event.name,
                &event_map,
            )
            .map_err(|_| PostgresTerminalError::UnsupportedTerminal)?;
            decisions.push(NoMatchDecisionV1 {
                generated_index,
                function_id: registration.function_id.clone(),
                reason: "no_matching_trigger".into(),
            });
        }
    }
    Ok(decisions)
}

async fn capture_generated_child_receipt(
    connection: &mut PgConnection,
    candidate: &GeneratedChildCandidate,
    generated: &native_step_state::terminal::GeneratedEventV1,
    event_row_id: i64,
    source: &InternalSourceVersionedV2,
    prepared: &crate::internal_child::PreparedVersionedInternalChild,
    reservation: &FunctionEventReservation,
) -> Result<GeneratedChildReceiptV1, PostgresTerminalError> {
    let run_id = source.identity.run_id.as_str();
    let run_row = sqlx::query(
        "SELECT rust_row_id,run_id,function_id,function_version::bigint AS function_version,
                trigger_type,event_id,workspace_id::text AS workspace_id
         FROM function_runs WHERE run_id=$1",
    )
    .bind(
        source
            .identity
            .run_id
            .parse::<ulid::Ulid>()
            .map_err(|_| PostgresTerminalError::InvalidSource)?
            .to_bytes()
            .as_slice(),
    )
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let function_run_row_id: i64 = run_row.try_get("rust_row_id")?;
    let stored_run_id: Vec<u8> = run_row.try_get("run_id")?;
    let stored_event_id: Vec<u8> = run_row.try_get("event_id")?;
    let workspace_id: String = run_row.try_get("workspace_id")?;
    let internal_id = ulid::Ulid::from_string(&generated.internal_id)
        .map_err(|_| PostgresTerminalError::InvalidSource)?;
    if function_run_row_id <= 0
        || stored_run_id.as_slice() != reservation.run_id
        || run_row.try_get::<String, _>("function_id")? != candidate.registration.function_id
        || run_row.try_get::<i64, _>("function_version")? != i64::from(source.function.version)
        || run_row.try_get::<String, _>("trigger_type")? != "event"
        || stored_event_id.as_slice() != internal_id.to_bytes()
        || workspace_id != source.identity.env_id
    {
        return Err(PostgresTerminalError::Conflict);
    }

    let source_outbox_id: i64 =
        sqlx::query_scalar("SELECT id FROM native_outbox WHERE dedupe_key=$1")
            .bind(format!("schedule:{run_id}"))
            .fetch_optional(&mut *connection)
            .await?
            .ok_or(PostgresTerminalError::Conflict)?;
    if source_outbox_id <= 0 || source_outbox_id > MAX_EXACT_MS {
        return Err(PostgresTerminalError::Conflict);
    }
    let outbox = sqlx::query(
        "SELECT id,account_id::text AS account_id,workspace_id::text AS workspace_id,
                dedupe_key,kind,payload,prepared_payload,prepared_sha256,
                round(EXTRACT(EPOCH FROM available_at)*1000)::bigint AS available_at_ms,
                (outcome IS NULL AND attempts=0 AND claim_token IS NULL
                 AND claim_until_ms IS NULL) AS pending
         FROM native_outbox WHERE id=$1",
    )
    .bind(source_outbox_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let owner = sqlx::query("SELECT run_id,owner FROM native_run_owners WHERE outbox_id=$1")
        .bind(source_outbox_id)
        .fetch_optional(&mut *connection)
        .await?;
    let expected_run_id = source.identity.run_id.clone();
    let prepared_payload = std::str::from_utf8(prepared.witness().as_bytes())
        .map_err(|_| PostgresTerminalError::InvalidSource)?;
    let source_sha256 = prepared.source_sha256().to_owned();
    let schedule_sha256 = prepared.witness().digest().to_owned();
    let expected_dedupe_key = format!("schedule:{run_id}");
    let available_at_ms: i64 = outbox.try_get("available_at_ms")?;
    let status = sqlx::query(
        "SELECT function_id,event_internal_id,status FROM native_run_status WHERE run_id=$1",
    )
    .bind(reservation.run_id.as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(PostgresTerminalError::Conflict)?;
    let status_event_id: Vec<u8> = status.try_get("event_internal_id")?;
    if outbox.try_get::<i64, _>("id")? != source_outbox_id
        || outbox.try_get::<String, _>("account_id")? != source.identity.account_id
        || outbox.try_get::<String, _>("workspace_id")? != source.identity.env_id
        || outbox.try_get::<String, _>("dedupe_key")? != expected_dedupe_key
        || outbox.try_get::<String, _>("kind")? != "schedule_run"
        || outbox.try_get::<String, _>("payload")? != prepared.source_payload()
        || outbox
            .try_get::<Option<String>, _>("prepared_payload")?
            .as_deref()
            != Some(prepared_payload)
        || outbox
            .try_get::<Option<String>, _>("prepared_sha256")?
            .as_deref()
            != Some(schedule_sha256.as_str())
        || available_at_ms != reservation.created_at_ms
        || !outbox.try_get::<bool, _>("pending")?
        || !owner.is_some_and(|row| {
            row.try_get::<String, _>("run_id").ok().as_deref() == Some(expected_run_id.as_str())
                && row.try_get::<String, _>("owner").ok().as_deref() == Some("legacy")
        })
        || status.try_get::<String, _>("function_id")? != candidate.registration.function_id
        || status_event_id.as_slice() != internal_id.to_bytes()
        || status.try_get::<String, _>("status")? != "queued"
    {
        return Err(PostgresTerminalError::Conflict);
    }

    Ok(GeneratedChildReceiptV1 {
        generated_index: u16::try_from(candidate.generated_index)
            .map_err(|_| PostgresTerminalError::InvalidSource)?,
        function_id: candidate.registration.function_id.clone(),
        event_row_id,
        event_internal_id: generated.internal_id.clone(),
        event_external_id: generated.external_id.clone(),
        run_id: expected_run_id,
        function_run_row_id,
        source_outbox_id,
        source_sha256,
        schedule_sha256,
        queue_item_sha256: digest(prepared.witness().queue_item().as_bytes()),
        reservation_created_at_ms: reservation.created_at_ms,
        reservation_expires_at_ms: reservation.expires_at_ms,
        available_at_ms,
    })
}

fn validate_single_child_decisions(
    decisions: &[GeneratedChildDecisionV1],
    generated_count: usize,
    registration_count: usize,
    candidate: &GeneratedChildCandidate,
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
    let mut selected = 0;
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
                "no_matching_trigger" if decision.matching_trigger_indices.is_empty() => {}
                "scheduled_child" if !decision.matching_trigger_indices.is_empty() => {
                    selected += 1;
                    if index != candidate.generated_index
                        || decision.function_id != candidate.registration.function_id
                        || decision.matching_trigger_indices != candidate.matching_trigger_indices
                    {
                        return Err(PostgresTerminalError::UnsupportedTerminal);
                    }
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
        }
    }
    if selected != 1 {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    Ok(())
}

fn validate_generated_child_evidence_shape(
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

fn validate_multiple_child_decision_matrix(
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

fn validate_multiple_children_evidence_shape(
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

async fn project_terminal_and_seal_single_child(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    pauses: &[CancelPauseEvidence],
    run_status: &str,
    plan: GeneratedChildProjectionPlan,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    let GeneratedChildProjectionPlan {
        registration_count,
        inventory_sha256,
        decisions,
        delivery_receipts,
        child,
    } = plan;
    let payload_bytes = terminal.as_bytes();
    let payload_sha256 = digest(payload_bytes);
    let receipt_id: i64 = sqlx::query_scalar(
        "INSERT INTO native_finalizations(run_id,payload,payload_sha256,created_at_ms)
         VALUES ($1,$2,$3,$4) RETURNING receipt_id",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(payload_bytes)
    .bind(&payload_sha256)
    .bind(terminal.payload().finished_at_ms)
    .fetch_one(&mut *connection)
    .await?;

    let write = terminal_write(&parent.source, &parent.witness, terminal)?;
    PostgresHistoryTerminalRepository
        .write_terminal(connection, &write)
        .await?;
    let finish_row_id: i64 = sqlx::query_scalar(
        "SELECT rust_row_id FROM function_finishes WHERE run_id=$1 AND status=$2",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(terminal.payload().status.as_str())
    .fetch_one(&mut *connection)
    .await?;
    let updated = sqlx::query(
        "UPDATE native_run_status SET status=$1,blocked_reason=NULL,updated_at=CURRENT_TIMESTAMP
         WHERE run_id=$2 AND status=$3",
    )
    .bind(terminal.payload().status.native_status())
    .bind(parent.facts.run_id.as_slice())
    .bind(run_status)
    .execute(&mut *connection)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }

    let trace = project_finished_trace(connection, parent, terminal).await?;
    sqlx::query("DELETE FROM native_pauses WHERE run_id=$1")
        .bind(&parent.source.identity().run_id)
        .execute(&mut *connection)
        .await?;

    let projection = TerminalProjectionEvidenceV1 {
        v: 1,
        terminal_sha256: payload_sha256.clone(),
        source_sha256: parent.facts.source_sha256.clone(),
        schedule_sha256: parent.facts.schedule_sha256.clone(),
        outbox_id: source_outbox_id(&parent.facts)?,
        run_id: parent.source.identity().run_id.clone(),
        function_run_row_id: parent.run_row_id,
        event_row_id: parent.event_row_id,
        finish_row_id,
        cancel_pauses: pauses.to_vec(),
        trace_id: trace.trace_id.clone(),
        root_span_id: trace.root_span_id.clone(),
        trace_output_span_id: trace.output_span_id.clone(),
    };
    let generated_events = delivery_evidence(&delivery_receipts)?;
    let evidence = GeneratedSingleChildEvidenceV1 {
        v: 1,
        terminal: projection,
        registration_count,
        inventory_sha256,
        decisions,
        generated_events,
        child,
    };
    validate_generated_child_evidence_shape(
        &evidence,
        terminal.payload().all_generated_events().count(),
    )?;
    let evidence_bytes =
        serde_json::to_vec(&evidence).map_err(|_| PostgresTerminalError::InvalidSource)?;
    if evidence_bytes.len() > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    let evidence_sha256 = digest(&evidence_bytes);
    let binding = TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
        v: 1,
        parent_run_id: evidence.terminal.run_id.clone(),
        parent_outbox_id: evidence.terminal.outbox_id,
        source_sha256: evidence.terminal.source_sha256.clone(),
        schedule_sha256: evidence.terminal.schedule_sha256.clone(),
        terminal_sha256: payload_sha256.clone(),
        finished_at_ms: terminal.payload().finished_at_ms,
        receipt_rowid: receipt_id,
        evidence_sha256: evidence_sha256.clone(),
    })
    .map_err(|_| PostgresTerminalError::InvalidSource)?;

    // Delivery and child rows precede the immutable links; sealing the anchor
    // is the final write in the caller's transaction.
    sqlx::query(
        "INSERT INTO native_terminal_anchors
         (run_id,receipt_id,source_outbox_id,source_sha256,schedule_sha256,terminal_sha256,evidence_sha256)
         VALUES ($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(receipt_id)
    .bind(evidence.terminal.outbox_id)
    .bind(&evidence.terminal.source_sha256)
    .bind(&evidence.terminal.schedule_sha256)
    .bind(&payload_sha256)
    .bind(&evidence_sha256)
    .execute(&mut *connection)
    .await?;
    let links = expected_generated_child_links(
        parent,
        finish_row_id,
        pauses,
        &trace,
        &delivery_receipts,
        &evidence.child,
    )?;
    insert_links(connection, &parent.facts.run_id, &links).await?;
    let recorded = sqlx::query(
        "UPDATE native_finalizations
         SET match_evidence=$1,match_evidence_sha256=$2,receipt_binding=$3,receipt_binding_sha256=$4
         WHERE receipt_id=$5 AND match_evidence IS NULL",
    )
    .bind(&evidence_bytes)
    .bind(&evidence_sha256)
    .bind(binding.as_bytes())
    .bind(binding.digest())
    .bind(receipt_id)
    .execute(&mut *connection)
    .await?;
    if recorded.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
    let sealed = sqlx::query(
        "UPDATE native_terminal_anchors SET sealed=TRUE WHERE run_id=$1 AND sealed=FALSE",
    )
    .bind(parent.facts.run_id.as_slice())
    .execute(&mut *connection)
    .await?;
    if sealed.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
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
    Ok(PostgresConfirmedTerminal {
        terminal: terminal.clone(),
        receipt_id,
        binding,
        replayed: false,
    })
}

async fn project_terminal_and_seal_multiple_children(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    pauses: &[CancelPauseEvidence],
    run_status: &str,
    plan: GeneratedMultipleChildProjectionPlan,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    let GeneratedMultipleChildProjectionPlan {
        registration_count,
        inventory_sha256,
        decisions,
        delivery_receipts,
        children,
        aggregate_payload_bytes,
    } = plan;
    let payload_bytes = terminal.as_bytes();
    let payload_sha256 = digest(payload_bytes);
    let receipt_id: i64 = sqlx::query_scalar(
        "INSERT INTO native_finalizations(run_id,payload,payload_sha256,created_at_ms)
         VALUES ($1,$2,$3,$4) RETURNING receipt_id",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(payload_bytes)
    .bind(&payload_sha256)
    .bind(terminal.payload().finished_at_ms)
    .fetch_one(&mut *connection)
    .await?;

    let write = terminal_write(&parent.source, &parent.witness, terminal)?;
    PostgresHistoryTerminalRepository
        .write_terminal(connection, &write)
        .await?;
    let finish_row_id: i64 = sqlx::query_scalar(
        "SELECT rust_row_id FROM function_finishes WHERE run_id=$1 AND status=$2",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(terminal.payload().status.as_str())
    .fetch_one(&mut *connection)
    .await?;
    let updated = sqlx::query(
        "UPDATE native_run_status SET status=$1,blocked_reason=NULL,updated_at=CURRENT_TIMESTAMP
         WHERE run_id=$2 AND status=$3",
    )
    .bind(terminal.payload().status.native_status())
    .bind(parent.facts.run_id.as_slice())
    .bind(run_status)
    .execute(&mut *connection)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }

    let trace = project_finished_trace(connection, parent, terminal).await?;
    sqlx::query("DELETE FROM native_pauses WHERE run_id=$1")
        .bind(&parent.source.identity().run_id)
        .execute(&mut *connection)
        .await?;

    let projection = TerminalProjectionEvidenceV1 {
        v: 1,
        terminal_sha256: payload_sha256.clone(),
        source_sha256: parent.facts.source_sha256.clone(),
        schedule_sha256: parent.facts.schedule_sha256.clone(),
        outbox_id: source_outbox_id(&parent.facts)?,
        run_id: parent.source.identity().run_id.clone(),
        function_run_row_id: parent.run_row_id,
        event_row_id: parent.event_row_id,
        finish_row_id,
        cancel_pauses: pauses.to_vec(),
        trace_id: trace.trace_id.clone(),
        root_span_id: trace.root_span_id.clone(),
        trace_output_span_id: trace.output_span_id.clone(),
    };
    let generated_events = delivery_evidence(&delivery_receipts)?;
    let evidence = GeneratedMultipleChildrenEvidenceV2 {
        v: 2,
        terminal: projection,
        registration_count,
        inventory_sha256,
        decisions,
        generated_events,
        children,
    };
    validate_multiple_children_evidence_shape(
        &evidence,
        terminal.payload().all_generated_events().count(),
        terminal.payload().finished_at_ms,
    )?;
    let evidence_bytes =
        serde_json::to_vec(&evidence).map_err(|_| PostgresTerminalError::InvalidSource)?;
    let total_evidence_bytes = aggregate_payload_bytes
        .checked_add(evidence_bytes.len())
        .ok_or(PostgresTerminalError::UnsupportedTerminal)?;
    if evidence_bytes.len() > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES
        || total_evidence_bytes > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES
    {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    let evidence_sha256 = digest(&evidence_bytes);
    let binding = TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
        v: 1,
        parent_run_id: evidence.terminal.run_id.clone(),
        parent_outbox_id: evidence.terminal.outbox_id,
        source_sha256: evidence.terminal.source_sha256.clone(),
        schedule_sha256: evidence.terminal.schedule_sha256.clone(),
        terminal_sha256: payload_sha256.clone(),
        finished_at_ms: terminal.payload().finished_at_ms,
        receipt_rowid: receipt_id,
        evidence_sha256: evidence_sha256.clone(),
    })
    .map_err(|_| PostgresTerminalError::InvalidSource)?;

    // Delivery and child rows precede the immutable links; sealing the anchor
    // is the final write in the caller's transaction.
    sqlx::query(
        "INSERT INTO native_terminal_anchors
         (run_id,receipt_id,source_outbox_id,source_sha256,schedule_sha256,terminal_sha256,evidence_sha256)
         VALUES ($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(receipt_id)
    .bind(evidence.terminal.outbox_id)
    .bind(&evidence.terminal.source_sha256)
    .bind(&evidence.terminal.schedule_sha256)
    .bind(&payload_sha256)
    .bind(&evidence_sha256)
    .execute(&mut *connection)
    .await?;
    let links = expected_generated_multiple_child_links(
        parent,
        finish_row_id,
        pauses,
        &trace,
        &delivery_receipts,
        &evidence.children,
    )?;
    insert_links(connection, &parent.facts.run_id, &links).await?;
    let recorded = sqlx::query(
        "UPDATE native_finalizations
         SET match_evidence=$1,match_evidence_sha256=$2,receipt_binding=$3,receipt_binding_sha256=$4
         WHERE receipt_id=$5 AND match_evidence IS NULL",
    )
    .bind(&evidence_bytes)
    .bind(&evidence_sha256)
    .bind(binding.as_bytes())
    .bind(binding.digest())
    .bind(receipt_id)
    .execute(&mut *connection)
    .await?;
    if recorded.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
    let sealed = sqlx::query(
        "UPDATE native_terminal_anchors SET sealed=TRUE WHERE run_id=$1 AND sealed=FALSE",
    )
    .bind(parent.facts.run_id.as_slice())
    .execute(&mut *connection)
    .await?;
    if sealed.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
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
    Ok(PostgresConfirmedTerminal {
        terminal: terminal.clone(),
        receipt_id,
        binding,
        replayed: false,
    })
}

async fn project_terminal_and_seal(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    pauses: &[CancelPauseEvidence],
    run_status: &str,
    plan: NoMatchProjectionPlan,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
    let NoMatchProjectionPlan {
        registration_count,
        inventory_sha256,
        decisions,
        delivery_receipts,
    } = plan;
    let payload_bytes = terminal.as_bytes();
    let payload_sha256 = digest(payload_bytes);
    let receipt_id: i64 = sqlx::query_scalar(
        "INSERT INTO native_finalizations(run_id,payload,payload_sha256,created_at_ms)
         VALUES ($1,$2,$3,$4) RETURNING receipt_id",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(payload_bytes)
    .bind(&payload_sha256)
    .bind(terminal.payload().finished_at_ms)
    .fetch_one(&mut *connection)
    .await?;

    let write = terminal_write(&parent.source, &parent.witness, terminal)?;
    PostgresHistoryTerminalRepository
        .write_terminal(connection, &write)
        .await?;
    let finish_row_id: i64 = sqlx::query_scalar(
        "SELECT rust_row_id FROM function_finishes WHERE run_id=$1 AND status=$2",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(terminal.payload().status.as_str())
    .fetch_one(&mut *connection)
    .await?;
    let updated = sqlx::query(
        "UPDATE native_run_status SET status=$1,blocked_reason=NULL,updated_at=CURRENT_TIMESTAMP
         WHERE run_id=$2 AND status=$3",
    )
    .bind(terminal.payload().status.native_status())
    .bind(parent.facts.run_id.as_slice())
    .bind(run_status)
    .execute(&mut *connection)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }

    let trace = project_finished_trace(connection, parent, terminal).await?;
    sqlx::query("DELETE FROM native_pauses WHERE run_id=$1")
        .bind(&parent.source.identity().run_id)
        .execute(&mut *connection)
        .await?;

    let projection = TerminalProjectionEvidenceV1 {
        v: 1,
        terminal_sha256: payload_sha256.clone(),
        source_sha256: parent.facts.source_sha256.clone(),
        schedule_sha256: parent.facts.schedule_sha256.clone(),
        outbox_id: source_outbox_id(&parent.facts)?,
        run_id: parent.source.identity().run_id.clone(),
        function_run_row_id: parent.run_row_id,
        event_row_id: parent.event_row_id,
        finish_row_id,
        cancel_pauses: pauses.to_vec(),
        trace_id: trace.trace_id.clone(),
        root_span_id: trace.root_span_id.clone(),
        trace_output_span_id: trace.output_span_id.clone(),
    };
    let generated_events = delivery_evidence(&delivery_receipts)?;
    let evidence = GeneratedNoMatchEvidenceV1 {
        v: 1,
        terminal: projection,
        registration_count,
        inventory_sha256,
        decisions,
        generated_events,
    };
    validate_no_match_evidence_shape(&evidence, terminal.payload().all_generated_events().count())?;
    let evidence_bytes =
        serde_json::to_vec(&evidence).map_err(|_| PostgresTerminalError::InvalidSource)?;
    if evidence_bytes.len() > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES {
        return Err(PostgresTerminalError::UnsupportedTerminal);
    }
    let evidence_sha256 = digest(&evidence_bytes);
    let binding = TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
        v: 1,
        parent_run_id: evidence.terminal.run_id.clone(),
        parent_outbox_id: evidence.terminal.outbox_id,
        source_sha256: evidence.terminal.source_sha256.clone(),
        schedule_sha256: evidence.terminal.schedule_sha256.clone(),
        terminal_sha256: payload_sha256.clone(),
        finished_at_ms: terminal.payload().finished_at_ms,
        receipt_rowid: receipt_id,
        evidence_sha256: evidence_sha256.clone(),
    })
    .map_err(|_| PostgresTerminalError::InvalidSource)?;

    // The unsealed anchor must exist before its immutable links can be inserted.
    // The actual seal update remains the final write in this transaction.
    sqlx::query(
        "INSERT INTO native_terminal_anchors
         (run_id,receipt_id,source_outbox_id,source_sha256,schedule_sha256,terminal_sha256,evidence_sha256)
         VALUES ($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(parent.facts.run_id.as_slice())
    .bind(receipt_id)
    .bind(evidence.terminal.outbox_id)
    .bind(&evidence.terminal.source_sha256)
    .bind(&evidence.terminal.schedule_sha256)
    .bind(&payload_sha256)
    .bind(&evidence_sha256)
    .execute(&mut *connection)
    .await?;
    let links =
        expected_generated_links(parent, finish_row_id, pauses, &trace, &delivery_receipts)?;
    insert_links(connection, &parent.facts.run_id, &links).await?;
    let recorded = sqlx::query(
        "UPDATE native_finalizations
         SET match_evidence=$1,match_evidence_sha256=$2,receipt_binding=$3,receipt_binding_sha256=$4
         WHERE receipt_id=$5 AND match_evidence IS NULL",
    )
    .bind(&evidence_bytes)
    .bind(&evidence_sha256)
    .bind(binding.as_bytes())
    .bind(binding.digest())
    .bind(receipt_id)
    .execute(&mut *connection)
    .await?;
    if recorded.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
    let sealed = sqlx::query(
        "UPDATE native_terminal_anchors SET sealed=TRUE WHERE run_id=$1 AND sealed=FALSE",
    )
    .bind(parent.facts.run_id.as_slice())
    .execute(&mut *connection)
    .await?;
    if sealed.rows_affected() != 1 {
        return Err(PostgresTerminalError::Conflict);
    }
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
    Ok(PostgresConfirmedTerminal {
        terminal: terminal.clone(),
        receipt_id,
        binding,
        replayed: false,
    })
}

fn delivery_evidence(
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

fn validate_no_match_evidence_shape(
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

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn is_canonical_ulid(value: &str) -> bool {
    ulid::Ulid::from_string(value).is_ok_and(|parsed| parsed.to_string() == value)
}

fn expected_generated_links(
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

fn expected_generated_child_links(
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

fn expected_generated_multiple_child_links(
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

async fn verify_generated_replay(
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

async fn verify_generated_child_replay(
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

async fn verify_generated_multiple_children_replay(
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

async fn verify_generated_child_rows(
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

struct GeneratedChildLifecycleState<'a> {
    owner: &'a str,
    attempts: i64,
    claim_token: Option<&'a str>,
    claim_until_ms: Option<i64>,
    outcome: Option<&'a str>,
    completed: bool,
    recovery_halt: Option<&'a str>,
    run_status: &'a str,
    blocked_reason: Option<&'a str>,
    finish_statuses: &'a [String],
}

fn validate_generated_child_lifecycle(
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

async fn validate_generated_child_seal(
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

async fn validate_generated_multiple_children_seal(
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

async fn verify_terminal_rows(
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

async fn validate_generated_no_match_seal(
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

fn map_delivery_error(error: GeneratedEventDeliveryError) -> PostgresTerminalError {
    match error {
        GeneratedEventDeliveryError::Sql(error) => PostgresTerminalError::Sql(error),
        _ => PostgresTerminalError::Conflict,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres_terminal_store::tests::{
        database, generated_event_delivery_terminal_fixture, require_pg17, seed_running_trace,
    };
    use crate::{
        postgres_schedule_store::PostgresScheduleStore,
        schedule_authority::{
            PersistedScheduleWitness, PreparedWitness, ScheduleCasResult, ScheduleOutcomeEvidence,
        },
    };
    use native_step_state::terminal::{PinnedEventIdentityV1, TerminalInputV1};
    use sqlx::Acquire;
    use std::env;
    use uuid::Uuid;

    #[cfg(test)]
    #[path = "generated_no_match_delivery.rs"]
    mod delivery;

    #[test]
    fn generated_child_lifecycle_accepts_only_consistent_durable_states() {
        let pending = validate_generated_child_lifecycle(
            GeneratedChildCheckMode::DurableDeliveryLookup,
            GeneratedChildLifecycleState {
                owner: "legacy",
                attempts: 0,
                claim_token: None,
                claim_until_ms: None,
                outcome: None,
                completed: false,
                recovery_halt: None,
                run_status: "queued",
                blocked_reason: None,
                finish_statuses: &[],
            },
        );
        assert!(pending.is_ok());

        let claimed = validate_generated_child_lifecycle(
            GeneratedChildCheckMode::DurableDeliveryLookup,
            GeneratedChildLifecycleState {
                owner: "direct",
                attempts: 1,
                claim_token: Some("claim-token"),
                claim_until_ms: Some(30_000),
                outcome: None,
                completed: false,
                recovery_halt: None,
                run_status: "running",
                blocked_reason: None,
                finish_statuses: &[],
            },
        );
        assert!(claimed.is_ok());

        let applied_terminal = validate_generated_child_lifecycle(
            GeneratedChildCheckMode::DurableDeliveryLookup,
            GeneratedChildLifecycleState {
                owner: "direct",
                attempts: 1,
                claim_token: Some("claim-token"),
                claim_until_ms: Some(30_000),
                outcome: Some("applied"),
                completed: true,
                recovery_halt: None,
                run_status: "completed",
                blocked_reason: None,
                finish_statuses: &["Completed".to_owned()],
            },
        );
        assert!(applied_terminal.is_ok());

        for result in [
            validate_generated_child_lifecycle(
                GeneratedChildCheckMode::DurableDeliveryLookup,
                GeneratedChildLifecycleState {
                    owner: "legacy",
                    attempts: 1,
                    claim_token: Some("claim-token"),
                    claim_until_ms: Some(30_000),
                    outcome: None,
                    completed: false,
                    recovery_halt: None,
                    run_status: "queued",
                    blocked_reason: None,
                    finish_statuses: &[],
                },
            ),
            validate_generated_child_lifecycle(
                GeneratedChildCheckMode::DurableDeliveryLookup,
                GeneratedChildLifecycleState {
                    owner: "direct",
                    attempts: 1,
                    claim_token: None,
                    claim_until_ms: Some(30_000),
                    outcome: None,
                    completed: false,
                    recovery_halt: None,
                    run_status: "running",
                    blocked_reason: None,
                    finish_statuses: &[],
                },
            ),
            validate_generated_child_lifecycle(
                GeneratedChildCheckMode::DurableDeliveryLookup,
                GeneratedChildLifecycleState {
                    owner: "direct",
                    attempts: 1,
                    claim_token: Some("claim-token"),
                    claim_until_ms: Some(30_000),
                    outcome: None,
                    completed: false,
                    recovery_halt: None,
                    run_status: "completed",
                    blocked_reason: None,
                    finish_statuses: &[],
                },
            ),
            validate_generated_child_lifecycle(
                GeneratedChildCheckMode::DurableDeliveryLookup,
                GeneratedChildLifecycleState {
                    owner: "direct",
                    attempts: 1,
                    claim_token: Some("claim-token"),
                    claim_until_ms: Some(30_000),
                    outcome: Some("blocked"),
                    completed: true,
                    recovery_halt: None,
                    run_status: "queued",
                    blocked_reason: None,
                    finish_statuses: &[],
                },
            ),
            validate_generated_child_lifecycle(
                GeneratedChildCheckMode::SchedulingReady,
                GeneratedChildLifecycleState {
                    owner: "direct",
                    attempts: 1,
                    claim_token: Some("claim-token"),
                    claim_until_ms: Some(30_000),
                    outcome: Some("applied"),
                    completed: true,
                    recovery_halt: None,
                    run_status: "running",
                    blocked_reason: None,
                    finish_statuses: &[],
                },
            ),
        ] {
            assert!(matches!(result, Err(PostgresTerminalError::Conflict)));
        }
    }

    async fn fixture() -> (PgPool, TerminalPayload, ScheduleSource) {
        let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
            panic!("run rust/scripts/test-postgres-history.sh for PostgreSQL 17 tests");
        };
        let pool = database(&uri).await;
        require_pg17(&pool).await;
        let store = crate::postgres_terminal_store::PostgresTerminalStore::new(pool.clone());
        store.migrate().await.unwrap();
        crate::postgres_event_delivery::PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap();
        let terminal = generated_event_delivery_terminal_fixture(&pool).await;
        let parent =
            ScheduleSource::from_bytes(terminal.payload().source.source_payload.as_bytes())
                .unwrap();
        sqlx::query(
            "UPDATE functions SET archived_at=CURRENT_TIMESTAMP
             WHERE id<>$1 AND archived_at IS NULL",
        )
        .bind(&parent.identity().function_id)
        .execute(&pool)
        .await
        .unwrap();
        seed_running_trace(&pool, &parent).await;
        (pool, terminal, parent)
    }

    async fn single_child_fixture() -> (PgPool, TerminalPayload, ScheduleSource) {
        let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
            panic!("run rust/scripts/test-postgres-history.sh for PostgreSQL 17 tests");
        };
        let pool = database(&uri).await;
        require_pg17(&pool).await;
        let store = crate::postgres_terminal_store::PostgresTerminalStore::new(pool.clone());
        store.migrate().await.unwrap();
        PostgresGeneratedEventDeliveryRepository::migrate(&pool)
            .await
            .unwrap();
        let terminal =
            crate::postgres_terminal_store::tests::generated_single_event_terminal_fixture(&pool)
                .await;
        assert_eq!(terminal.payload().all_generated_events().count(), 1);
        let parent =
            ScheduleSource::from_bytes(terminal.payload().source.source_payload.as_bytes())
                .unwrap();
        sqlx::query(
            "UPDATE functions SET archived_at=CURRENT_TIMESTAMP
             WHERE id<>$1 AND archived_at IS NULL",
        )
        .bind(&parent.identity().function_id)
        .execute(&pool)
        .await
        .unwrap();
        seed_running_trace(&pool, &parent).await;
        (pool, terminal, parent)
    }

    async fn add_matching_registration(
        pool: &PgPool,
        parent: &ScheduleSource,
        event_name: &str,
        name_suffix: &str,
    ) -> String {
        let function_id = Uuid::new_v4().to_string();
        let function_name = format!("selected-{name_suffix}");
        let config = serde_json::json!({
            "fv":1,"name":function_name,"slug":function_name,
            "triggers":[{"event":event_name}],
            "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
        });
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES($1,$2,$3,$3,$4)",
        )
        .bind(&function_id)
        .bind(&parent.identity().app_id)
        .bind(&function_name)
        .bind(config.to_string())
        .execute(pool)
        .await
        .unwrap();
        function_id
    }

    async fn add_matching_registration_for_events(
        pool: &PgPool,
        parent: &ScheduleSource,
        event_names: &[String],
        name_suffix: &str,
    ) -> String {
        let function_id = Uuid::new_v4().to_string();
        let function_name = format!("selected-{name_suffix}");
        let triggers = event_names
            .iter()
            .map(|event_name| serde_json::json!({"event":event_name}))
            .collect::<Vec<_>>();
        let config = serde_json::json!({
            "fv":1,"name":function_name,"slug":function_name,
            "triggers":triggers,
            "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
        });
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES($1,$2,$3,$3,$4)",
        )
        .bind(&function_id)
        .bind(&parent.identity().app_id)
        .bind(&function_name)
        .bind(config.to_string())
        .execute(pool)
        .await
        .unwrap();
        function_id
    }

    async fn insert_expired_reservation(
        pool: &PgPool,
        parent: &ScheduleSource,
        function_id: &str,
        event_id: &str,
        now_ms: i64,
    ) -> [u8; 16] {
        let run_id = Ulid::new().to_bytes();
        sqlx::query(
            "INSERT INTO native_function_event_dedupe
             (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
             VALUES($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(function_id)
        .bind(event_id)
        .bind(run_id.as_slice())
        .bind(now_ms - 60_000)
        .bind(now_ms - 1)
        .execute(pool)
        .await
        .unwrap();
        run_id
    }

    async fn insert_live_reservation(
        pool: &PgPool,
        parent: &ScheduleSource,
        function_id: &str,
        event_id: &str,
        now_ms: i64,
    ) -> [u8; 16] {
        let run_id = Ulid::new().to_bytes();
        sqlx::query(
            "INSERT INTO native_function_event_dedupe
             (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
             VALUES($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(function_id)
        .bind(event_id)
        .bind(run_id.as_slice())
        .bind(now_ms - 60_000)
        .bind(now_ms + 60_000)
        .execute(pool)
        .await
        .unwrap();
        run_id
    }

    fn generated_event_names(terminal: &TerminalPayload) -> Vec<String> {
        terminal
            .payload()
            .all_generated_events()
            .map(|generated| {
                ProjectionEventV1::from_json(&generated.delivery_event_json)
                    .unwrap()
                    .name
            })
            .collect()
    }

    async fn backend_waits_on_registry_lock(observer: &mut PgConnection, pid: i32) -> bool {
        sqlx::query_scalar(
            "SELECT COALESCE(activity.wait_event_type = 'Lock', FALSE)
                    AND EXISTS (
                        SELECT 1 FROM pg_locks AS lock
                        WHERE lock.pid = activity.pid
                          AND lock.locktype = 'relation'
                          AND NOT lock.granted
                          AND lock.relation IN ('apps'::regclass, 'functions'::regclass)
                    )
             FROM pg_stat_activity AS activity
             WHERE activity.pid = $1",
        )
        .bind(pid)
        .fetch_one(&mut *observer)
        .await
        .unwrap()
    }

    async fn backend_waits_on_any_lock(observer: &mut PgConnection, pid: i32) -> bool {
        sqlx::query_scalar(
            "SELECT COALESCE(wait_event_type = 'Lock', FALSE)
             FROM pg_stat_activity
             WHERE pid = $1",
        )
        .bind(pid)
        .fetch_one(&mut *observer)
        .await
        .unwrap()
    }

    pub(super) async fn add_valid_unrelated_registrations(pool: &PgPool, parent: &ScheduleSource) {
        let identity = parent.identity();
        sqlx::query(
            "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url,method)
             VALUES($1,$2,'go','test','ACTIVE','test-checksum','http://127.0.0.1:9999','serve')",
        )
        .bind(&identity.app_id)
        .bind(format!("test-app-{}", Uuid::new_v4()))
        .execute(pool)
        .await
        .unwrap();
        let parent_config = serde_json::json!({
            "fv":1,"name":"parent unrelated","slug":"parent-unrelated",
            "triggers":[{"event":"parent/input"}],
            "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
        });
        sqlx::query("UPDATE functions SET config=$1 WHERE id=$2")
            .bind(parent_config.to_string())
            .bind(&identity.function_id)
            .execute(pool)
            .await
            .unwrap();
        let configs = [
            serde_json::json!({
                "fv":1,"name":"unrelated exact","slug":"unrelated-exact",
                "triggers":[{"event":"orders.created"}],
                "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
            }),
            serde_json::json!({
                "fv":1,"name":"unrelated wildcard","slug":"unrelated-wildcard",
                "triggers":[{"event":"shop/*"}],
                "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
            }),
        ];
        for (index, config) in configs.into_iter().enumerate() {
            let function_id = Uuid::new_v4().to_string();
            sqlx::query(
                "INSERT INTO functions(id,app_id,name,slug,config)
                 VALUES($1,$2,$3,$3,$4)",
            )
            .bind(&function_id)
            .bind(&identity.app_id)
            .bind(format!("no-match-{index}-{function_id}"))
            .bind(config.to_string())
            .execute(pool)
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn postgres_generated_no_match_terminal_seals_and_replays_without_rematching() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let waiting_event = ProjectionEventV1::from_json(
            &terminal
                .payload()
                .all_generated_events()
                .next()
                .unwrap()
                .delivery_event_json,
        )
        .unwrap();
        let recipient_run_id = ulid::Ulid::new().to_string();
        let pause_step_id = format!("generated-wait-{}", Uuid::new_v4());
        let created_at_ms = terminal.payload().finished_at_ms;
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id,step_id,function_id,account_id,workspace_id,event_name,expression,trigger_event,
              created_at_ms,expires_at_ms,state,opcode,cancel)
             VALUES($1,$2,$3,$4,$5,$6,NULL,$7,$8,$9,'pending','WaitForEvent',FALSE)",
        )
        .bind(&recipient_run_id)
        .bind(&pause_step_id)
        .bind(&parent.identity().function_id)
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&waiting_event.name)
        .bind(serde_json::json!({"id":"wait-event","name":waiting_event.name,"data":{},"ts":created_at_ms}).to_string())
        .bind(created_at_ms)
        .bind(created_at_ms + 60_000)
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let first = project_no_matching_generated_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(!first.replayed);
        transaction.commit().await.unwrap();
        drop(connection);

        let generated_count = terminal.payload().all_generated_events().count() as i64;
        let generated_ids = terminal
            .payload()
            .all_generated_events()
            .map(|generated| generated.external_id.clone())
            .collect::<Vec<_>>();
        let reservation_count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_function_event_dedupe
             WHERE account_id=$1 AND workspace_id=$2 AND event_id=ANY($3)",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&generated_ids)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            reservation_count, 0,
            "no-match fixture reserves no generated events"
        );
        let event_count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        let generated_link_count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_terminal_links
             WHERE receipt_run_id=$1 AND kind='event' AND role LIKE 'generated:%'",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(event_count, generated_count);
        assert_eq!(generated_link_count, generated_count);
        let pause_state: String =
            sqlx::query_scalar("SELECT state FROM native_pauses WHERE run_id=$1 AND step_id=$2")
                .bind(&recipient_run_id)
                .bind(&pause_step_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            pause_state, "pending",
            "event pause recipients stay pending"
        );

        // The now matching registration must not affect a sealed replay.
        let generated_name = waiting_event.name;
        let matching_config = serde_json::json!({
            "fv":1,"name":"late matching","slug":"late-matching",
            "triggers":[{"event":generated_name}],
            "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
        });
        let matching_id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES($1,$2,'late-matching','late-matching',$3)",
        )
        .bind(&matching_id)
        .bind(&parent.identity().app_id)
        .bind(matching_config.to_string())
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let replay = project_no_matching_generated_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt_id, first.receipt_id);
        let retained_delivery = generated_event_delivery_receipt_for_test_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            0,
        )
        .await
        .unwrap();
        let stored_delivery = sqlx::query(
            "SELECT generated_index,event_row_id,event_internal_id,event_external_id,delivery_sha256
             FROM native_generated_event_deliveries
             WHERE parent_run_id=$1 AND generated_index=0",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert_eq!(
            retained_delivery.generated_index,
            stored_delivery.get::<i32, _>("generated_index")
        );
        assert_eq!(
            retained_delivery.event_row_id,
            stored_delivery.get::<i64, _>("event_row_id")
        );
        assert_eq!(
            retained_delivery.event_internal_id.as_slice(),
            stored_delivery
                .get::<Vec<u8>, _>("event_internal_id")
                .as_slice()
        );
        assert_eq!(
            retained_delivery.event_external_id,
            stored_delivery.get::<String, _>("event_external_id")
        );
        assert_eq!(
            retained_delivery.delivery_sha256,
            stored_delivery.get::<String, _>("delivery_sha256")
        );
        transaction.commit().await.unwrap();
        drop(connection);

        // A missing delivery conflicts and is not repaired on replay.
        sqlx::query(
            "ALTER TABLE native_generated_event_deliveries
             DISABLE TRIGGER native_generated_event_delivery_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "DELETE FROM native_generated_event_deliveries
             WHERE parent_run_id=$1 AND generated_index=0",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_generated_event_deliveries
             ENABLE TRIGGER native_generated_event_delivery_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_no_matching_generated_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await
            .is_err()
        );
        transaction.commit().await.unwrap();
        drop(connection);
        let after_conflict: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(after_conflict, generated_count - 1);
    }

    #[tokio::test]
    async fn postgres_generated_delivery_authority_requires_direct_parent_owner() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let mut seal_connection = pool.acquire().await.unwrap();
        let mut seal_transaction = seal_connection.begin().await.unwrap();
        project_no_matching_generated_for_test_in(&mut seal_transaction, &terminal)
            .await
            .unwrap();
        seal_transaction.commit().await.unwrap();
        drop(seal_connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        sqlx::query("ALTER TABLE native_run_owners DISABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("UPDATE native_run_owners SET owner='legacy' WHERE run_id=$1")
            .bind(ulid::Ulid::from_bytes(terminal.payload().source.run_id).to_string())
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE native_run_owners ENABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        assert!(matches!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));

        sqlx::query("ALTER TABLE native_run_owners DISABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_run_owners WHERE run_id=$1")
            .bind(ulid::Ulid::from_bytes(terminal.payload().source.run_id).to_string())
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE native_run_owners ENABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        assert!(matches!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_terminal_rejects_bad_parent_binding_before_event_lock() {
        let (pool, terminal, parent) = fixture().await;
        let metadata: serde_json::Value =
            serde_json::from_str(&terminal.payload().metadata_identifier).unwrap();
        let alternate_metadata = serde_json::to_string_pretty(&metadata).unwrap();
        let binding =
            TerminalBinding::from_data(terminal.payload().source.clone(), alternate_metadata)
                .unwrap();
        let invalid_terminal = TerminalPayload::new(
            &binding,
            TerminalInputV1 {
                status: terminal.payload().status,
                finished_at_ms: terminal.payload().finished_at_ms,
                finished_at: terminal.payload().finished_at.clone(),
                output: terminal.payload().output.clone(),
                error_json: terminal.payload().error_json.clone(),
                pinned_ids: terminal
                    .payload()
                    .generated_events
                    .iter()
                    .map(|event| PinnedEventIdentityV1 {
                        external_id: event.external_id.clone(),
                        internal_id: event.internal_id.clone(),
                    })
                    .collect(),
                attempt: terminal.payload().attempt,
                group_id: terminal.payload().group_id.clone(),
                history_result: terminal.payload().history_result.clone(),
            },
        )
        .unwrap();
        assert_ne!(
            invalid_terminal.payload().metadata_identifier,
            terminal.payload().metadata_identifier
        );

        let event_internal_id = Ulid::from_string(parent.internal_event_id())
            .unwrap()
            .to_bytes();
        let mut lock_connection = pool.acquire().await.unwrap();
        let mut lock_transaction = lock_connection.begin().await.unwrap();
        let _: i64 =
            sqlx::query_scalar("SELECT rust_row_id FROM events WHERE internal_id=$1 FOR UPDATE")
                .bind(event_internal_id.as_slice())
                .fetch_one(&mut *lock_transaction)
                .await
                .unwrap();

        let mut rejected_connection = pool.acquire().await.unwrap();
        let mut rejected_transaction = rejected_connection.begin().await.unwrap();
        let rejected_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *rejected_transaction)
            .await
            .unwrap();
        let mut rejection = Box::pin(super::super::load_parent(
            &mut rejected_transaction,
            &invalid_terminal,
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut rejection => {
                    assert!(matches!(result, Err(PostgresTerminalError::InvalidSource)));
                    break;
                }
                _ = tokio::task::yield_now() => {}
            }
            let waiting: bool = sqlx::query_scalar(
                "SELECT COALESCE(wait_event_type = 'Lock', FALSE)
                 FROM pg_stat_activity WHERE pid=$1",
            )
            .bind(rejected_pid)
            .fetch_one(&mut *lock_transaction)
            .await
            .unwrap();
            assert!(
                !waiting,
                "invalid terminal binding waited on the locked event row"
            );
        }
        drop(rejection);
        rejected_transaction.rollback().await.unwrap();
        lock_transaction.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_delivery_authority_fails_closed_for_rollback_tenant_and_tampering()
    {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let account_id = parent.identity().account_id.clone();
        let workspace_id = parent.identity().env_id.clone();
        let parent_run_id = terminal.payload().source.run_id;

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &account_id,
                &workspace_id,
                parent_run_id,
                0,
            )
            .await
            .is_err()
        );
        project_no_matching_generated_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.rollback().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &account_id,
                &workspace_id,
                parent_run_id,
                0,
            )
            .await
            .is_err()
        );
        transaction.commit().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_no_matching_generated_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);

        for (account, workspace, run_id, index) in [
            ("wrong-account", workspace_id.as_str(), parent_run_id, 0),
            (account_id.as_str(), "wrong-workspace", parent_run_id, 0),
            (
                account_id.as_str(),
                workspace_id.as_str(),
                Ulid::new().to_bytes(),
                0,
            ),
            (
                account_id.as_str(),
                workspace_id.as_str(),
                parent_run_id,
                u16::MAX,
            ),
        ] {
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            assert!(
                generated_event_delivery_receipt_for_test_in(
                    &mut transaction,
                    account,
                    workspace,
                    run_id,
                    index,
                )
                .await
                .is_err()
            );
            transaction.commit().await.unwrap();
        }

        sqlx::query(
            "ALTER TABLE native_terminal_anchors DISABLE TRIGGER native_terminal_anchor_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE native_terminal_anchors SET sealed=FALSE WHERE run_id=$1")
            .bind(parent_run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "ALTER TABLE native_terminal_anchors ENABLE TRIGGER native_terminal_anchor_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &account_id,
                &workspace_id,
                parent_run_id,
                0,
            )
            .await
            .is_err()
        );
        transaction.commit().await.unwrap();
        sqlx::query(
            "ALTER TABLE native_terminal_anchors DISABLE TRIGGER native_terminal_anchor_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE native_terminal_anchors SET sealed=TRUE WHERE run_id=$1")
            .bind(parent_run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "ALTER TABLE native_terminal_anchors ENABLE TRIGGER native_terminal_anchor_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();

        let malformed_payload = b"{".to_vec();
        let malformed_digest = digest(&malformed_payload);
        sqlx::query(
            "ALTER TABLE native_finalizations DISABLE TRIGGER native_terminal_receipt_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE native_finalizations SET payload=$1,payload_sha256=$2 WHERE run_id=$3")
            .bind(&malformed_payload)
            .bind(malformed_digest)
            .bind(parent_run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "ALTER TABLE native_finalizations ENABLE TRIGGER native_terminal_receipt_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &account_id,
                &workspace_id,
                parent_run_id,
                0,
            )
            .await
            .is_err()
        );
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_delivery_authority_serializes_with_seal_and_replay() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let account_id = parent.identity().account_id.clone();
        let workspace_id = parent.identity().env_id.clone();
        let parent_run_id = terminal.payload().source.run_id;

        let mut seal_connection = pool.acquire().await.unwrap();
        let mut seal_transaction = seal_connection.begin().await.unwrap();
        let first = project_no_matching_generated_for_test_in(&mut seal_transaction, &terminal)
            .await
            .unwrap();
        assert!(!first.replayed);

        let mut reader_connection = pool.acquire().await.unwrap();
        let mut reader_transaction = reader_connection.begin().await.unwrap();
        let reader_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *reader_transaction)
            .await
            .unwrap();
        let mut authority = Box::pin(generated_event_delivery_receipt_for_test_in(
            &mut reader_transaction,
            &account_id,
            &workspace_id,
            parent_run_id,
            0,
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut authority => {
                    panic!("delivery authority returned before the seal transaction committed (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_any_lock(&mut seal_transaction, reader_pid).await {
                break;
            }
        }
        seal_transaction.commit().await.unwrap();
        let sealed_receipt = authority.await.unwrap();
        reader_transaction.commit().await.unwrap();
        assert_eq!(sealed_receipt.generated_index, 0);

        let mut replay_transaction = seal_connection.begin().await.unwrap();
        assert!(
            project_no_matching_generated_for_test_in(&mut replay_transaction, &terminal)
                .await
                .unwrap()
                .replayed
        );
        let mut reader_transaction = reader_connection.begin().await.unwrap();
        let reader_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *reader_transaction)
            .await
            .unwrap();
        let mut authority = Box::pin(generated_event_delivery_receipt_for_test_in(
            &mut reader_transaction,
            &account_id,
            &workspace_id,
            parent_run_id,
            0,
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut authority => {
                    panic!("delivery authority returned before the replay transaction committed (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_any_lock(&mut replay_transaction, reader_pid).await {
                break;
            }
        }
        replay_transaction.commit().await.unwrap();
        let replayed_receipt = authority.await.unwrap();
        reader_transaction.commit().await.unwrap();
        assert_eq!(replayed_receipt, sealed_receipt);
    }

    #[tokio::test]
    async fn postgres_generated_no_match_replay_rejects_partial_links_without_repair() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_no_matching_generated_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);

        sqlx::query(
            "ALTER TABLE native_terminal_links DISABLE TRIGGER native_terminal_link_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "DELETE FROM native_terminal_links
             WHERE receipt_run_id=$1 AND kind='event' AND role='generated:0'",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_terminal_links ENABLE TRIGGER native_terminal_link_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_no_matching_generated_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await
            .is_err()
        );
        transaction.commit().await.unwrap();
        drop(connection);
        let generated_count = terminal.payload().all_generated_events().count() as i64;
        let linked_count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_terminal_links
             WHERE receipt_run_id=$1 AND kind='event' AND role LIKE 'generated:%'",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(linked_count, generated_count - 1);
    }

    #[tokio::test]
    async fn postgres_generated_no_match_terminal_rolls_back_late_seal_failure() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        sqlx::raw_sql(
            "CREATE FUNCTION reject_generated_terminal_seal_test() RETURNS trigger
             LANGUAGE plpgsql AS $$ BEGIN
                 IF NEW.sealed THEN RAISE EXCEPTION 'injected terminal seal failure'; END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER reject_generated_terminal_seal_test
             BEFORE UPDATE ON native_terminal_anchors
             FOR EACH ROW EXECUTE FUNCTION reject_generated_terminal_seal_test();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_no_matching_generated_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Sql(_))
        ));
        transaction.commit().await.unwrap();
        drop(connection);
        sqlx::raw_sql(
            "DROP TRIGGER reject_generated_terminal_seal_test ON native_terminal_anchors;
             DROP FUNCTION reject_generated_terminal_seal_test();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let run_id = terminal.payload().source.run_id;
        let (events, deliveries, finalizations, anchors, links, status): (i64, i64, i64, i64, i64, String) =
            sqlx::query_as(
                "SELECT
                    (SELECT count(*)::bigint FROM events e JOIN native_generated_event_deliveries d
                     ON d.event_row_id=e.rust_row_id WHERE d.parent_run_id=$1),
                    (SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1),
                    (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=$1),
                    (SELECT count(*)::bigint FROM native_terminal_anchors WHERE run_id=$1),
                    (SELECT count(*)::bigint FROM native_terminal_links WHERE receipt_run_id=$1),
                    (SELECT status FROM native_run_status WHERE run_id=$1)",
            )
            .bind(run_id.as_slice())
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            (events, deliveries, finalizations, anchors, links),
            (0, 0, 0, 0, 0)
        );
        assert_eq!(status, "running");
    }

    #[tokio::test]
    async fn postgres_generated_no_match_terminal_rejects_selected_and_unsupported_registrations() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated_name = ProjectionEventV1::from_json(
            &terminal
                .payload()
                .all_generated_events()
                .next()
                .unwrap()
                .delivery_event_json,
        )
        .unwrap()
        .name;
        let matching_id = Uuid::new_v4().to_string();
        let matching_config = serde_json::json!({
            "fv":1,"name":"selected","slug":"selected",
            "triggers":[{"event":generated_name}],
            "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
        });
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES($1,$2,'selected','selected',$3)",
        )
        .bind(&matching_id)
        .bind(&parent.identity().app_id)
        .bind(matching_config.to_string())
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_no_matching_generated_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::UnsupportedTerminal)
        ));
        transaction.commit().await.unwrap();
        drop(connection);
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 0);

        sqlx::query("DELETE FROM functions WHERE id=$1")
            .bind(matching_id)
            .execute(&pool)
            .await
            .unwrap();
        let invalid_id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES($1,$2,'unsupported','unsupported',$3)",
        )
        .bind(&invalid_id)
        .bind(&parent.identity().app_id)
        .bind(r#"{"fv":1,"triggers":[{"unknown":"shape"}]}"#)
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_no_matching_generated_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::UnsupportedTerminal)
        ));
        transaction.commit().await.unwrap();
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn postgres_generated_no_match_waits_for_prior_registry_update() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated_name = ProjectionEventV1::from_json(
            &terminal
                .payload()
                .all_generated_events()
                .next()
                .unwrap()
                .delivery_event_json,
        )
        .unwrap()
        .name;
        let parent_function_id = parent.identity().function_id.clone();
        let matching_config = serde_json::json!({
            "fv":1,"name":"concurrent match","slug":"concurrent-match",
            "triggers":[{"event":generated_name}],
            "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
        })
        .to_string();

        let mut writer_connection = pool.acquire().await.unwrap();
        let mut writer_transaction = writer_connection.begin().await.unwrap();
        sqlx::query("UPDATE functions SET config=$1 WHERE id=$2")
            .bind(matching_config)
            .bind(&parent_function_id)
            .execute(&mut *writer_transaction)
            .await
            .unwrap();

        let mut seal_connection = pool.acquire().await.unwrap();
        let mut seal_transaction = seal_connection.begin().await.unwrap();
        let seal_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *seal_transaction)
            .await
            .unwrap();
        let mut projection = Box::pin(project_no_matching_generated_for_test_in(
            &mut seal_transaction,
            &terminal,
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut projection => {
                    panic!("projection returned before the registry writer committed (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_registry_lock(&mut writer_transaction, seal_pid).await {
                break;
            }
        }

        writer_transaction.commit().await.unwrap();
        assert!(matches!(
            projection.await,
            Err(PostgresTerminalError::UnsupportedTerminal)
        ));

        // The projector rolled back to its savepoint after reading the newly
        // committed matching registration. Locks acquired after that savepoint
        // must be gone even while the outer transaction remains open.
        let mut probe_transaction = writer_connection.begin().await.unwrap();
        sqlx::query("LOCK TABLE apps IN ROW EXCLUSIVE MODE NOWAIT")
            .execute(&mut *probe_transaction)
            .await
            .unwrap();
        sqlx::query("LOCK TABLE functions IN ROW EXCLUSIVE MODE NOWAIT")
            .execute(&mut *probe_transaction)
            .await
            .unwrap();
        probe_transaction.commit().await.unwrap();
        seal_transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_no_match_serializes_registry_writes_and_replay() {
        for update_existing in [false, true] {
            let (pool, terminal, parent) = fixture().await;
            add_valid_unrelated_registrations(&pool, &parent).await;
            let generated_name = ProjectionEventV1::from_json(
                &terminal
                    .payload()
                    .all_generated_events()
                    .next()
                    .unwrap()
                    .delivery_event_json,
            )
            .unwrap()
            .name;
            let parent_function_id = parent.identity().function_id.clone();
            let matching_config = serde_json::json!({
                "fv":1,"name":"concurrent match","slug":"concurrent-match",
                "triggers":[{"event":generated_name}],
                "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
            })
            .to_string();

            let mut seal_connection = pool.acquire().await.unwrap();
            let mut seal_transaction = seal_connection.begin().await.unwrap();
            let first = project_no_matching_generated_for_test_in(&mut seal_transaction, &terminal)
                .await
                .unwrap();
            assert!(!first.replayed);

            let function_id = Uuid::new_v4().to_string();
            let app_id = parent.identity().app_id.clone();
            let function_name = format!("concurrent-{function_id}");
            let mut writer_connection = pool.acquire().await.unwrap();
            let mut writer_transaction = writer_connection.begin().await.unwrap();
            let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *writer_transaction)
                .await
                .unwrap();
            let write = async {
                if update_existing {
                    sqlx::query("UPDATE functions SET config=$1 WHERE id=$2")
                        .bind(&matching_config)
                        .bind(&parent_function_id)
                        .execute(&mut *writer_transaction)
                        .await?;
                } else {
                    sqlx::query(
                        "INSERT INTO functions(id,app_id,name,slug,config)
                         VALUES($1,$2,$3,$3,$4)",
                    )
                    .bind(&function_id)
                    .bind(&app_id)
                    .bind(&function_name)
                    .bind(&matching_config)
                    .execute(&mut *writer_transaction)
                    .await?;
                }
                Ok::<(), sqlx::Error>(())
            };
            let mut write = Box::pin(write);
            loop {
                tokio::select! {
                    biased;
                    result = &mut write => {
                        panic!("registry mutation passed the uncommitted seal (ok={})", result.is_ok());
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if backend_waits_on_registry_lock(&mut seal_transaction, writer_pid).await {
                    break;
                }
            }

            seal_transaction.commit().await.unwrap();
            write.await.unwrap();

            // The writer now holds its RowExclusive table lock in an open
            // transaction. A replay must use the sealed evidence directly and
            // finish without waiting for or rematching the registry.
            let mut replay_transaction = seal_connection.begin().await.unwrap();
            let replay_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *replay_transaction)
                .await
                .unwrap();
            let mut replay = Box::pin(project_no_matching_generated_for_test_in(
                &mut replay_transaction,
                &terminal,
            ));
            let replay_result = loop {
                tokio::select! {
                    biased;
                    result = &mut replay => break result,
                    _ = tokio::task::yield_now() => {}
                }
                assert!(
                    !backend_waits_on_any_lock(&mut writer_transaction, replay_pid).await,
                    "sealed replay waited for a registry lock"
                );
            };
            drop(replay);
            assert!(replay_result.unwrap().replayed);
            replay_transaction.commit().await.unwrap();
            writer_transaction.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn postgres_generated_single_child_seals_and_replays_after_registry_and_dedupe_changes() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        let function_id =
            add_matching_registration(&pool, &parent, &event_name, "single-child").await;
        let now = terminal.payload().finished_at_ms;
        let stale_run_id = Ulid::new().to_bytes();
        sqlx::query(
            "INSERT INTO native_function_event_dedupe
             (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
             VALUES($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&function_id)
        .bind(&generated.external_id)
        .bind(stale_run_id.as_slice())
        .bind(now - 60_000)
        .bind(now - 1)
        .execute(&pool)
        .await
        .unwrap();
        let unrelated_expired_event = Ulid::new().to_string();
        sqlx::query(
            "INSERT INTO native_function_event_dedupe
             (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
             VALUES($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&function_id)
        .bind(&unrelated_expired_event)
        .bind(Ulid::new().to_bytes().as_slice())
        .bind(now - 60_000)
        .bind(now - 1)
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let first = project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(!first.replayed);
        let sealed_delivery = generated_single_child_delivery_receipt_for_test_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            u16::from(generated.generated_index),
        )
        .await
        .unwrap();
        assert_eq!(
            sealed_delivery.generated_index,
            i32::from(generated.generated_index)
        );
        assert!(matches!(
            generated_multiple_children_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::from(generated.generated_index),
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            project_no_matching_generated_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::from(generated.generated_index),
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        drop(connection);

        let evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence: GeneratedSingleChildEvidenceV1 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        assert_eq!(
            evidence.child.generated_index,
            u16::from(generated.generated_index)
        );
        assert_eq!(evidence.child.function_id, function_id);
        assert_eq!(evidence.child.reservation_created_at_ms, now);
        assert_eq!(evidence.child.reservation_expires_at_ms, now + 86_400_000);
        assert_eq!(evidence.child.available_at_ms, now);
        assert!(evidence.decisions.iter().any(|decision| {
            decision.disposition == "scheduled_child"
                && decision.generated_index == u16::from(generated.generated_index)
                && decision.function_id == evidence.child.function_id
        }));
        let reservation = read_function_event_reservation(
            &mut pool.acquire().await.unwrap(),
            (
                &parent.identity().account_id,
                &parent.identity().env_id,
                &function_id,
                &generated.external_id,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            reservation.run_id,
            Ulid::from_string(&evidence.child.run_id)
                .unwrap()
                .to_bytes()
        );
        assert_eq!(reservation.created_at_ms, now);
        assert_eq!(reservation.expires_at_ms, now + 86_400_000);
        let unrelated_expired_count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_function_event_dedupe
             WHERE account_id=$1 AND workspace_id=$2 AND function_id=$3 AND event_id=$4",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&function_id)
        .bind(&unrelated_expired_event)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(unrelated_expired_count, 0);

        let updated_config = serde_json::json!({
            "fv":1,"name":"registry changed","slug":"registry-changed",
            "triggers":[{"event":"unrelated/after-seal"}],
            "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
        });
        sqlx::query("UPDATE functions SET config=$1 WHERE id=$2")
            .bind(updated_config.to_string())
            .bind(&function_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "DELETE FROM native_function_event_dedupe
             WHERE account_id=$1 AND workspace_id=$2 AND function_id=$3 AND event_id=$4",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&function_id)
        .bind(&generated.external_id)
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let replay = project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt_id, first.receipt_id);
        let replayed_delivery = generated_single_child_delivery_receipt_for_test_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            u16::from(generated.generated_index),
        )
        .await
        .unwrap();
        assert_eq!(replayed_delivery, sealed_delivery);
        transaction.commit().await.unwrap();

        let (source_links, run_links, status_links): (i64, i64, i64) = sqlx::query_as(
            "SELECT
                count(*) FILTER(WHERE kind='source' AND role=$2),
                count(*) FILTER(WHERE kind='run' AND role=$2),
                count(*) FILTER(WHERE kind='status' AND role=$2)
             FROM native_terminal_links WHERE receipt_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(format!(
            "child:{}:{}",
            generated.generated_index, function_id
        ))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((source_links, run_links, status_links), (1, 1, 1));
    }

    #[tokio::test]
    async fn postgres_generated_single_child_rejects_live_dedup_without_writes() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        let function_id =
            add_matching_registration(&pool, &parent, &event_name, "live-dedup").await;
        let now = terminal.payload().finished_at_ms;
        let existing_run_id = Ulid::new().to_bytes();
        sqlx::query(
            "INSERT INTO native_function_event_dedupe
             (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
             VALUES($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&function_id)
        .bind(&generated.external_id)
        .bind(existing_run_id.as_slice())
        .bind(now)
        .bind(now + 60_000)
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_single_generated_child_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        drop(connection);
        let deliveries: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        let finalizations: i64 =
            sqlx::query_scalar("SELECT count(*)::bigint FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let child_statuses: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_run_status
             WHERE function_id=$1 AND event_internal_id=$2",
        )
        .bind(&function_id)
        .bind(
            Ulid::from_string(&generated.internal_id)
                .unwrap()
                .to_bytes()
                .as_slice(),
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let reservation = read_function_event_reservation(
            &mut pool.acquire().await.unwrap(),
            (
                &parent.identity().account_id,
                &parent.identity().env_id,
                &function_id,
                &generated.external_id,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(deliveries, 0);
        assert_eq!(finalizations, 0);
        assert_eq!(child_statuses, 0);
        assert_eq!(reservation.run_id, existing_run_id);
    }

    #[tokio::test]
    async fn postgres_generated_single_child_rejects_ambiguous_and_unsupported_before_delivery() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        let invalid_id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES($1,$2,'unsupported','unsupported',$3)",
        )
        .bind(&invalid_id)
        .bind(&parent.identity().app_id)
        .bind(r#"{"fv":1,"triggers":[{"unknown":"shape"}]}"#)
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_single_generated_child_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::UnsupportedTerminal)
        ));
        transaction.commit().await.unwrap();
        drop(connection);
        let deliveries: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(deliveries, 0);

        sqlx::query("DELETE FROM functions WHERE id=$1")
            .bind(invalid_id)
            .execute(&pool)
            .await
            .unwrap();
        let first = add_matching_registration(&pool, &parent, &event_name, "ambiguous-a").await;
        let second = add_matching_registration(&pool, &parent, &event_name, "ambiguous-b").await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_single_generated_child_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::UnsupportedTerminal)
        ));
        transaction.commit().await.unwrap();
        let deliveries: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        let child_runs: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM function_runs WHERE function_id IN ($1,$2)",
        )
        .bind(first)
        .bind(second)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(deliveries, 0);
        assert_eq!(child_runs, 0);
    }

    #[tokio::test]
    async fn postgres_generated_single_child_rolls_back_late_failure_including_pruning() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        let function_id =
            add_matching_registration(&pool, &parent, &event_name, "late-rollback").await;
        let now = terminal.payload().finished_at_ms;
        let stale_run_id = Ulid::new().to_bytes();
        sqlx::query(
            "INSERT INTO native_function_event_dedupe
             (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
             VALUES($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&function_id)
        .bind(&generated.external_id)
        .bind(stale_run_id.as_slice())
        .bind(now - 60_000)
        .bind(now - 1)
        .execute(&pool)
        .await
        .unwrap();
        let outboxes_before: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_outbox WHERE account_id=$1 AND workspace_id=$2",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::raw_sql(
            "CREATE FUNCTION reject_generated_child_terminal_seal_test() RETURNS trigger
             LANGUAGE plpgsql AS $$ BEGIN
                 IF NEW.sealed THEN RAISE EXCEPTION 'injected child terminal seal failure'; END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER reject_generated_child_terminal_seal_test
             BEFORE UPDATE ON native_terminal_anchors
             FOR EACH ROW EXECUTE FUNCTION reject_generated_child_terminal_seal_test();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_single_generated_child_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Sql(_))
        ));
        transaction.commit().await.unwrap();
        drop(connection);
        sqlx::raw_sql(
            "DROP TRIGGER reject_generated_child_terminal_seal_test ON native_terminal_anchors;
             DROP FUNCTION reject_generated_child_terminal_seal_test();",
        )
        .execute(&pool)
        .await
        .unwrap();

        let (deliveries, generated_events, finalizations, anchors, links, child_runs, child_statuses): (i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT
                (SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1),
                (SELECT count(*)::bigint FROM events WHERE event_id=$2),
                (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=$1),
                (SELECT count(*)::bigint FROM native_terminal_anchors WHERE run_id=$1),
                (SELECT count(*)::bigint FROM native_terminal_links WHERE receipt_run_id=$1),
                (SELECT count(*)::bigint FROM function_runs WHERE function_id=$3 AND event_id=$4),
                (SELECT count(*)::bigint FROM native_run_status WHERE function_id=$3 AND event_internal_id=$4)",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(&generated.external_id)
        .bind(&function_id)
        .bind(Ulid::from_string(&generated.internal_id).unwrap().to_bytes().as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        let stale = read_function_event_reservation(
            &mut pool.acquire().await.unwrap(),
            (
                &parent.identity().account_id,
                &parent.identity().env_id,
                &function_id,
                &generated.external_id,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            (
                deliveries,
                generated_events,
                finalizations,
                anchors,
                links,
                child_runs,
                child_statuses
            ),
            (0, 0, 0, 0, 0, 0, 0)
        );
        let outboxes_after: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_outbox WHERE account_id=$1 AND workspace_id=$2",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(outboxes_after, outboxes_before);
        assert_eq!(stale.run_id, stale_run_id);
        assert_eq!(stale.expires_at_ms, now - 1);
    }

    #[tokio::test]
    async fn postgres_generated_single_child_waits_for_registry_update_before_deciding() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        add_matching_registration(&pool, &parent, &event_name, "registry-first").await;
        let matching_config = serde_json::json!({
            "fv":1,"name":"concurrent match","slug":"concurrent-match",
            "triggers":[{"event":event_name}],
            "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/step","retries":0}]
        })
        .to_string();

        let mut writer_connection = pool.acquire().await.unwrap();
        let mut writer_transaction = writer_connection.begin().await.unwrap();
        sqlx::query("UPDATE functions SET config=$1 WHERE id=$2")
            .bind(matching_config)
            .bind(&parent.identity().function_id)
            .execute(&mut *writer_transaction)
            .await
            .unwrap();

        let mut seal_connection = pool.acquire().await.unwrap();
        let mut seal_transaction = seal_connection.begin().await.unwrap();
        let seal_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *seal_transaction)
            .await
            .unwrap();
        let mut projection = Box::pin(project_single_generated_child_for_test_in(
            &mut seal_transaction,
            &terminal,
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut projection => {
                    panic!("projection returned before registry commit (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_registry_lock(&mut writer_transaction, seal_pid).await {
                break;
            }
        }
        writer_transaction.commit().await.unwrap();
        assert!(matches!(
            projection.await,
            Err(PostgresTerminalError::UnsupportedTerminal)
        ));
        let deliveries: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&mut *seal_transaction)
        .await
        .unwrap();
        assert_eq!(deliveries, 0);
        seal_transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_single_child_replay_rejects_tampered_witness() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        add_matching_registration(&pool, &parent, &event_name, "tampered-witness").await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);
        let evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence: GeneratedSingleChildEvidenceV1 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        sqlx::query("ALTER TABLE native_outbox DISABLE TRIGGER native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET prepared_sha256=$1 WHERE id=$2")
            .bind("0".repeat(64))
            .bind(evidence.child.source_outbox_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE native_outbox ENABLE TRIGGER native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_single_generated_child_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        let stored_digest: String =
            sqlx::query_scalar("SELECT prepared_sha256 FROM native_outbox WHERE id=$1")
                .bind(evidence.child.source_outbox_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored_digest, "0".repeat(64));
    }

    #[tokio::test]
    async fn postgres_generated_single_child_replay_rejects_missing_links_without_repair() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        let function_id =
            add_matching_registration(&pool, &parent, &event_name, "missing-link").await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);
        let role = format!("child:{}:{function_id}", generated.generated_index);
        sqlx::query(
            "ALTER TABLE native_terminal_links DISABLE TRIGGER native_terminal_link_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "DELETE FROM native_terminal_links
             WHERE receipt_run_id=$1 AND kind='source' AND role=$2",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(&role)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_terminal_links ENABLE TRIGGER native_terminal_link_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_single_generated_child_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            generated_single_child_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::from(generated.generated_index),
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        let missing: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_terminal_links
             WHERE receipt_run_id=$1 AND kind='source' AND role=$2",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(&role)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(missing, 0);
    }

    #[tokio::test]
    async fn postgres_generated_no_match_new_seal_fails_closed_outside_read_committed() {
        let (pool, terminal, _) = fixture().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *transaction)
            .await
            .unwrap();
        assert!(matches!(
            project_no_matching_generated_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();

        let finalizations: i64 =
            sqlx::query_scalar("SELECT count(*)::bigint FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(finalizations, 0);
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_seals_matrix_and_replays_after_registry_and_dedupe_changes()
     {
        let (pool, terminal, parent) = fixture().await;
        let generated = terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(generated.len(), 2);
        add_valid_unrelated_registrations(&pool, &parent).await;
        let names = generated_event_names(&terminal);
        let matching_both =
            add_matching_registration_for_events(&pool, &parent, &names, "multi-both").await;
        let matching_first =
            add_matching_registration_for_events(&pool, &parent, &names[..1], "multi-first").await;
        let matching_second =
            add_matching_registration_for_events(&pool, &parent, &names[1..], "multi-second").await;
        let now = terminal.payload().finished_at_ms;
        let live_winner = insert_live_reservation(
            &pool,
            &parent,
            &matching_first,
            &generated[0].external_id,
            now,
        )
        .await;

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let first = project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(!first.replayed);
        let mut sealed_deliveries = Vec::with_capacity(generated.len());
        for index in 0..generated.len() {
            sealed_deliveries.push(
                generated_multiple_children_delivery_receipt_for_test_in(
                    &mut transaction,
                    &parent.identity().account_id,
                    &parent.identity().env_id,
                    terminal.payload().source.run_id,
                    u16::try_from(index).unwrap(),
                )
                .await
                .unwrap(),
            );
        }
        transaction.commit().await.unwrap();
        drop(connection);

        let mut authority_connection = pool.acquire().await.unwrap();
        let mut authority_transaction = authority_connection.begin().await.unwrap();
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut authority_transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await
            .is_err()
        );
        assert!(
            generated_single_child_delivery_receipt_for_test_in(
                &mut authority_transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await
            .is_err()
        );
        authority_transaction.commit().await.unwrap();
        drop(authority_connection);

        let evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence: GeneratedMultipleChildrenEvidenceV2 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        assert_eq!(evidence.v, 2);
        assert_eq!(evidence.generated_events.len(), 2);
        assert_eq!(
            evidence.decisions.len(),
            evidence.registration_count * evidence.generated_events.len()
        );
        assert_eq!(
            evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "scheduled_child")
                .count(),
            3
        );
        assert_eq!(
            evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "deduplicated")
                .count(),
            1
        );
        assert_eq!(
            evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "skipped")
                .count(),
            evidence.decisions.len() - 4
        );
        assert_eq!(evidence.children.len(), 3);
        assert!(evidence.decisions.iter().any(|decision| {
            decision.generated_index == 0
                && decision.function_id == matching_both
                && decision.disposition == "scheduled_child"
                && decision.matching_trigger_indices == [0]
        }));
        assert!(evidence.decisions.iter().any(|decision| {
            decision.generated_index == 1
                && decision.function_id == matching_both
                && decision.disposition == "scheduled_child"
                && decision.matching_trigger_indices == [1]
        }));
        let deduplicated = evidence
            .decisions
            .iter()
            .find(|decision| {
                decision.generated_index == 0 && decision.function_id == matching_first
            })
            .unwrap();
        assert_eq!(deduplicated.disposition, "deduplicated");
        assert_eq!(
            deduplicated.dedupe_winner.as_ref().unwrap().run_id,
            Ulid::from_bytes(live_winner).to_string()
        );
        assert_eq!(
            deduplicated.dedupe_winner.as_ref().unwrap().created_at_ms,
            now - 60_000
        );
        assert_eq!(
            deduplicated.dedupe_winner.as_ref().unwrap().expires_at_ms,
            now + 60_000
        );
        assert!(evidence.decisions.iter().any(|decision| {
            decision.generated_index == 1
                && decision.function_id == matching_first
                && decision.disposition == "skipped"
                && decision.matching_trigger_indices.is_empty()
        }));
        assert!(evidence.children.windows(2).all(|pair| {
            (pair[0].generated_index, pair[0].function_id.as_bytes())
                < (pair[1].generated_index, pair[1].function_id.as_bytes())
        }));
        validate_multiple_children_evidence_shape(
            &evidence,
            generated.len(),
            terminal.payload().finished_at_ms,
        )
        .unwrap();

        let (source_links, run_links, status_links): (i64, i64, i64) = sqlx::query_as(
            "SELECT
                count(*) FILTER(WHERE kind='source' AND role LIKE 'child:%'),
                count(*) FILTER(WHERE kind='run' AND role LIKE 'child:%'),
                count(*) FILTER(WHERE kind='status' AND role LIKE 'child:%')
             FROM native_terminal_links WHERE receipt_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((source_links, run_links, status_links), (3, 3, 3));

        for function_id in [&matching_both, &matching_first, &matching_second] {
            sqlx::query("UPDATE functions SET archived_at=CURRENT_TIMESTAMP WHERE id=$1")
                .bind(function_id)
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id=$1")
                .bind(function_id)
                .execute(&pool)
                .await
                .unwrap();
        }
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let replay = project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt_id, first.receipt_id);
        for (index, expected) in sealed_deliveries.iter().enumerate() {
            let receipt = generated_multiple_children_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::try_from(index).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(&receipt, expected);
        }
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_single_child_delivery_lookup_covers_skipped_indexes_after_pruning()
    {
        let (pool, terminal, parent) = fixture().await;
        let generated = terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(generated.len(), 2);
        add_valid_unrelated_registrations(&pool, &parent).await;
        let first_event_name = ProjectionEventV1::from_json(&generated[0].delivery_event_json)
            .unwrap()
            .name;
        let function_id =
            add_matching_registration(&pool, &parent, &first_event_name, "single-skipped-index")
                .await;

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let first = project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(!first.replayed);
        let stored_deliveries = PostgresGeneratedEventDeliveryRepository::verify_terminal_in(
            &mut transaction,
            &terminal,
        )
        .await
        .unwrap();
        assert_eq!(stored_deliveries.len(), generated.len());
        for (index, expected) in stored_deliveries.iter().enumerate() {
            let receipt = generated_single_child_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::try_from(index).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(&receipt, expected);
        }
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                1,
            )
            .await
            .is_err()
        );
        transaction.commit().await.unwrap();
        drop(connection);

        sqlx::query("UPDATE functions SET archived_at=CURRENT_TIMESTAMP WHERE id=$1")
            .bind(&function_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id=$1")
            .bind(&function_id)
            .execute(&pool)
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let replay = project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt_id, first.receipt_id);
        for (index, expected) in stored_deliveries.iter().enumerate() {
            let receipt = generated_single_child_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::try_from(index).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(&receipt, expected);
        }
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_all_deduplicated_seals_without_child_rows() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let names = generated_event_names(&terminal);
        let function_id =
            add_matching_registration_for_events(&pool, &parent, &names, "multi-all-dedup").await;
        for generated in terminal.payload().all_generated_events() {
            insert_live_reservation(
                &pool,
                &parent,
                &function_id,
                &generated.external_id,
                terminal.payload().finished_at_ms,
            )
            .await;
        }

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let first = project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(!first.replayed);
        let stored_deliveries = PostgresGeneratedEventDeliveryRepository::verify_terminal_in(
            &mut transaction,
            &terminal,
        )
        .await
        .unwrap();
        assert_eq!(
            stored_deliveries.len(),
            terminal.payload().all_generated_events().count()
        );
        for (index, expected) in stored_deliveries.iter().enumerate() {
            let receipt = generated_multiple_children_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::try_from(index).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(&receipt, expected);
        }
        transaction.commit().await.unwrap();
        drop(connection);

        let mut authority_connection = pool.acquire().await.unwrap();
        let mut authority_transaction = authority_connection.begin().await.unwrap();
        assert!(
            generated_event_delivery_receipt_for_test_in(
                &mut authority_transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await
            .is_err()
        );
        authority_transaction.commit().await.unwrap();
        drop(authority_connection);

        let evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence: GeneratedMultipleChildrenEvidenceV2 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        assert!(evidence.children.is_empty());
        assert_eq!(
            evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "deduplicated")
                .count(),
            2
        );
        assert_eq!(
            evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "scheduled_child")
                .count(),
            0
        );
        let child_links: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_terminal_links
             WHERE receipt_run_id=$1 AND role LIKE 'child:%'",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_links, 0);

        sqlx::query("UPDATE functions SET archived_at=CURRENT_TIMESTAMP WHERE id=$1")
            .bind(&function_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id=$1")
            .bind(&function_id)
            .execute(&pool)
            .await
            .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let replay = project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt_id, first.receipt_id);
        for (index, expected) in stored_deliveries.iter().enumerate() {
            let receipt = generated_multiple_children_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::try_from(index).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(&receipt, expected);
        }
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_replace_expired_keys_and_replay_after_pruning() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(generated.len(), 2);
        let names = generated_event_names(&terminal);
        let function_id =
            add_matching_registration_for_events(&pool, &parent, &names, "expired-replace").await;
        let now = terminal.payload().finished_at_ms;
        let stale_runs = [
            insert_expired_reservation(
                &pool,
                &parent,
                &function_id,
                &generated[0].external_id,
                now,
            )
            .await,
            insert_expired_reservation(
                &pool,
                &parent,
                &function_id,
                &generated[1].external_id,
                now,
            )
            .await,
        ];
        let unrelated_expired_event = Ulid::new().to_string();
        insert_expired_reservation(&pool, &parent, &function_id, &unrelated_expired_event, now)
            .await;

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let first = project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(!first.replayed);
        transaction.commit().await.unwrap();
        drop(connection);

        let evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence: GeneratedMultipleChildrenEvidenceV2 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        assert_eq!(evidence.children.len(), 2);
        assert!(evidence.children.windows(2).all(|pair| {
            (pair[0].generated_index, pair[0].function_id.as_bytes())
                < (pair[1].generated_index, pair[1].function_id.as_bytes())
        }));
        for (index, child) in evidence.children.iter().enumerate() {
            assert_eq!(usize::from(child.generated_index), index);
            assert_eq!(child.function_id, function_id);
            assert_eq!(child.reservation_created_at_ms, now);
            assert_eq!(child.reservation_expires_at_ms, now + 86_400_000);
            let reservation = read_function_event_reservation(
                &mut pool.acquire().await.unwrap(),
                (
                    &parent.identity().account_id,
                    &parent.identity().env_id,
                    &function_id,
                    &generated[index].external_id,
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_ne!(reservation.run_id, stale_runs[index]);
            assert_eq!(
                reservation.run_id,
                Ulid::from_string(&child.run_id).unwrap().to_bytes()
            );
            assert_eq!(reservation.created_at_ms, now);
            assert_eq!(reservation.expires_at_ms, now + 86_400_000);
        }
        let expired_count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_function_event_dedupe
             WHERE account_id=$1 AND workspace_id=$2 AND function_id=$3
               AND expires_at_ms<$4",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&function_id)
        .bind(now)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(expired_count, 0);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        PostgresEventRunRepository
            .prune_expired_function_events(&mut transaction, now + 86_400_001)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);
        let remaining_reservations: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_function_event_dedupe
             WHERE account_id=$1 AND workspace_id=$2 AND function_id=$3
               AND event_id IN ($4,$5)",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&function_id)
        .bind(&generated[0].external_id)
        .bind(&generated[1].external_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(remaining_reservations, 0);
        sqlx::query("UPDATE functions SET archived_at=CURRENT_TIMESTAMP WHERE id=$1")
            .bind(&function_id)
            .execute(&pool)
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let replay = project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt_id, first.receipt_id);
        for (index, child) in evidence.children.iter().enumerate() {
            assert_eq!(usize::from(child.generated_index), index);
            let receipt = generated_multiple_children_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                child.generated_index,
            )
            .await
            .unwrap();
            assert_eq!(receipt.generated_index, i32::try_from(index).unwrap());
            assert_eq!(receipt.event_external_id, generated[index].external_id);
        }
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_rejects_repeated_reservation_keys_before_writes()
    {
        let (pool, terminal, parent) = fixture().await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let now = terminal.payload().finished_at_ms;
        let reservation = FunctionEventReservation {
            account_id: parent.identity().account_id.clone(),
            workspace_id: parent.identity().env_id.clone(),
            function_id: parent.identity().function_id.clone(),
            event_id: generated.external_id.clone(),
            run_id: Ulid::new().to_bytes(),
            created_at_ms: now,
            expires_at_ms: now + 60_000,
        };
        let mut duplicate = reservation.clone();
        duplicate.run_id = Ulid::new().to_bytes();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            reserve_generated_children_sorted(
                &mut transaction,
                &[reservation.clone(), duplicate],
                now,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        drop(connection);
        let reservation_count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_function_event_dedupe
             WHERE account_id=$1 AND workspace_id=$2 AND function_id=$3 AND event_id=$4",
        )
        .bind(&reservation.account_id)
        .bind(&reservation.workspace_id)
        .bind(&reservation.function_id)
        .bind(&reservation.event_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(reservation_count, 0);
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_rejects_duplicate_terminal_ids_before_writes() {
        let (pool, terminal, parent) = fixture().await;
        let generated = terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(generated.len(), 2);
        assert_ne!(generated[0].external_id, generated[1].external_id);
        let mut encoded: serde_json::Value = serde_json::from_slice(terminal.as_bytes()).unwrap();
        let mut repeated = encoded["generated_events"][0].clone();
        repeated["generated_index"] = serde_json::json!(generated.len());
        repeated["internal_id"] = serde_json::json!(Ulid::new().to_string());
        encoded["deferred_events"] = serde_json::json!([repeated]);
        let bytes = serde_json::to_vec(&encoded).unwrap();
        let bytes_digest = format!("{:x}", Sha256::digest(&bytes));

        let mut connection = pool.acquire().await.unwrap();
        let retained = load_parent(&mut connection, &terminal).await.unwrap();
        let binding = retained_parent_terminal_binding(&retained).unwrap();
        assert!(TerminalPayload::from_bytes(&bytes, &bytes_digest, &binding).is_err());
        drop(connection);

        let (deliveries, finalizations, reservations): (i64, i64, i64) = sqlx::query_as(
            "SELECT
                (SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1),
                (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=$1),
                (SELECT count(*)::bigint FROM native_function_event_dedupe
                 WHERE account_id=$2 AND workspace_id=$3 AND event_id IN ($4,$5))",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(&generated[0].external_id)
        .bind(&generated[1].external_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((deliveries, finalizations, reservations), (0, 0, 0));
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_reserve_overlapping_keys_in_sorted_order() {
        let (pool, terminal, parent) = fixture().await;
        let generated = terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(generated.len(), 2);
        let function_id = &parent.identity().function_id;
        let now = terminal.payload().finished_at_ms;
        let reservation_for = |event_id: &str| FunctionEventReservation {
            account_id: parent.identity().account_id.clone(),
            workspace_id: parent.identity().env_id.clone(),
            function_id: function_id.clone(),
            event_id: event_id.to_owned(),
            run_id: Ulid::new().to_bytes(),
            created_at_ms: now,
            expires_at_ms: now + 60_000,
        };
        let key_a = reservation_for(&generated[0].external_id);
        let key_b = reservation_for(&generated[1].external_id);
        let first_order = [key_b.clone(), key_a.clone()];
        let second_order = [key_a.clone(), key_b.clone()];

        let mut first_connection = pool.acquire().await.unwrap();
        let mut first_transaction = first_connection.begin().await.unwrap();
        let first_outcomes =
            reserve_generated_children_sorted(&mut first_transaction, &first_order, now)
                .await
                .unwrap();
        assert!(first_outcomes.iter().all(|outcome| outcome.inserted));

        let second_pool = pool.clone();
        let (pid_sender, pid_receiver) = tokio::sync::oneshot::channel();
        let second = tokio::spawn(async move {
            let mut connection = second_pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
            pid_sender.send(pid).unwrap();
            let outcomes = reserve_generated_children_sorted(&mut transaction, &second_order, now)
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            outcomes
        });
        let second_pid = pid_receiver.await.unwrap();
        let mut observer = pool.acquire().await.unwrap();
        loop {
            if backend_waits_on_any_lock(&mut observer, second_pid).await {
                break;
            }
            tokio::task::yield_now().await;
        }
        first_transaction.commit().await.unwrap();
        let second_outcomes = second.await.unwrap();
        assert!(second_outcomes.iter().all(|outcome| !outcome.inserted));
        assert!(
            second_outcomes
                .iter()
                .all(|outcome| outcome.winner.is_some())
        );
        assert_eq!(
            second_outcomes[0].winner.as_ref().unwrap().run_id,
            Ulid::from_bytes(key_a.run_id).to_string()
        );
        assert_eq!(
            second_outcomes[0].winner.as_ref().unwrap().created_at_ms,
            now
        );
        assert_eq!(
            second_outcomes[0].winner.as_ref().unwrap().expires_at_ms,
            now + 60_000
        );
        assert_eq!(
            second_outcomes[1].winner.as_ref().unwrap().run_id,
            Ulid::from_bytes(key_b.run_id).to_string()
        );
        assert_eq!(
            second_outcomes[1].winner.as_ref().unwrap().created_at_ms,
            now
        );
        assert_eq!(
            second_outcomes[1].winner.as_ref().unwrap().expires_at_ms,
            now + 60_000
        );
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_rejects_aggregate_source_and_witness_bound() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let names = generated_event_names(&terminal);
        let function_id = Uuid::new_v4().to_string();
        let function_name = "large-child-source";
        let config = serde_json::json!({
            "fv":1,"name":function_name,"slug":function_name,
            "triggers":names.iter().map(|name| serde_json::json!({"event":name})).collect::<Vec<_>>(),
            "steps":[{"id":"step","name":"step","uri":format!("http://127.0.0.1/{}", "x".repeat(1_100_000)),"retries":0}]
        });
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES($1,$2,$3,$3,$4)",
        )
        .bind(&function_id)
        .bind(&parent.identity().app_id)
        .bind(function_name)
        .bind(config.to_string())
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_multiple_generated_children_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::UnsupportedTerminal)
        ));
        transaction.commit().await.unwrap();
        drop(connection);

        let (deliveries, finalizations, children, reservations): (i64, i64, i64, i64) =
            sqlx::query_as(
                "SELECT
                    (SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1),
                    (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=$1),
                    (SELECT count(*)::bigint FROM function_runs WHERE function_id=$2),
                    (SELECT count(*)::bigint FROM native_function_event_dedupe WHERE function_id=$2)",
            )
            .bind(terminal.payload().source.run_id.as_slice())
            .bind(&function_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            (deliveries, finalizations, children, reservations),
            (0, 0, 0, 0)
        );
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_roll_back_all_children_on_late_seal_failure() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let names = generated_event_names(&terminal);
        let function_id =
            add_matching_registration_for_events(&pool, &parent, &names, "multi-rollback").await;
        let outboxes_before: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_outbox WHERE account_id=$1 AND workspace_id=$2",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let owners_before: i64 =
            sqlx::query_scalar("SELECT count(*)::bigint FROM native_run_owners")
                .fetch_one(&pool)
                .await
                .unwrap();
        sqlx::raw_sql(
            "CREATE FUNCTION reject_generated_multiple_child_seal_test() RETURNS trigger
             LANGUAGE plpgsql AS $$ BEGIN
                 IF NEW.sealed THEN RAISE EXCEPTION 'injected multiple-child seal failure'; END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER reject_generated_multiple_child_seal_test
             BEFORE UPDATE ON native_terminal_anchors
             FOR EACH ROW EXECUTE FUNCTION reject_generated_multiple_child_seal_test();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_multiple_generated_children_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Sql(_))
        ));
        transaction.commit().await.unwrap();
        drop(connection);
        sqlx::raw_sql(
            "DROP TRIGGER reject_generated_multiple_child_seal_test ON native_terminal_anchors;
             DROP FUNCTION reject_generated_multiple_child_seal_test();",
        )
        .execute(&pool)
        .await
        .unwrap();

        let (deliveries, finalizations, anchors, links, child_runs, child_statuses, owners, reservations): (i64, i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT
                (SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1),
                (SELECT count(*)::bigint FROM native_finalizations WHERE run_id=$1),
                (SELECT count(*)::bigint FROM native_terminal_anchors WHERE run_id=$1),
                (SELECT count(*)::bigint FROM native_terminal_links WHERE receipt_run_id=$1),
                (SELECT count(*)::bigint FROM function_runs WHERE function_id=$2),
                (SELECT count(*)::bigint FROM native_run_status WHERE function_id=$2),
                (SELECT count(*)::bigint FROM native_run_owners),
                (SELECT count(*)::bigint FROM native_function_event_dedupe WHERE function_id=$2)",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(&function_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            (
                deliveries,
                finalizations,
                anchors,
                links,
                child_runs,
                child_statuses,
                owners,
                reservations
            ),
            (0, 0, 0, 0, 0, 0, owners_before, 0)
        );
        let outboxes_after: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_outbox WHERE account_id=$1 AND workspace_id=$2",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(outboxes_after, outboxes_before);
        let status: String =
            sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "running");
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_replay_rejects_missing_or_tampered_child_rows() {
        for tamper in ["missing_owner", "wrong_owner", "source", "witness"] {
            let (pool, terminal, parent) = fixture().await;
            add_valid_unrelated_registrations(&pool, &parent).await;
            let names = generated_event_names(&terminal);
            let function_id = add_matching_registration_for_events(
                &pool,
                &parent,
                &names,
                &format!("multi-{tamper}"),
            )
            .await;
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            drop(connection);

            let evidence_bytes: Vec<u8> = sqlx::query_scalar(
                "SELECT match_evidence FROM native_finalizations WHERE run_id=$1",
            )
            .bind(terminal.payload().source.run_id.as_slice())
            .fetch_one(&pool)
            .await
            .unwrap();
            let evidence: GeneratedMultipleChildrenEvidenceV2 =
                serde_json::from_slice(&evidence_bytes).unwrap();
            let child = evidence
                .children
                .iter()
                .find(|child| child.function_id == function_id)
                .unwrap();
            match tamper {
                "missing_owner" => {
                    sqlx::query(
                        "ALTER TABLE native_run_owners DISABLE TRIGGER native_run_owners_no_delete",
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                    sqlx::query("DELETE FROM native_run_owners WHERE outbox_id=$1")
                        .bind(child.source_outbox_id)
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query(
                        "ALTER TABLE native_run_owners ENABLE TRIGGER native_run_owners_no_delete",
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                "wrong_owner" => {
                    sqlx::query("ALTER TABLE native_run_owners DISABLE TRIGGER ALL")
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query("UPDATE native_run_owners SET run_id=$1 WHERE outbox_id=$2")
                        .bind(Ulid::new().to_string())
                        .bind(child.source_outbox_id)
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query("ALTER TABLE native_run_owners ENABLE TRIGGER ALL")
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                "source" => {
                    sqlx::query(
                        "ALTER TABLE native_outbox DISABLE TRIGGER native_outbox_source_immutable",
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                    sqlx::query("UPDATE native_outbox SET payload='{}' WHERE id=$1")
                        .bind(child.source_outbox_id)
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query(
                        "ALTER TABLE native_outbox ENABLE TRIGGER native_outbox_source_immutable",
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                "witness" => {
                    sqlx::query(
                        "ALTER TABLE native_outbox DISABLE TRIGGER native_outbox_source_immutable",
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                    sqlx::query("UPDATE native_outbox SET prepared_sha256=$1 WHERE id=$2")
                        .bind("0".repeat(64))
                        .bind(child.source_outbox_id)
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query(
                        "ALTER TABLE native_outbox ENABLE TRIGGER native_outbox_source_immutable",
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                _ => unreachable!(),
            }

            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            assert!(matches!(
                project_multiple_generated_children_for_test_in(&mut transaction, &terminal).await,
                Err(PostgresTerminalError::Conflict)
            ));
            for index in 0..terminal.payload().all_generated_events().count() {
                assert!(matches!(
                    generated_multiple_children_delivery_receipt_for_test_in(
                        &mut transaction,
                        &parent.identity().account_id,
                        &parent.identity().env_id,
                        terminal.payload().source.run_id,
                        u16::try_from(index).unwrap(),
                    )
                    .await,
                    Err(PostgresTerminalError::Conflict)
                ));
            }
            transaction.commit().await.unwrap();

            match tamper {
                "missing_owner" => {
                    let owners: i64 = sqlx::query_scalar(
                        "SELECT count(*)::bigint FROM native_run_owners WHERE outbox_id=$1",
                    )
                    .bind(child.source_outbox_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                    assert_eq!(owners, 0);
                }
                "wrong_owner" => {
                    let owner_run_id: String = sqlx::query_scalar(
                        "SELECT run_id FROM native_run_owners WHERE outbox_id=$1",
                    )
                    .bind(child.source_outbox_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                    assert_ne!(owner_run_id, child.run_id);
                }
                "source" => {
                    let source_payload: String =
                        sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=$1")
                            .bind(child.source_outbox_id)
                            .fetch_one(&pool)
                            .await
                            .unwrap();
                    assert_eq!(source_payload, "{}");
                }
                "witness" => {
                    let prepared_sha256: String =
                        sqlx::query_scalar("SELECT prepared_sha256 FROM native_outbox WHERE id=$1")
                            .bind(child.source_outbox_id)
                            .fetch_one(&pool)
                            .await
                            .unwrap();
                    assert_eq!(prepared_sha256, "0".repeat(64));
                }
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn postgres_generated_delivery_lookup_survives_direct_schedule_progress() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        add_matching_registration(&pool, &parent, &event_name, "lookup-schedule-progress").await;

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        let stored_deliveries = PostgresGeneratedEventDeliveryRepository::verify_terminal_in(
            &mut transaction,
            &terminal,
        )
        .await
        .unwrap();
        let evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        let evidence: GeneratedSingleChildEvidenceV1 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        let child = evidence.child;
        transaction.commit().await.unwrap();
        drop(connection);

        let prepared_payload: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=$1")
                .bind(child.source_outbox_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let witness = PreparedWitness::new(prepared_payload);
        assert_eq!(witness.sha256(), child.schedule_sha256);
        sqlx::query("ALTER TABLE native_outbox DISABLE TRIGGER native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload=NULL,prepared_sha256=NULL WHERE id=$1",
        )
        .bind(child.source_outbox_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("ALTER TABLE native_outbox ENABLE TRIGGER native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();

        let schedule_store = PostgresScheduleStore::new(pool.clone());
        schedule_store.migrate().await.unwrap();
        let sampled_at_ms = child.available_at_ms;
        let claim = schedule_store
            .claim_next_direct(sampled_at_ms)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.run_id, child.run_id);
        assert_eq!(claim.attempts, 1);
        assert!(claim.prepared.is_none());
        let prepared = schedule_store
            .persist_prepared(&claim, sampled_at_ms, &witness)
            .await
            .unwrap()
            .unwrap();
        let stored_witness = match prepared {
            PersistedScheduleWitness::Inserted(witness)
            | PersistedScheduleWitness::Existing(witness) => witness,
        };
        assert_eq!(stored_witness.sha256(), child.schedule_sha256);
        assert_eq!(
            schedule_store
                .record_outcome(
                    &claim,
                    sampled_at_ms + 1,
                    ScheduleOutcomeEvidence::AppliedReceipt {
                        prepared_sha256: stored_witness.sha256(),
                    },
                )
                .await
                .unwrap(),
            ScheduleCasResult::Written
        );
        let child_run_id = Ulid::from_string(&child.run_id).unwrap().to_bytes();
        let changed = sqlx::query(
            "UPDATE native_run_status SET status='running'
             WHERE run_id=$1 AND status='queued'",
        )
        .bind(child_run_id.as_slice())
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected();
        assert_eq!(changed, 1);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            project_single_generated_child_for_test_in(&mut transaction, &terminal).await,
            Err(PostgresTerminalError::Conflict)
        ));
        for (index, expected) in stored_deliveries.iter().enumerate() {
            let receipt = generated_single_child_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::try_from(index).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(&receipt, expected);
        }
        sqlx::query("INSERT INTO function_finishes(run_id,status) VALUES($1,'Completed')")
            .bind(child_run_id.as_slice())
            .execute(&mut *transaction)
            .await
            .unwrap();
        let changed = sqlx::query(
            "UPDATE native_run_status SET status='completed'
             WHERE run_id=$1 AND status='running'",
        )
        .bind(child_run_id.as_slice())
        .execute(&mut *transaction)
        .await
        .unwrap()
        .rows_affected();
        assert_eq!(changed, 1);
        for (index, expected) in stored_deliveries.iter().enumerate() {
            let receipt = generated_single_child_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::try_from(index).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(&receipt, expected);
        }
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_child_delivery_lookup_rejects_tenant_and_owner_mismatch() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        add_matching_registration(&pool, &parent, &event_name, "lookup-tenant-owner").await;
        let parent_run_id = terminal.payload().source.run_id;
        let account_id = parent.identity().account_id.clone();
        let workspace_id = parent.identity().env_id.clone();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);

        for (account, workspace) in [
            ("wrong-account", workspace_id.as_str()),
            (account_id.as_str(), "wrong-workspace"),
        ] {
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin().await.unwrap();
            assert!(matches!(
                generated_single_child_delivery_receipt_for_test_in(
                    &mut transaction,
                    account,
                    workspace,
                    parent_run_id,
                    u16::from(generated.generated_index),
                )
                .await,
                Err(PostgresTerminalError::Conflict)
            ));
            transaction.rollback().await.unwrap();
        }

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        sqlx::query("ALTER TABLE native_run_owners DISABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("UPDATE native_run_owners SET owner='legacy' WHERE run_id=$1")
            .bind(Ulid::from_bytes(parent_run_id).to_string())
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE native_run_owners ENABLE TRIGGER ALL")
            .execute(&mut *transaction)
            .await
            .unwrap();
        assert!(matches!(
            generated_single_child_delivery_receipt_for_test_in(
                &mut transaction,
                &account_id,
                &workspace_id,
                parent_run_id,
                u16::from(generated.generated_index),
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_child_delivery_lookup_rejects_missing_delivery_receipt() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        add_matching_registration(&pool, &parent, &event_name, "lookup-missing-delivery").await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);

        sqlx::query(
            "ALTER TABLE native_generated_event_deliveries
             DISABLE TRIGGER native_generated_event_delivery_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "DELETE FROM native_generated_event_deliveries
             WHERE parent_run_id=$1 AND generated_index=$2",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(i32::from(generated.generated_index))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_generated_event_deliveries
             ENABLE TRIGGER native_generated_event_delivery_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            generated_single_child_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                u16::from(generated.generated_index),
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_deliveries WHERE parent_run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(remaining, 0);
    }

    #[tokio::test]
    async fn postgres_generated_delivery_lookup_rejects_relabelled_v2_as_v1() {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let names = generated_event_names(&terminal);
        add_matching_registration_for_events(&pool, &parent, &names, "lookup-relabelled-v2").await;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);

        let row = sqlx::query(
            "SELECT receipt_id,match_evidence,receipt_binding,receipt_binding_sha256
             FROM native_finalizations WHERE run_id=$1",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        let receipt_id: i64 = row.try_get("receipt_id").unwrap();
        let evidence_bytes: Vec<u8> = row.try_get("match_evidence").unwrap();
        let mut evidence: GeneratedMultipleChildrenEvidenceV2 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        evidence.v = 1;
        let evidence_bytes = serde_json::to_vec(&evidence).unwrap();
        let evidence_sha256 = digest(&evidence_bytes);
        let stored_binding: Vec<u8> = row.try_get("receipt_binding").unwrap();
        let stored_binding_sha256: String = row.try_get("receipt_binding_sha256").unwrap();
        let binding =
            TerminalReceiptBinding::from_bytes(&stored_binding, &stored_binding_sha256).unwrap();
        let mut binding_data = binding.data().clone();
        binding_data.evidence_sha256 = evidence_sha256.clone();
        let relabelled_binding = TerminalReceiptBinding::from_data(binding_data).unwrap();

        sqlx::query(
            "ALTER TABLE native_finalizations DISABLE TRIGGER native_terminal_receipt_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE native_finalizations
             SET match_evidence=$1,match_evidence_sha256=$2,
                 receipt_binding=$3,receipt_binding_sha256=$4
             WHERE receipt_id=$5",
        )
        .bind(&evidence_bytes)
        .bind(&evidence_sha256)
        .bind(relabelled_binding.as_bytes())
        .bind(relabelled_binding.digest())
        .bind(receipt_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_finalizations ENABLE TRIGGER native_terminal_receipt_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_terminal_anchors DISABLE TRIGGER native_terminal_anchor_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE native_terminal_anchors SET evidence_sha256=$1 WHERE run_id=$2")
            .bind(&evidence_sha256)
            .bind(terminal.payload().source.run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "ALTER TABLE native_terminal_anchors ENABLE TRIGGER native_terminal_anchor_immutable",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            generated_event_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            generated_single_child_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            generated_multiple_children_delivery_receipt_for_test_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_single_child_delivery_lookup_serializes_with_seal_and_replay() {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        add_matching_registration(&pool, &parent, &event_name, "lookup-locks").await;
        let account_id = parent.identity().account_id.clone();
        let workspace_id = parent.identity().env_id.clone();
        let parent_run_id = terminal.payload().source.run_id;

        let mut seal_connection = pool.acquire().await.unwrap();
        let mut seal_transaction = seal_connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut seal_transaction, &terminal)
            .await
            .unwrap();
        let mut reader_connection = pool.acquire().await.unwrap();
        let mut reader_transaction = reader_connection.begin().await.unwrap();
        let reader_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *reader_transaction)
            .await
            .unwrap();
        let mut lookup = Box::pin(generated_single_child_delivery_receipt_for_test_in(
            &mut reader_transaction,
            &account_id,
            &workspace_id,
            parent_run_id,
            u16::from(generated.generated_index),
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut lookup => {
                    panic!("delivery lookup returned before the seal transaction committed (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_any_lock(&mut seal_transaction, reader_pid).await {
                break;
            }
        }
        seal_transaction.commit().await.unwrap();
        let sealed_receipt = lookup.await.unwrap();
        reader_transaction.commit().await.unwrap();

        let mut replay_transaction = seal_connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut replay_transaction, &terminal)
            .await
            .unwrap();
        let mut reader_transaction = reader_connection.begin().await.unwrap();
        let reader_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *reader_transaction)
            .await
            .unwrap();
        let mut lookup = Box::pin(generated_single_child_delivery_receipt_for_test_in(
            &mut reader_transaction,
            &account_id,
            &workspace_id,
            parent_run_id,
            u16::from(generated.generated_index),
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut lookup => {
                    panic!("delivery lookup returned before the replay transaction committed (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_any_lock(&mut replay_transaction, reader_pid).await {
                break;
            }
        }
        replay_transaction.commit().await.unwrap();
        let replayed_receipt = lookup.await.unwrap();
        reader_transaction.commit().await.unwrap();
        assert_eq!(replayed_receipt, sealed_receipt);
    }

    async fn sealed_lease_fixture() -> (PgPool, TerminalPayload, ScheduleSource) {
        let (pool, terminal, parent) = fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        super::lease::migrate(&pool).await.unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let confirmed = project_no_matching_generated_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        assert!(!confirmed.replayed);
        transaction.commit().await.unwrap();
        (pool, terminal, parent)
    }

    async fn sealed_single_child_lease_fixture() -> (
        PgPool,
        TerminalPayload,
        ScheduleSource,
        GeneratedChildReceiptV1,
    ) {
        let (pool, terminal, parent) = single_child_fixture().await;
        add_valid_unrelated_registrations(&pool, &parent).await;
        let generated = terminal.payload().all_generated_events().next().unwrap();
        let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
            .unwrap()
            .name;
        add_matching_registration(&pool, &parent, &event_name, "event-lease").await;
        super::lease::migrate(&pool).await.unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);
        let evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence: GeneratedSingleChildEvidenceV1 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        (pool, terminal, parent, evidence.child)
    }

    async fn lease_row_count(pool: &PgPool, parent_run_id: [u8; 16]) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_generated_event_delivery_leases
             WHERE parent_run_id=$1",
        )
        .bind(parent_run_id.as_slice())
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn reset_lease_migration(pool: &PgPool) {
        sqlx::query("DROP TABLE IF EXISTS native_generated_event_delivery_leases")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX IF EXISTS native_generated_event_deliveries_tenant_id_idx")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM inngest_rust_event_delivery_migrations WHERE version=2")
            .execute(pool)
            .await
            .unwrap();
        super::lease::migrate(pool).await.unwrap();
    }

    async fn assert_lease_migration_ledger_intact(pool: &PgPool) {
        let entries: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint
             FROM inngest_rust_event_delivery_migrations
             WHERE version=2",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(
            entries, 1,
            "schema drift must leave the migration ledger intact"
        );
    }

    async fn delivery_receipt_ids(pool: &PgPool, parent_run_id: [u8; 16]) -> Vec<i64> {
        sqlx::query_scalar(
            "SELECT id FROM native_generated_event_deliveries
             WHERE parent_run_id=$1 ORDER BY generated_index",
        )
        .bind(parent_run_id.as_slice())
        .fetch_all(pool)
        .await
        .unwrap()
    }

    async fn ready_delivery_receipt_ids(
        pool: &PgPool,
        account_id: &str,
        workspace_id: &str,
        now_ms: i64,
    ) -> Vec<i64> {
        sqlx::query_scalar(
            "SELECT delivery.id
             FROM native_generated_event_deliveries delivery
             LEFT JOIN native_generated_event_delivery_leases lease
               ON lease.receipt_id = delivery.id
             WHERE delivery.account_id = $1 AND delivery.workspace_id = $2
               AND (lease.receipt_id IS NULL OR
                    (lease.acknowledged_at_ms IS NULL AND
                     (lease.lease_until_ms IS NULL OR lease.lease_until_ms <= $3)))
             ORDER BY delivery.id",
        )
        .bind(account_id)
        .bind(workspace_id)
        .bind(now_ms)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    async fn discover_delivery_page(
        pool: &PgPool,
        account_id: &str,
        workspace_id: &str,
        cursor: i64,
        now_ms: i64,
        limit: u16,
    ) -> crate::postgres_event_delivery::GeneratedEventDeliveryCandidatePage {
        let mut connection = pool.acquire().await.unwrap();
        PostgresGeneratedEventDeliveryRepository::discover_ready_in(
            &mut connection,
            account_id,
            workspace_id,
            cursor,
            now_ms,
            limit,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn postgres_generated_delivery_discovery_wraps_bounded_pages_and_scopes_tenant() {
        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let receipt_ids = delivery_receipt_ids(&pool, terminal.payload().source.run_id).await;
        assert_eq!(receipt_ids.len(), 2);

        let target_ready = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            receipt_ids[0] - 1,
            100,
            128,
        )
        .await;
        assert!(
            target_ready
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[0])
        );
        assert!(
            target_ready
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[1])
        );

        let wrapped = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            i64::MAX,
            100,
            1,
        )
        .await;
        assert_eq!(wrapped.candidates.len(), 1, "page must respect its bound");
        assert_eq!(wrapped.next_cursor, wrapped.candidates[0].receipt_id);

        let next = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            wrapped.next_cursor,
            100,
            1,
        )
        .await;
        assert_eq!(next.candidates.len(), 1, "page must respect its bound");
        assert!(next.candidates[0].receipt_id > wrapped.candidates[0].receipt_id);

        let other_tenant = discover_delivery_page(
            &pool,
            &Uuid::new_v4().to_string(),
            &identity.env_id,
            0,
            100,
            128,
        )
        .await;
        assert!(other_tenant.candidates.is_empty());

        let bad_cursor = PostgresGeneratedEventDeliveryRepository::discover_ready_in(
            &mut pool.acquire().await.unwrap(),
            &identity.account_id,
            &identity.env_id,
            -1,
            100,
            1,
        )
        .await;
        assert!(matches!(
            bad_cursor,
            Err(GeneratedEventDeliveryError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn postgres_generated_delivery_discovery_uses_one_directional_pages_and_wraps_after_tail()
    {
        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let receipt_ids = delivery_receipt_ids(&pool, terminal.payload().source.run_id).await;
        assert_eq!(receipt_ids.len(), 2);

        // The tail has one row and the page has spare capacity. Return only
        // that row; the head is a separate page after the tail becomes empty.
        let tail = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            receipt_ids[0],
            100,
            2,
        )
        .await;
        assert_eq!(
            tail.candidates
                .iter()
                .map(|candidate| candidate.receipt_id)
                .collect::<Vec<_>>(),
            vec![receipt_ids[1]]
        );
        assert_eq!(tail.next_cursor, receipt_ids[1]);

        let wrapped = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            tail.next_cursor,
            100,
            2,
        )
        .await;
        let wrapped_ids = wrapped
            .candidates
            .iter()
            .map(|candidate| candidate.receipt_id)
            .collect::<Vec<_>>();
        let head_ids =
            ready_delivery_receipt_ids(&pool, &identity.account_id, &identity.env_id, 100).await;
        let expected_head_ids = head_ids.iter().take(2).copied().collect::<Vec<_>>();
        assert_eq!(wrapped_ids, expected_head_ids);
        assert!(wrapped_ids.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(wrapped.next_cursor, *wrapped_ids.last().unwrap());
        assert_eq!(head_ids.last(), Some(&receipt_ids[1]));

        // Continue forward from the wrapped head page until the prior tail is
        // reached. Each scan remains a strictly increasing keyset page.
        let mut scan_cursor = wrapped.next_cursor;
        let remaining_ids = head_ids
            .iter()
            .copied()
            .filter(|receipt_id| *receipt_id > scan_cursor)
            .collect::<Vec<_>>();
        for expected_page in remaining_ids.chunks(2) {
            let page = discover_delivery_page(
                &pool,
                &identity.account_id,
                &identity.env_id,
                scan_cursor,
                100,
                2,
            )
            .await;
            let page_ids = page
                .candidates
                .iter()
                .map(|candidate| candidate.receipt_id)
                .collect::<Vec<_>>();
            assert_eq!(page_ids, expected_page);
            assert!(page_ids.windows(2).all(|pair| pair[0] < pair[1]));
            scan_cursor = page.next_cursor;
        }
        assert_eq!(scan_cursor, receipt_ids[1]);

        // Newly sealed rows above the old cursor become visible on the next
        // forward page after the wrap cycle returns to that tail.
        let (later_pool, later_terminal, later_parent) = fixture().await;
        add_valid_unrelated_registrations(&later_pool, &later_parent).await;
        let mut connection = later_pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_no_matching_generated_for_test_in(&mut transaction, &later_terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        let later_receipt_ids =
            delivery_receipt_ids(&later_pool, later_terminal.payload().source.run_id).await;
        assert_eq!(later_receipt_ids.len(), 2);
        assert!(later_receipt_ids[0] > receipt_ids[1]);

        let later_page = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            scan_cursor,
            100,
            2,
        )
        .await;
        let later_ids = later_page
            .candidates
            .iter()
            .map(|candidate| candidate.receipt_id)
            .collect::<Vec<_>>();
        assert_eq!(later_ids, later_receipt_ids);
        assert!(later_ids.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(later_page.next_cursor, *later_receipt_ids.last().unwrap());

        let next_wrap = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            later_page.next_cursor,
            100,
            2,
        )
        .await;
        let next_wrap_ids = next_wrap
            .candidates
            .iter()
            .map(|candidate| candidate.receipt_id)
            .collect::<Vec<_>>();
        assert_eq!(next_wrap_ids, expected_head_ids);
        assert!(next_wrap_ids.windows(2).all(|pair| pair[0] < pair[1]));

        let empty = discover_delivery_page(
            &pool,
            &Uuid::new_v4().to_string(),
            &identity.env_id,
            71,
            100,
            2,
        )
        .await;
        assert!(empty.candidates.is_empty());
        assert_eq!(empty.next_cursor, 71);
    }

    #[tokio::test]
    async fn postgres_generated_delivery_discovery_filters_live_expired_and_acknowledged_state_without_locking()
     {
        use super::lease::{AckOutcome, ClaimOutcome};

        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let receipt_ids = delivery_receipt_ids(&pool, terminal.payload().source.run_id).await;
        assert_eq!(receipt_ids.len(), 2);
        let initially_ready = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            receipt_ids[0] - 1,
            100,
            128,
        )
        .await;
        assert!(
            initially_ready
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[0])
        );
        assert!(
            initially_ready
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[1])
        );

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(live) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || 100,
            50,
        )
        .await
        .unwrap() else {
            panic!("first receipt should be claimable");
        };
        transaction.commit().await.unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(acknowledged) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            1,
            || 100,
            100,
        )
        .await
        .unwrap() else {
            panic!("second receipt should be claimable");
        };
        assert_eq!(
            super::lease::ack_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                1,
                acknowledged.token,
                acknowledged.generation,
                || 101,
            )
            .await
            .unwrap(),
            AckOutcome::Acknowledged
        );
        transaction.commit().await.unwrap();

        let before_expiry = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            receipt_ids[0] - 1,
            120,
            128,
        )
        .await;
        assert!(
            !before_expiry
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[0])
        );
        assert!(
            !before_expiry
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[1])
        );

        let at_expiry = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            receipt_ids[0] - 1,
            live.lease_until_ms,
            128,
        )
        .await;
        assert!(
            at_expiry
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[0])
        );
        assert!(
            !at_expiry
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[1])
        );

        let mut blocker_connection = pool.acquire().await.unwrap();
        let mut blocker_transaction = blocker_connection.begin().await.unwrap();
        sqlx::query(
            "SELECT receipt_id FROM native_generated_event_delivery_leases
             WHERE receipt_id=$1 FOR UPDATE",
        )
        .bind(receipt_ids[0])
        .fetch_one(&mut *blocker_transaction)
        .await
        .unwrap();
        let nonlocking_read = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            discover_delivery_page(
                &pool,
                &identity.account_id,
                &identity.env_id,
                receipt_ids[0] - 1,
                live.lease_until_ms,
                128,
            ),
        )
        .await
        .expect("discovery must not wait for lease row locks");
        assert!(
            nonlocking_read
                .candidates
                .iter()
                .any(|candidate| candidate.receipt_id == receipt_ids[0])
        );
        blocker_transaction.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_delivery_duplicate_candidates_still_require_authenticated_claim() {
        use super::lease::ClaimOutcome;

        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let receipt_ids = delivery_receipt_ids(&pool, terminal.payload().source.run_id).await;
        let cursor = receipt_ids[0] - 1;
        let first_copy = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            cursor,
            100,
            1,
        )
        .await;
        let second_copy = discover_delivery_page(
            &pool,
            &identity.account_id,
            &identity.env_id,
            cursor,
            100,
            1,
        )
        .await;
        assert_eq!(first_copy.candidates, second_copy.candidates);
        let candidate = &first_copy.candidates[0];
        assert_eq!(candidate.receipt_id, receipt_ids[0]);

        let mut unauthorized_connection = pool.acquire().await.unwrap();
        let mut unauthorized_transaction = unauthorized_connection.begin().await.unwrap();
        assert!(matches!(
            super::lease::claim_in(
                &mut unauthorized_transaction,
                &Uuid::new_v4().to_string(),
                &identity.env_id,
                candidate.parent_run_id,
                u16::try_from(candidate.generated_index).unwrap(),
                || 100,
                100,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        unauthorized_transaction.commit().await.unwrap();
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            0,
            "an advisory candidate must not authorize lease-state creation"
        );

        let mut first_connection = pool.acquire().await.unwrap();
        let mut first_transaction = first_connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(first_claim) = super::lease::claim_in(
            &mut first_transaction,
            &identity.account_id,
            &identity.env_id,
            candidate.parent_run_id,
            u16::try_from(candidate.generated_index).unwrap(),
            || 100,
            100,
        )
        .await
        .unwrap() else {
            panic!("authenticated first candidate claim should succeed");
        };
        let mut second_connection = pool.acquire().await.unwrap();
        let mut second_transaction = second_connection.begin().await.unwrap();
        let second_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *second_transaction)
            .await
            .unwrap();
        let mut second_claim = Box::pin(super::lease::claim_in(
            &mut second_transaction,
            &identity.account_id,
            &identity.env_id,
            candidate.parent_run_id,
            u16::try_from(candidate.generated_index).unwrap(),
            || 100,
            100,
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut second_claim => {
                    panic!("duplicate claim completed before the first transaction committed (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_any_lock(&mut first_transaction, second_pid).await {
                break;
            }
        }
        first_transaction.commit().await.unwrap();
        assert!(matches!(second_claim.await.unwrap(), ClaimOutcome::Busy));
        second_transaction.commit().await.unwrap();
        assert_eq!(first_claim.generation, 1);
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            1
        );
    }

    #[tokio::test]
    async fn postgres_no_match_lease_migration_rejects_ambiguous_legacy_test_state() {
        let (pool, _, _) = sealed_lease_fixture().await;
        sqlx::query("CREATE TABLE native_no_match_delivery_lease_test (receipt_id BIGINT)")
            .execute(&pool)
            .await
            .unwrap();
        let error = super::lease::migrate(&pool).await.unwrap_err();
        assert!(
            error.contains("ambiguous upgrade"),
            "legacy test-only lease state must fail closed: {error}"
        );
        sqlx::query("DROP TABLE native_no_match_delivery_lease_test")
            .execute(&pool)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn postgres_no_match_lease_migration_rejects_dropped_table_with_ledger() {
        let (pool, _, _) = sealed_lease_fixture().await;
        sqlx::query("DROP TABLE native_generated_event_delivery_leases")
            .execute(&pool)
            .await
            .unwrap();
        let error = super::lease::migrate(&pool).await.unwrap_err();
        assert!(
            error.contains("schema does not match"),
            "dropped table with an intact ledger must be rejected: {error}"
        );
        reset_lease_migration(&pool).await;
    }

    #[tokio::test]
    async fn postgres_no_match_lease_migration_rejects_weakened_check_with_ledger() {
        let (pool, _, _) = sealed_lease_fixture().await;
        sqlx::query(
            "ALTER TABLE native_generated_event_delivery_leases
             DROP CONSTRAINT native_generated_event_delivery_leases_state_check",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_generated_event_delivery_leases
             ADD CONSTRAINT native_generated_event_delivery_leases_state_check
             CHECK (generation >= 0)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = super::lease::migrate(&pool).await.unwrap_err();
        assert!(
            error.contains("schema does not match"),
            "weakened state check with an intact ledger must be rejected: {error}"
        );
        reset_lease_migration(&pool).await;
    }

    #[tokio::test]
    async fn postgres_no_match_lease_migration_rejects_column_default_drift_with_ledger() {
        let (pool, _, _) = sealed_lease_fixture().await;
        for (statement, drift) in [
            (
                "ALTER TABLE native_generated_event_delivery_leases
                 ALTER COLUMN generation DROP DEFAULT",
                "dropped generation default",
            ),
            (
                "ALTER TABLE native_generated_event_delivery_leases
                 ALTER COLUMN generation SET DEFAULT 1",
                "nonzero generation default",
            ),
            (
                "ALTER TABLE native_generated_event_delivery_leases
                 ALTER COLUMN lease_until_ms SET DEFAULT 0",
                "unexpected lease deadline default",
            ),
        ] {
            sqlx::query(statement).execute(&pool).await.unwrap();
            let error = super::lease::migrate(&pool).await.unwrap_err();
            assert!(
                error.contains("schema does not match"),
                "{drift} with an intact ledger must be rejected: {error}"
            );
            assert_lease_migration_ledger_intact(&pool).await;
            reset_lease_migration(&pool).await;
        }
    }

    #[tokio::test]
    async fn postgres_no_match_lease_migration_rejects_identity_column_with_ledger() {
        let (pool, _, _) = sealed_lease_fixture().await;
        sqlx::query(
            "ALTER TABLE native_generated_event_delivery_leases
             ALTER COLUMN generation DROP DEFAULT",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_generated_event_delivery_leases
             ALTER COLUMN generation ADD GENERATED BY DEFAULT AS IDENTITY",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = super::lease::migrate(&pool).await.unwrap_err();
        assert!(
            error.contains("schema does not match"),
            "identity column with an intact ledger must be rejected: {error}"
        );
        assert_lease_migration_ledger_intact(&pool).await;
        reset_lease_migration(&pool).await;
    }

    #[tokio::test]
    async fn postgres_no_match_lease_migration_rejects_changed_foreign_key_with_ledger() {
        let (pool, _, _) = sealed_lease_fixture().await;
        sqlx::query(
            "ALTER TABLE native_generated_event_delivery_leases
             DROP CONSTRAINT native_generated_event_delivery_leases_receipt_identity_fkey",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "ALTER TABLE native_generated_event_delivery_leases
             ADD CONSTRAINT native_generated_event_delivery_leases_receipt_identity_fkey
             FOREIGN KEY (account_id, workspace_id, parent_run_id, generated_index)
             REFERENCES native_generated_event_deliveries
                 (account_id, workspace_id, parent_run_id, generated_index)
             ON DELETE CASCADE",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = super::lease::migrate(&pool).await.unwrap_err();
        assert!(
            error.contains("schema does not match"),
            "changed foreign key with an intact ledger must be rejected: {error}"
        );
        assert_lease_migration_ledger_intact(&pool).await;
        reset_lease_migration(&pool).await;
    }

    #[tokio::test]
    async fn postgres_no_match_lease_migration_rejects_extra_index_with_ledger() {
        let (pool, _, _) = sealed_lease_fixture().await;
        sqlx::query(
            "CREATE INDEX native_generated_event_delivery_leases_unexpected_idx
             ON native_generated_event_delivery_leases (lease_until_ms)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let error = super::lease::migrate(&pool).await.unwrap_err();
        assert!(
            error.contains("schema does not match"),
            "extra index with an intact ledger must be rejected: {error}"
        );
        assert_lease_migration_ledger_intact(&pool).await;
        reset_lease_migration(&pool).await;
    }

    #[tokio::test]
    async fn postgres_no_match_lease_claim_samples_clock_after_waiting_for_lease_lock() {
        use super::lease::ClaimOutcome;
        use std::sync::{
            Arc,
            atomic::{AtomicI64, Ordering},
        };

        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(first) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || 100,
            20,
        )
        .await
        .unwrap() else {
            panic!("initial claimant should own an unclaimed receipt");
        };
        transaction.commit().await.unwrap();
        assert_eq!(first.lease_until_ms, 120);

        for (initial_now_ms, sampled_now_ms, expected_generation) in [(119, 120, 2), (139, 141, 3)]
        {
            let mut blocker_connection = pool.acquire().await.unwrap();
            let mut blocker_transaction = blocker_connection.begin().await.unwrap();
            sqlx::query(
                "SELECT receipt_id FROM native_generated_event_delivery_leases
                 WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3
                   AND generated_index=0 FOR UPDATE",
            )
            .bind(&identity.account_id)
            .bind(&identity.env_id)
            .bind(terminal.payload().source.run_id.as_slice())
            .fetch_one(&mut *blocker_transaction)
            .await
            .unwrap();

            let mut claim_connection = pool.acquire().await.unwrap();
            let mut claim_transaction = claim_connection.begin().await.unwrap();
            let claim_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *claim_transaction)
                .await
                .unwrap();
            let clock = Arc::new(AtomicI64::new(initial_now_ms));
            let sampled_clock = Arc::clone(&clock);
            let mut claim = Box::pin(super::lease::claim_in(
                &mut claim_transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                move || sampled_clock.load(Ordering::SeqCst),
                20,
            ));
            loop {
                tokio::select! {
                    biased;
                    result = &mut claim => {
                        panic!("claim completed before its lease lock was released (ok={})", result.is_ok());
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if backend_waits_on_any_lock(&mut blocker_transaction, claim_pid).await {
                    break;
                }
            }
            clock.store(sampled_now_ms, Ordering::SeqCst);
            blocker_transaction.commit().await.unwrap();
            let ClaimOutcome::Claimed(claimed) = claim.await.unwrap() else {
                panic!("claim at or beyond the old deadline should advance the generation");
            };
            assert_eq!(claimed.generation, expected_generation);
            assert_eq!(claimed.lease_until_ms, sampled_now_ms + 20);
            claim_transaction.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn postgres_no_match_lease_retry_samples_clock_after_waiting_for_lease_lock() {
        use super::lease::ClaimOutcome;
        use std::sync::{
            Arc,
            atomic::{AtomicI64, Ordering},
        };

        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(claim) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || 100,
            20,
        )
        .await
        .unwrap() else {
            panic!("initial claimant should own an unclaimed receipt");
        };
        transaction.commit().await.unwrap();

        for sampled_now_ms in [claim.lease_until_ms, claim.lease_until_ms + 1] {
            let mut blocker_connection = pool.acquire().await.unwrap();
            let mut blocker_transaction = blocker_connection.begin().await.unwrap();
            sqlx::query(
                "SELECT receipt_id FROM native_generated_event_delivery_leases
                 WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3
                   AND generated_index=0 FOR UPDATE",
            )
            .bind(&identity.account_id)
            .bind(&identity.env_id)
            .bind(terminal.payload().source.run_id.as_slice())
            .fetch_one(&mut *blocker_transaction)
            .await
            .unwrap();

            let mut retry_connection = pool.acquire().await.unwrap();
            let mut retry_transaction = retry_connection.begin().await.unwrap();
            let retry_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *retry_transaction)
                .await
                .unwrap();
            let clock = Arc::new(AtomicI64::new(claim.lease_until_ms - 1));
            let sampled_clock = Arc::clone(&clock);
            let mut retry = Box::pin(super::lease::retry_in(
                &mut retry_transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                claim.token,
                claim.generation,
                move || sampled_clock.load(Ordering::SeqCst),
            ));
            loop {
                tokio::select! {
                    biased;
                    result = &mut retry => {
                        panic!("retry completed before its lease lock was released (ok={})", result.is_ok());
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if backend_waits_on_any_lock(&mut blocker_transaction, retry_pid).await {
                    break;
                }
            }
            clock.store(sampled_now_ms, Ordering::SeqCst);
            blocker_transaction.commit().await.unwrap();
            assert!(matches!(retry.await, Err(PostgresTerminalError::Conflict)));
            retry_transaction.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn postgres_no_match_lease_ack_samples_clock_after_waiting_for_lease_lock() {
        use super::lease::ClaimOutcome;
        use std::sync::{
            Arc,
            atomic::{AtomicI64, Ordering},
        };

        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(claim) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || 100,
            20,
        )
        .await
        .unwrap() else {
            panic!("initial claimant should own an unclaimed receipt");
        };
        transaction.commit().await.unwrap();

        for sampled_now_ms in [claim.lease_until_ms, claim.lease_until_ms + 1] {
            let mut blocker_connection = pool.acquire().await.unwrap();
            let mut blocker_transaction = blocker_connection.begin().await.unwrap();
            sqlx::query(
                "SELECT receipt_id FROM native_generated_event_delivery_leases
                 WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3
                   AND generated_index=0 FOR UPDATE",
            )
            .bind(&identity.account_id)
            .bind(&identity.env_id)
            .bind(terminal.payload().source.run_id.as_slice())
            .fetch_one(&mut *blocker_transaction)
            .await
            .unwrap();

            let mut ack_connection = pool.acquire().await.unwrap();
            let mut ack_transaction = ack_connection.begin().await.unwrap();
            let ack_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *ack_transaction)
                .await
                .unwrap();
            let clock = Arc::new(AtomicI64::new(claim.lease_until_ms - 1));
            let sampled_clock = Arc::clone(&clock);
            let mut ack = Box::pin(super::lease::ack_in(
                &mut ack_transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                claim.token,
                claim.generation,
                move || sampled_clock.load(Ordering::SeqCst),
            ));
            loop {
                tokio::select! {
                    biased;
                    result = &mut ack => {
                        panic!("ack completed before its lease lock was released (ok={})", result.is_ok());
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if backend_waits_on_any_lock(&mut blocker_transaction, ack_pid).await {
                    break;
                }
            }
            clock.store(sampled_now_ms, Ordering::SeqCst);
            blocker_transaction.commit().await.unwrap();
            assert!(matches!(ack.await, Err(PostgresTerminalError::Conflict)));
            ack_transaction.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn postgres_no_match_lease_authenticates_before_lazily_creating_state() {
        let (pool, terminal, parent) = sealed_lease_fixture().await;
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            0
        );
        let identity = parent.identity();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();

        assert!(matches!(
            super::lease::claim_in(
                &mut transaction,
                &Uuid::new_v4().to_string(),
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                || 100,
                20,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::claim_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                u16::MAX,
                || 100,
                20,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            0
        );

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        for (now_ms, duration_ms) in [(-1, 20), (0, 0), (9_007_199_254_740_991, 1)] {
            assert!(matches!(
                super::lease::claim_in(
                    &mut transaction,
                    &identity.account_id,
                    &identity.env_id,
                    terminal.payload().source.run_id,
                    0,
                    || now_ms,
                    duration_ms,
                )
                .await,
                Err(PostgresTerminalError::Conflict)
            ));
            assert_eq!(
                lease_row_count(&pool, terminal.payload().source.run_id).await,
                0
            );
        }
        transaction.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_no_match_lease_uses_strict_deadline_and_rejects_stale_generations() {
        use super::lease::{AckOutcome, ClaimOutcome};

        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(first) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || 100,
            20,
        )
        .await
        .unwrap() else {
            panic!("first claimant should own an unclaimed receipt");
        };
        assert_eq!(first.generation, 1);
        assert_eq!(first.lease_until_ms, 120);
        let wrong_account_id = Uuid::new_v4().to_string();
        assert!(matches!(
            super::lease::retry_in(
                &mut transaction,
                &wrong_account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || 119,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::ack_in(
                &mut transaction,
                &wrong_account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || 119,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert_eq!(
            super::lease::retry_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || first.lease_until_ms - 1,
            )
            .await
            .unwrap(),
            first.receipt
        );
        assert!(matches!(
            super::lease::retry_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || first.lease_until_ms,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::ack_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || first.lease_until_ms,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));

        let ClaimOutcome::Claimed(second) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || first.lease_until_ms,
            20,
        )
        .await
        .unwrap() else {
            panic!("lease must be reclaimable at the exact deadline");
        };
        assert_eq!(second.generation, 2);
        assert_eq!(second.lease_until_ms, 140);
        assert_ne!(first.token, second.token);
        assert!(matches!(
            super::lease::retry_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || 120,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::ack_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || 120,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert_eq!(
            super::lease::retry_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                second.token,
                second.generation,
                || second.lease_until_ms - 1,
            )
            .await
            .unwrap(),
            second.receipt
        );
        assert_eq!(
            super::lease::ack_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                second.token,
                second.generation,
                || second.lease_until_ms - 1,
            )
            .await
            .unwrap(),
            AckOutcome::Acknowledged
        );
        transaction.commit().await.unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            super::lease::ack_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                second.token,
                second.generation,
                || 200,
            )
            .await
            .unwrap(),
            AckOutcome::AlreadyAcknowledged,
            "a retry after a lost ack response must observe the committed ack"
        );
        assert!(matches!(
            super::lease::claim_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                || 200,
                20,
            )
            .await
            .unwrap(),
            ClaimOutcome::Acknowledged { generation: 2 }
        ));
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_no_match_lease_claim_and_ack_obey_caller_rollback() {
        use super::lease::{AckOutcome, ClaimOutcome};

        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(rolled_back_claim) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || 300,
            50,
        )
        .await
        .unwrap() else {
            panic!("first claim should succeed");
        };
        transaction.rollback().await.unwrap();
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            0
        );

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(claim) = super::lease::claim_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || 300,
            50,
        )
        .await
        .unwrap() else {
            panic!("rolled back claim must not reserve the receipt");
        };
        assert_eq!(claim.generation, rolled_back_claim.generation);
        assert_eq!(claim.generation, 1);
        transaction.commit().await.unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            super::lease::ack_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                claim.token,
                claim.generation,
                || 320,
            )
            .await
            .unwrap(),
            AckOutcome::Acknowledged
        );
        transaction.rollback().await.unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            super::lease::retry_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                claim.token,
                claim.generation,
                || 320,
            )
            .await
            .unwrap(),
            claim.receipt
        );
        assert_eq!(
            super::lease::ack_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                0,
                claim.token,
                claim.generation,
                || 320,
            )
            .await
            .unwrap(),
            AckOutcome::Acknowledged
        );
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_no_match_lease_concurrent_claim_samples_clock_after_lazy_insert_race() {
        use super::lease::ClaimOutcome;
        use std::sync::{
            Arc,
            atomic::{AtomicI64, Ordering},
        };

        let (pool, terminal, parent) = sealed_lease_fixture().await;
        let identity = parent.identity();
        let mut first_connection = pool.acquire().await.unwrap();
        let mut first_transaction = first_connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(first) = super::lease::claim_in(
            &mut first_transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            || 500,
            100,
        )
        .await
        .unwrap() else {
            panic!("first claimant should own an unclaimed receipt");
        };

        let mut second_connection = pool.acquire().await.unwrap();
        let mut second_transaction = second_connection.begin().await.unwrap();
        let second_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *second_transaction)
            .await
            .unwrap();
        let clock = Arc::new(AtomicI64::new(599));
        let sampled_clock = Arc::clone(&clock);
        let mut second_claim = Box::pin(super::lease::claim_in(
            &mut second_transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            0,
            move || sampled_clock.load(Ordering::SeqCst),
            100,
        ));
        loop {
            tokio::select! {
                biased;
                result = &mut second_claim => {
                    panic!("racing claim completed before the first transaction released its receipt (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_any_lock(&mut first_transaction, second_pid).await {
                break;
            }
        }
        clock.store(first.lease_until_ms, Ordering::SeqCst);
        first_transaction.commit().await.unwrap();
        let ClaimOutcome::Claimed(second) = second_claim.await.unwrap() else {
            panic!("claim at the old deadline should advance the generation");
        };
        second_transaction.commit().await.unwrap();
        assert_eq!(second.generation, first.generation + 1);
        assert_eq!(second.lease_until_ms, first.lease_until_ms + 100);
        assert_ne!(second.token, first.token);
    }
    #[tokio::test]
    async fn postgres_no_match_lease_state_is_absent_for_mixed_and_all_deduplicated_seals() {
        let (mixed_pool, mixed_terminal, mixed_parent) = fixture().await;
        add_valid_unrelated_registrations(&mixed_pool, &mixed_parent).await;
        super::lease::migrate(&mixed_pool).await.unwrap();
        let mixed_generated = mixed_terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(mixed_generated.len(), 2);
        let mixed_names = generated_event_names(&mixed_terminal);
        let mixed_function = add_matching_registration_for_events(
            &mixed_pool,
            &mixed_parent,
            &mixed_names,
            "lease-mixed",
        )
        .await;
        insert_live_reservation(
            &mixed_pool,
            &mixed_parent,
            &mixed_function,
            &mixed_generated[0].external_id,
            mixed_terminal.payload().finished_at_ms,
        )
        .await;

        let mut connection = mixed_pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_multiple_generated_children_for_test_in(&mut transaction, &mixed_terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        let mixed_evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(mixed_terminal.payload().source.run_id.as_slice())
                .fetch_one(&mixed_pool)
                .await
                .unwrap();
        let mixed_evidence: GeneratedMultipleChildrenEvidenceV2 =
            serde_json::from_slice(&mixed_evidence_bytes).unwrap();
        assert_eq!(
            mixed_evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "scheduled_child")
                .count(),
            1
        );
        assert_eq!(
            mixed_evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "deduplicated")
                .count(),
            1
        );
        assert_eq!(
            lease_row_count(&mixed_pool, mixed_terminal.payload().source.run_id).await,
            0
        );

        let (dedup_pool, dedup_terminal, dedup_parent) = fixture().await;
        add_valid_unrelated_registrations(&dedup_pool, &dedup_parent).await;
        super::lease::migrate(&dedup_pool).await.unwrap();
        let dedup_generated = dedup_terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(dedup_generated.len(), 2);
        let dedup_names = generated_event_names(&dedup_terminal);
        let dedup_function = add_matching_registration_for_events(
            &dedup_pool,
            &dedup_parent,
            &dedup_names,
            "lease-all-deduplicated",
        )
        .await;
        for generated in &dedup_generated {
            insert_live_reservation(
                &dedup_pool,
                &dedup_parent,
                &dedup_function,
                &generated.external_id,
                dedup_terminal.payload().finished_at_ms,
            )
            .await;
        }

        let mut connection = dedup_pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_multiple_generated_children_for_test_in(&mut transaction, &dedup_terminal)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        let dedup_evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(dedup_terminal.payload().source.run_id.as_slice())
                .fetch_one(&dedup_pool)
                .await
                .unwrap();
        let dedup_evidence: GeneratedMultipleChildrenEvidenceV2 =
            serde_json::from_slice(&dedup_evidence_bytes).unwrap();
        assert_eq!(
            dedup_evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "scheduled_child")
                .count(),
            0
        );
        assert_eq!(
            dedup_evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "deduplicated")
                .count(),
            2
        );
        assert_eq!(
            lease_row_count(&dedup_pool, dedup_terminal.payload().source.run_id).await,
            0
        );
    }

    #[tokio::test]
    async fn postgres_generated_single_child_event_lease_survives_child_lifecycle_and_reclaims_stale_generation()
     {
        use super::lease::{AckOutcome, ClaimOutcome};

        let (pool, terminal, parent, child) = sealed_single_child_lease_fixture().await;
        let identity = parent.identity();
        let child_run_id = Ulid::from_string(&child.run_id).unwrap().to_bytes();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(first) = super::lease::claim_single_child_delivery_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            child.generated_index,
            || 100,
            20,
        )
        .await
        .unwrap() else {
            panic!("first claimant should own the child-sealed event receipt");
        };
        transaction.commit().await.unwrap();
        assert_eq!(first.generation, 1);
        assert_eq!(first.lease_until_ms, 120);

        let prepared_payload: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=$1")
                .bind(child.source_outbox_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let witness = PreparedWitness::new(prepared_payload);
        assert_eq!(witness.sha256(), child.schedule_sha256);
        sqlx::query("ALTER TABLE native_outbox DISABLE TRIGGER native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload=NULL,prepared_sha256=NULL WHERE id=$1",
        )
        .bind(child.source_outbox_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("ALTER TABLE native_outbox ENABLE TRIGGER native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();

        let schedule_store = PostgresScheduleStore::new(pool.clone());
        schedule_store.migrate().await.unwrap();
        let sampled_at_ms = child.available_at_ms;
        let schedule_claim = schedule_store
            .claim_next_direct(sampled_at_ms)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(schedule_claim.run_id, child.run_id);
        assert_eq!(schedule_claim.attempts, 1);
        assert!(schedule_claim.prepared.is_none());
        let prepared = schedule_store
            .persist_prepared(&schedule_claim, sampled_at_ms, &witness)
            .await
            .unwrap()
            .unwrap();
        let stored_witness = match prepared {
            PersistedScheduleWitness::Inserted(witness)
            | PersistedScheduleWitness::Existing(witness) => witness,
        };
        assert_eq!(stored_witness.sha256(), child.schedule_sha256);
        assert_eq!(
            schedule_store
                .record_outcome(
                    &schedule_claim,
                    sampled_at_ms + 1,
                    ScheduleOutcomeEvidence::AppliedReceipt {
                        prepared_sha256: stored_witness.sha256(),
                    },
                )
                .await
                .unwrap(),
            ScheduleCasResult::Written
        );
        let changed = sqlx::query(
            "UPDATE native_run_status SET status='running'
             WHERE run_id=$1 AND status='queued'",
        )
        .bind(child_run_id.as_slice())
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected();
        assert_eq!(
            changed, 1,
            "the real direct scheduler should advance the sealed child to running"
        );

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            super::lease::retry_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                first.token,
                first.generation,
                || 119,
            )
            .await
            .unwrap(),
            first.receipt
        );
        assert!(matches!(
            super::lease::retry_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                first.token,
                first.generation,
                || 120,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::ack_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                first.token,
                first.generation,
                || 120,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        let ClaimOutcome::Claimed(second) = super::lease::claim_single_child_delivery_in(
            &mut transaction,
            &identity.account_id,
            &identity.env_id,
            terminal.payload().source.run_id,
            child.generated_index,
            || first.lease_until_ms,
            20,
        )
        .await
        .unwrap() else {
            panic!("expired child event lease should be reclaimed");
        };
        assert_eq!(second.generation, 2);
        assert_eq!(second.lease_until_ms, 140);
        assert_ne!(first.token, second.token);
        assert!(matches!(
            super::lease::retry_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                first.token,
                first.generation,
                || 121,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::ack_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                first.token,
                first.generation,
                || 121,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();

        sqlx::query("INSERT INTO function_finishes(run_id,status) VALUES($1,'Completed')")
            .bind(child_run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        let changed = sqlx::query(
            "UPDATE native_run_status SET status='completed'
             WHERE run_id=$1 AND status='running'",
        )
        .bind(child_run_id.as_slice())
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected();
        assert_eq!(
            changed, 1,
            "sealed child should advance from running to completed"
        );

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            super::lease::retry_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                second.token,
                second.generation,
                || 139,
            )
            .await
            .unwrap(),
            second.receipt
        );
        assert_eq!(
            super::lease::ack_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                second.token,
                second.generation,
                || 139,
            )
            .await
            .unwrap(),
            AckOutcome::Acknowledged
        );
        transaction.commit().await.unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            super::lease::ack_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                second.token,
                second.generation,
                || 200,
            )
            .await
            .unwrap(),
            AckOutcome::AlreadyAcknowledged,
            "a retry after a lost ack response should observe the committed ack"
        );
        assert!(matches!(
            super::lease::claim_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                child.generated_index,
                || 200,
                20,
            )
            .await
            .unwrap(),
            ClaimOutcome::Acknowledged { generation: 2 }
        ));
        transaction.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_generated_single_child_event_lease_authenticates_family_tenant_and_tamper_before_writes()
     {
        let (pool, terminal, parent, child) = sealed_single_child_lease_fixture().await;
        let identity = parent.identity();
        let generated_index = child.generated_index;
        let wrong_account_id = Uuid::new_v4().to_string();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            super::lease::claim_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                generated_index,
                || 100,
                20,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::claim_multiple_children_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                generated_index,
                || 100,
                20,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        let wrong_family_token = Uuid::new_v4();
        assert!(matches!(
            super::lease::retry_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                generated_index,
                wrong_family_token,
                1,
                || 100,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::ack_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                generated_index,
                wrong_family_token,
                1,
                || 100,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::retry_multiple_children_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                generated_index,
                wrong_family_token,
                1,
                || 100,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::ack_multiple_children_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                generated_index,
                wrong_family_token,
                1,
                || 100,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::claim_single_child_delivery_in(
                &mut transaction,
                &wrong_account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                generated_index,
                || 100,
                20,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            0,
            "wrong family and tenant must not create lease state"
        );

        sqlx::query("ALTER TABLE native_outbox DISABLE TRIGGER native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET prepared_sha256=$1 WHERE id=$2")
            .bind("0".repeat(64))
            .bind(child.source_outbox_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE native_outbox ENABLE TRIGGER native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            super::lease::claim_single_child_delivery_in(
                &mut transaction,
                &identity.account_id,
                &identity.env_id,
                terminal.payload().source.run_id,
                generated_index,
                || 100,
                20,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        transaction.commit().await.unwrap();
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            0,
            "tampered seal must fail before lease state is inserted"
        );
    }

    #[tokio::test]
    async fn postgres_generated_single_child_event_lease_claims_skipped_event_index() {
        use super::lease::ClaimOutcome;

        let (pool, terminal, parent) = fixture().await;
        let generated = terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(generated.len(), 2);
        add_valid_unrelated_registrations(&pool, &parent).await;
        let first_event_name = ProjectionEventV1::from_json(&generated[0].delivery_event_json)
            .unwrap()
            .name;
        add_matching_registration(&pool, &parent, &first_event_name, "skipped-event-lease").await;
        super::lease::migrate(&pool).await.unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_single_generated_child_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        let receipt = generated_single_child_delivery_receipt_for_test_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            1,
        )
        .await
        .unwrap();
        assert_eq!(receipt.event_external_id, generated[1].external_id);
        let ClaimOutcome::Claimed(lease) = super::lease::claim_single_child_delivery_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            1,
            || 100,
            20,
        )
        .await
        .unwrap() else {
            panic!("skipped generated index should still have its event receipt lease");
        };
        assert_eq!(lease.receipt, receipt);
        transaction.commit().await.unwrap();
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            1
        );
    }

    #[tokio::test]
    async fn postgres_generated_multiple_children_event_lease_delivers_all_deduplicated_events_without_child_effects()
     {
        use super::lease::{AckOutcome, ClaimOutcome};

        let (pool, terminal, parent) = fixture().await;
        let generated = terminal
            .payload()
            .all_generated_events()
            .collect::<Vec<_>>();
        assert_eq!(generated.len(), 2);
        add_valid_unrelated_registrations(&pool, &parent).await;
        let names = generated_event_names(&terminal);
        let function_id =
            add_matching_registration_for_events(&pool, &parent, &names, "lease-all-dedup").await;
        for event in &generated {
            insert_live_reservation(
                &pool,
                &parent,
                &function_id,
                &event.external_id,
                terminal.payload().finished_at_ms,
            )
            .await;
        }
        super::lease::migrate(&pool).await.unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
            .await
            .unwrap();
        let evidence_bytes: Vec<u8> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=$1")
                .bind(terminal.payload().source.run_id.as_slice())
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        let evidence: GeneratedMultipleChildrenEvidenceV2 =
            serde_json::from_slice(&evidence_bytes).unwrap();
        assert!(evidence.children.is_empty());
        assert_eq!(
            evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "deduplicated")
                .count(),
            generated.len()
        );
        assert_eq!(
            evidence
                .decisions
                .iter()
                .filter(|decision| decision.disposition == "scheduled_child")
                .count(),
            0
        );
        assert!(matches!(
            super::lease::claim_single_child_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                || 100,
                20,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            0,
            "wrong-family access must not create lease state"
        );

        let ClaimOutcome::Claimed(first) = super::lease::claim_multiple_children_delivery_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            0,
            || 100,
            20,
        )
        .await
        .unwrap() else {
            panic!("deduplicated event still has an authenticated delivery receipt");
        };
        assert_eq!(first.receipt.event_external_id, generated[0].external_id);
        assert_eq!(first.generation, 1);
        assert_eq!(first.lease_until_ms, 120);
        let ClaimOutcome::Claimed(other) = super::lease::claim_multiple_children_delivery_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            1,
            || 200,
            20,
        )
        .await
        .unwrap() else {
            panic!("second deduplicated event should have an independent lease");
        };
        assert_eq!(other.receipt.event_external_id, generated[1].external_id);
        assert_eq!(other.generation, 1);
        transaction.commit().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(matches!(
            super::lease::claim_single_child_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                || 110,
                20,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::retry_single_child_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || 110,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert!(matches!(
            super::lease::ack_single_child_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || 110,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert_eq!(
            super::lease::retry_multiple_children_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || 119,
            )
            .await
            .unwrap(),
            first.receipt,
            "matching multiple-child retry should still observe the live lease"
        );
        transaction.commit().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        let ClaimOutcome::Claimed(reclaimed) = super::lease::claim_multiple_children_delivery_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            0,
            || first.lease_until_ms,
            20,
        )
        .await
        .unwrap() else {
            panic!("expired multiple-child event lease should be reclaimed");
        };
        assert_eq!(reclaimed.generation, first.generation + 1);
        assert_eq!(reclaimed.lease_until_ms, first.lease_until_ms + 20);
        assert_ne!(reclaimed.token, first.token);
        assert!(matches!(
            super::lease::ack_multiple_children_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                first.token,
                first.generation,
                || first.lease_until_ms + 1,
            )
            .await,
            Err(PostgresTerminalError::Conflict)
        ));
        assert_eq!(
            super::lease::retry_multiple_children_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                reclaimed.token,
                reclaimed.generation,
                || first.lease_until_ms + 1,
            )
            .await
            .unwrap(),
            reclaimed.receipt
        );
        assert_eq!(
            super::lease::ack_multiple_children_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                reclaimed.token,
                reclaimed.generation,
                || first.lease_until_ms + 1,
            )
            .await
            .unwrap(),
            AckOutcome::Acknowledged
        );
        transaction.commit().await.unwrap();
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert_eq!(
            super::lease::ack_multiple_children_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                reclaimed.token,
                reclaimed.generation,
                || 200,
            )
            .await
            .unwrap(),
            AckOutcome::AlreadyAcknowledged,
            "a retry after a lost ack response should observe the committed ack"
        );
        assert!(matches!(
            super::lease::claim_multiple_children_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                0,
                || 200,
                20,
            )
            .await
            .unwrap(),
            ClaimOutcome::Acknowledged { generation: 2 }
        ));
        transaction.commit().await.unwrap();
        drop(connection);

        let child_links: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM native_terminal_links
             WHERE receipt_run_id=$1 AND role LIKE 'child:%'",
        )
        .bind(terminal.payload().source.run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_links, 0);
        for event in &generated {
            let event_id = Ulid::from_string(&event.internal_id).unwrap().to_bytes();
            let scheduled_runs: i64 =
                sqlx::query_scalar("SELECT count(*)::bigint FROM function_runs WHERE event_id=$1")
                    .bind(event_id.as_slice())
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                scheduled_runs, 0,
                "dedupe receipt must not schedule a child run"
            );
        }
        assert_eq!(
            lease_row_count(&pool, terminal.payload().source.run_id).await,
            2
        );
    }
}
