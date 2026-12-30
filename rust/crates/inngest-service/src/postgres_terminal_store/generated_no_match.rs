//! Test-only PostgreSQL generated terminal projection for complete no-match sets.
//!
//! This path exercises the PG seal and replay contract while production still
//! rejects generated-event fanout until all consumers share a runtime writer.

use super::*;
use crate::postgres_event_delivery::{
    EnqueueOutcome, GeneratedEventDeliveryError, GeneratedEventDeliveryReceipt,
    PostgresGeneratedEventDeliveryRepository,
};
use native_step_state::terminal::ProjectionEventV1;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Row, postgres::PgRow};

const SAVEPOINT: &str = "native_no_match_generated_terminal_v1";
const MAX_INVENTORY_BYTES: i64 = crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64;
const MAX_INVENTORY_COUNT: i64 = MAX_INVENTORY_BYTES / 128;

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
        let confirmed =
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

async fn verify_generated_replay(
    connection: &mut PgConnection,
    terminal: &TerminalPayload,
    parent: &RetainedParent,
    pauses: &[CancelPauseEvidence],
    run_status: &str,
    row: PgRow,
) -> Result<PostgresConfirmedTerminal, PostgresTerminalError> {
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
    Ok(PostgresConfirmedTerminal {
        terminal: terminal.clone(),
        receipt_id,
        binding,
        replayed: true,
    })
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
    use sqlx::Acquire;
    use std::env;
    use uuid::Uuid;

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

    async fn add_valid_unrelated_registrations(pool: &PgPool, parent: &ScheduleSource) {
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
}
