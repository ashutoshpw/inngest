//! Test-only V2 batch decision sidecar for the inactive terminal matcher.
//!
//! This module writes only inside the matcher's savepoint. The compact V32
//! evidence row is still inserted by the parent matcher after all batch and
//! generated-event links have been recorded.

use super::*;
use crate::internal_source::{BatchScheduleReceipt, MatchDisposition, Outbox};
use native_step_state::{
    operation::SourceAuthority,
    schedule::{ScheduleEvent, ScheduleSource, VersionedScheduleSource},
    terminal::{
        InternalBatchMemberVersioned, InternalScheduleBatchVersionedV4, TerminalBinding,
        TerminalPayloadView, TerminalProvenanceV2, TerminalProvenanceWire,
    },
};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};

pub(crate) enum BatchDecision {
    /// `append` said the event should use the existing single-child fallback.
    Unbatched,
    Disposition(Box<MatchDisposition>),
}

pub(crate) struct AppendAndScheduleContext<'a> {
    pub(crate) connection: &'a mut SqliteConnection,
    pub(crate) terminal: &'a TerminalPayloadView,
    pub(crate) parent: &'a VersionedScheduleSource,
    pub(crate) parent_outbox_id: i64,
    pub(crate) generated: &'a native_step_state::terminal::TerminalGeneratedEventView,
    pub(crate) event_map: &'a Value,
    pub(crate) event_rowid: i64,
    pub(crate) function_id: &'a str,
    pub(crate) schedule: &'a crate::intake::FunctionSchedule,
    pub(crate) now_ms: i64,
}

pub(crate) async fn append_and_schedule(
    context: AppendAndScheduleContext<'_>,
) -> Result<BatchDecision, crate::operation_store::StoreError> {
    let AppendAndScheduleContext {
        connection,
        terminal,
        parent,
        parent_outbox_id,
        generated,
        event_map,
        event_rowid,
        function_id,
        schedule,
        now_ms,
    } = context;
    use crate::operation_store::StoreError;

    let Some(batch) = schedule.batch.as_ref() else {
        return Ok(BatchDecision::Unbatched);
    };
    let internal_id =
        crate::run_status::ulid_bytes(&generated.internal_id).ok_or(StoreError::InvalidSource)?;
    let member = InternalBatchMemberVersioned {
        event_json: Some(generated.delivery_event_json.clone()),
        provenance: Some(TerminalProvenanceWire::V2(TerminalProvenanceV2 {
            v: 2,
            parent_run_id: crate::intake::ulid_string(&terminal.source().run_id),
            parent_outbox_id,
            parent_source_sha256: terminal.source().source_sha256.clone(),
            parent_schedule_sha256: terminal.source().schedule_sha256.clone(),
            terminal_sha256: terminal.digest().to_owned(),
            status: terminal.status(),
            generated_index: generated.generated_index,
            event_rowid,
            external_event_id: generated.external_id.clone(),
            internal_event_id: generated.internal_id.clone(),
        })),
    };

    let appended = crate::batch::append_with_member_versioned(
        connection,
        function_id,
        batch,
        event_map,
        &internal_id,
        now_ms,
        Some(&member),
    )
    .await?;
    match appended {
        crate::batch::AppendedWithMember::Unbatched => Ok(BatchDecision::Unbatched),
        crate::batch::AppendedWithMember::Held { batch_id } => Ok(BatchDecision::Disposition(
            Box::new(MatchDisposition::BatchHeld { batch_id }),
        )),
        crate::batch::AppendedWithMember::Started {
            started,
            incoming_item_started,
            held_batch_id,
        } => {
            let current_count = started
                .items
                .iter()
                .filter(|item| item.internal_id == internal_id)
                .count();
            if current_count != usize::from(incoming_item_started)
                || (incoming_item_started && held_batch_id.is_some())
                || (!incoming_item_started
                    && held_batch_id
                        .as_deref()
                        .is_none_or(|held_id| held_id == started.id))
            {
                return Err(StoreError::InvalidSource);
            }
            let started_batch_id = started.id.clone();
            let started_for_receipt = started.clone();
            let scheduled = crate::intake::schedule_started_batch_with_receipt_versioned(
                connection,
                function_id,
                started,
                now_ms,
            )
            .await
            .map_err(|_| StoreError::InvariantConflict)?;
            let parent_identity = parent.identity();
            let receipt = match scheduled {
                Some(scheduled) => Some(
                    schedule_receipt(ScheduleReceiptContext {
                        connection,
                        function_id,
                        expected_function_version: u32::try_from(schedule.function_version)
                            .map_err(|_| StoreError::InvalidSource)?,
                        expected_batch_id: &started_batch_id,
                        started: &started_for_receipt,
                        overflow_held_batch_id: (!incoming_item_started)
                            .then_some(held_batch_id.as_deref())
                            .flatten(),
                        expected_account_id: &parent_identity.account_id,
                        expected_workspace_id: &parent_identity.env_id,
                        scheduled,
                    })
                    .await?,
                ),
                None => None,
            };

            if let Some(receipt) = &receipt {
                link_batch_schedule_receipt_v2(
                    connection,
                    &terminal.source().run_id,
                    generated.generated_index,
                    function_id,
                    receipt,
                )
                .await?;
                link_deferred_batch_spans_for_matcher(
                    connection,
                    &receipt.source_payload,
                    terminal,
                    parent,
                    &crate::intake::ulid_string(&receipt.run_association.run_id),
                )
                .await?;
            }

            if incoming_item_started {
                match receipt {
                    Some(scheduled) => Ok(BatchDecision::Disposition(Box::new(
                        MatchDisposition::BatchScheduled {
                            scheduled: Box::new(scheduled),
                        },
                    ))),
                    None => Ok(BatchDecision::Disposition(Box::new(
                        MatchDisposition::Skipped {
                            reason: "batch_schedule_skipped".into(),
                        },
                    ))),
                }
            } else {
                let held_batch_id = held_batch_id.ok_or(StoreError::InvalidSource)?;
                if receipt
                    .as_ref()
                    .is_some_and(|scheduled| scheduled.batch_id == held_batch_id)
                {
                    return Err(StoreError::InvalidSource);
                }
                Ok(BatchDecision::Disposition(Box::new(
                    MatchDisposition::BatchStartedAndHeld {
                        held_batch_id,
                        scheduled: receipt.map(Box::new),
                    },
                )))
            }
        }
    }
}

struct ScheduleReceiptContext<'a> {
    connection: &'a mut SqliteConnection,
    function_id: &'a str,
    expected_function_version: u32,
    expected_batch_id: &'a str,
    started: &'a crate::batch::Started<InternalBatchMemberVersioned>,
    overflow_held_batch_id: Option<&'a str>,
    expected_account_id: &'a str,
    expected_workspace_id: &'a str,
    scheduled: crate::intake::ScheduledRun,
}

async fn schedule_receipt(
    context: ScheduleReceiptContext<'_>,
) -> Result<BatchScheduleReceipt, crate::operation_store::StoreError> {
    let ScheduleReceiptContext {
        connection,
        function_id,
        expected_function_version,
        expected_batch_id,
        started,
        overflow_held_batch_id,
        expected_account_id,
        expected_workspace_id,
        scheduled,
    } = context;
    use crate::operation_store::StoreError;

    let versioned = VersionedScheduleSource::from_bytes(scheduled.source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    if versioned
        .to_bytes()
        .map_err(|_| StoreError::InvalidSource)?
        .as_slice()
        != scheduled.source_payload.as_bytes()
        || versioned.identity().run_id != scheduled.run_id
        || versioned.identity().function_id != function_id
        || versioned.internal_event_id() != crate::intake::ulid_string(&scheduled.event_internal_id)
    {
        return Err(StoreError::InvalidSource);
    }

    let typed = InternalScheduleBatchVersionedV4::from_bytes(
        scheduled.source_payload.as_bytes(),
        &digest(scheduled.source_payload.as_bytes()),
    );
    if let Ok(source) = typed {
        let batch = source
            .schedule
            .batch
            .as_ref()
            .ok_or(StoreError::InvalidSource)?;
        if source.v != 4
            || batch.id != expected_batch_id
            || source.schedule.function.version != expected_function_version
            || !source_matches_started(&source, started)?
        {
            return Err(StoreError::InvalidSource);
        }
    } else {
        // V1 is valid only for the public-only old batch taken by a generated
        // member that overflowed into a distinct, still-open held batch.
        let held_batch_id = overflow_held_batch_id.ok_or(StoreError::InvalidSource)?;
        if held_batch_id == expected_batch_id {
            return Err(StoreError::InvalidSource);
        }
        let ScheduleSource::PublicV1(source) =
            ScheduleSource::from_bytes(scheduled.source_payload.as_bytes())
                .map_err(|_| StoreError::InvalidSource)?
        else {
            return Err(StoreError::InvalidSource);
        };
        if source
            .to_bytes()
            .map_err(|_| StoreError::InvalidSource)?
            .as_slice()
            != scheduled.source_payload.as_bytes()
            || source.batch.as_ref().map(|batch| batch.id.as_str()) != Some(expected_batch_id)
            || source.function.version != expected_function_version
            || !public_source_matches_started(&source, started)?
        {
            return Err(StoreError::InvalidSource);
        }
    }
    if versioned.identity().run_id != scheduled.run_id
        || versioned.identity().function_id != function_id
        || versioned.function().version != expected_function_version
        || versioned.internal_event_id()
            != crate::intake::ulid_string(
                &started
                    .items
                    .first()
                    .ok_or(StoreError::InvalidSource)?
                    .internal_id,
            )
        || versioned.identity().account_id != expected_account_id
        || versioned.identity().env_id != expected_workspace_id
    {
        return Err(StoreError::InvalidSource);
    }

    let run_id =
        crate::run_status::ulid_bytes(&scheduled.run_id).ok_or(StoreError::InvalidSource)?;
    let row = sqlx::query(
        "SELECT id,account_id,workspace_id,dedupe_key,kind,payload,
                prepared_payload,prepared_sha256
         FROM native_outbox WHERE dedupe_key=? AND kind='schedule_run' LIMIT 2",
    )
    .bind(format!("schedule:{}", scheduled.run_id))
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(StoreError::InvalidSource)?;
    let outbox = Outbox {
        id: row.try_get("id")?,
        account_id: row.try_get("account_id")?,
        workspace_id: row.try_get("workspace_id")?,
        dedupe_key: row.try_get("dedupe_key")?,
        kind: row.try_get("kind")?,
        payload: row.try_get("payload")?,
    };
    let prepared_payload: Option<String> = row.try_get("prepared_payload")?;
    let prepared_sha256: Option<String> = row.try_get("prepared_sha256")?;
    if outbox.id <= 0
        || outbox.payload != scheduled.source_payload
        || outbox.account_id != versioned.identity().account_id
        || outbox.workspace_id != versioned.identity().env_id
        || outbox.account_id != expected_account_id
        || outbox.workspace_id != expected_workspace_id
        || outbox.dedupe_key != format!("schedule:{}", scheduled.run_id)
        || outbox.kind != "schedule_run"
    {
        return Err(StoreError::InvalidSource);
    }
    let (Some(prepared_payload), Some(prepared_sha256)) = (prepared_payload, prepared_sha256)
    else {
        return Err(StoreError::InvalidSource);
    };
    let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared_payload.as_bytes(),
        &prepared_sha256,
    )
    .map_err(|_| StoreError::InvalidSource)?;
    let queue_item: native_step_state::queue_item::QueueItem =
        serde_json::from_str(witness.queue_item()).map_err(|_| StoreError::InvalidSource)?;
    let logical_key = format!(
        "{}-{}",
        native_step_state::queue_item::hash_id(function_id),
        native_step_state::queue_item::hash_id(expected_batch_id),
    );
    let expected_item_id =
        native_step_state::queue_item::hash_id(&format!("{function_id}:{logical_key}"));
    if witness.as_bytes() != prepared_payload.as_bytes()
        || witness.source_digest() != digest(scheduled.source_payload.as_bytes())
        || witness.run_id() != versioned.identity().run_id
        || witness.item_id() != expected_item_id
        || queue_item.data.identifier.event_ids != versioned.internal_event_ids()
    {
        return Err(StoreError::InvalidSource);
    }
    let run_association = super::run_snapshot(connection, &run_id).await?;
    let first = started.items.first().ok_or(StoreError::InvalidSource)?;
    if run_association.run_id != run_id
        || run_association.function_id != function_id
        || run_association.function_version != i64::from(expected_function_version)
        || run_association.workspace_id != expected_workspace_id
        || run_association.batch_id
            != Some(
                crate::run_status::ulid_bytes(expected_batch_id)
                    .ok_or(StoreError::InvalidSource)?,
            )
        || run_association.event_id != first.internal_id
        || scheduled.event_internal_id != first.internal_id
    {
        return Err(StoreError::InvalidSource);
    }
    Ok(BatchScheduleReceipt {
        batch_id: expected_batch_id.to_owned(),
        run_association: Box::new(run_association),
        internal_event_id: scheduled.event_internal_id,
        outbox,
        source_sha256: digest(scheduled.source_payload.as_bytes()),
        source_payload: scheduled.source_payload,
    })
}

fn public_source_matches_started(
    source: &native_step_state::schedule::ScheduleSourceV1,
    started: &crate::batch::Started<InternalBatchMemberVersioned>,
) -> Result<bool, crate::operation_store::StoreError> {
    if source.v != 1
        || source.batch.as_ref().map(|batch| batch.id.as_str()) != Some(started.id.as_str())
    {
        return Ok(false);
    }
    let batch = source
        .batch
        .as_ref()
        .ok_or(crate::operation_store::StoreError::InvalidSource)?;
    if batch.events.len() + 1 != started.items.len() {
        return Ok(false);
    }
    for (index, item) in started.items.iter().enumerate() {
        if item.internal_member.is_some() {
            return Ok(false);
        }
        let expected_id = crate::intake::ulid_string(&item.internal_id);
        let event = if index == 0 {
            if source.internal_event_id != expected_id {
                return Ok(false);
            }
            &source.event
        } else {
            let rest = &batch.events[index - 1];
            if rest.internal_event_id != expected_id {
                return Ok(false);
            }
            &rest.event
        };
        let expected_event: ScheduleEvent = serde_json::from_value(item.event.clone())
            .map_err(|_| crate::operation_store::StoreError::InvalidSource)?;
        if event != &expected_event {
            return Ok(false);
        }
    }
    Ok(true)
}

fn source_matches_started(
    source: &InternalScheduleBatchVersionedV4,
    started: &crate::batch::Started<InternalBatchMemberVersioned>,
) -> Result<bool, crate::operation_store::StoreError> {
    if source.members.len() != started.items.len() {
        return Ok(false);
    }
    let batch = source
        .schedule
        .batch
        .as_ref()
        .ok_or(crate::operation_store::StoreError::InvalidSource)?;
    if batch.events.len() + 1 != started.items.len() {
        return Ok(false);
    }
    for (index, item) in started.items.iter().enumerate() {
        let expected_id = crate::intake::ulid_string(&item.internal_id);
        let event = if index == 0 {
            &source.schedule.event
        } else {
            let rest = &batch.events[index - 1];
            if rest.internal_event_id != expected_id {
                return Ok(false);
            }
            &rest.event
        };
        let expected_event: ScheduleEvent = serde_json::from_value(item.event.clone())
            .map_err(|_| crate::operation_store::StoreError::InvalidSource)?;
        if event != &expected_event {
            return Ok(false);
        }
        let expected_member =
            item.internal_member
                .clone()
                .unwrap_or(InternalBatchMemberVersioned {
                    event_json: None,
                    provenance: None,
                });
        if serde_json::to_value(&source.members[index])
            .map_err(|_| crate::operation_store::StoreError::InvalidSource)?
            != serde_json::to_value(expected_member)
                .map_err(|_| crate::operation_store::StoreError::InvalidSource)?
        {
            return Ok(false);
        }
    }
    Ok(source.schedule.internal_event_id
        == crate::intake::ulid_string(&started.items[0].internal_id))
}

async fn link_batch_schedule_receipt_v2(
    connection: &mut SqliteConnection,
    parent_run: &[u8; 16],
    generated_index: u16,
    function_id: &str,
    receipt: &BatchScheduleReceipt,
) -> Result<(), crate::operation_store::StoreError> {
    let role = format!("child:{generated_index}:{function_id}");
    let run_id = receipt.run_association.run_id;
    super::link(
        connection,
        parent_run,
        "run",
        &role,
        Some(receipt.run_association.rowid),
        Some(&run_id),
    )
    .await?;
    super::link(
        connection,
        parent_run,
        "source",
        &role,
        Some(receipt.outbox.id),
        None,
    )
    .await?;
    super::link(connection, parent_run, "status", &role, None, Some(&run_id)).await?;
    Ok(())
}

async fn link_deferred_batch_spans_for_matcher(
    connection: &mut SqliteConnection,
    source_payload: &str,
    terminal: &TerminalPayloadView,
    current_parent: &VersionedScheduleSource,
    child_run_id: &str,
) -> Result<(), crate::operation_store::StoreError> {
    let source = InternalScheduleBatchVersionedV4::from_bytes(
        source_payload.as_bytes(),
        &digest(source_payload.as_bytes()),
    );
    let Ok(source) = source else {
        let wire: Value = serde_json::from_slice(source_payload.as_bytes())
            .map_err(|_| crate::operation_store::StoreError::InvalidSource)?;
        return if wire.get("v").and_then(Value::as_u64) == Some(1)
            && VersionedScheduleSource::from_bytes(source_payload.as_bytes()).is_ok()
        {
            Ok(())
        } else {
            Err(crate::operation_store::StoreError::UnsupportedSource)
        };
    };
    link_versioned_batch_deferred_spans(
        connection,
        &source,
        Some((terminal, current_parent)),
        child_run_id,
    )
    .await
}

/// Called by the inactive timeout seam after `take()` removed the batch rows.
/// A malformed or unavailable terminal parent aborts the same SQL transaction,
/// restoring the batch instead of scheduling without its deferred span links.
pub(crate) async fn link_deferred_spans_after_take(
    connection: &mut SqliteConnection,
    source_payload: &str,
    child_run_id: &str,
) -> Result<(), crate::operation_store::StoreError> {
    let source = InternalScheduleBatchVersionedV4::from_bytes(
        source_payload.as_bytes(),
        &digest(source_payload.as_bytes()),
    );
    let Ok(source) = source else {
        // Public V1 batch sources have no deferred internal-member links.
        return if ScheduleSource::from_bytes(source_payload.as_bytes()).is_ok() {
            Ok(())
        } else {
            Err(crate::operation_store::StoreError::UnsupportedSource)
        };
    };
    link_versioned_batch_deferred_spans(connection, &source, None, child_run_id).await
}

async fn link_versioned_batch_deferred_spans(
    connection: &mut SqliteConnection,
    source: &InternalScheduleBatchVersionedV4,
    current: Option<(&TerminalPayloadView, &VersionedScheduleSource)>,
    child_run_id: &str,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let batch = source
        .schedule
        .batch
        .as_ref()
        .ok_or(StoreError::InvalidSource)?;
    if batch.events.len() + 1 != source.members.len() {
        return Err(StoreError::InvalidSource);
    }
    for (index, member) in source.members.iter().enumerate() {
        let (Some(event_json), Some(provenance)) = (&member.event_json, &member.provenance) else {
            if member.event_json.is_some() || member.provenance.is_some() {
                return Err(StoreError::InvalidSource);
            }
            continue;
        };
        let event = crate::internal_source::terminal_event(event_json)?;
        let (identity, function_slug) = match provenance {
            TerminalProvenanceWire::V1(provenance) => {
                let parent = match current {
                    Some((_, current_parent))
                        if current_parent.identity().run_id == provenance.parent_run_id =>
                    {
                        current_parent.clone()
                    }
                    _ => load_parent_source_v1(connection, provenance).await?,
                };
                (parent.identity().clone(), parent.function().slug.clone())
            }
            TerminalProvenanceWire::V2(provenance) => {
                let parent = match current {
                    Some((terminal, current_parent))
                        if crate::intake::ulid_string(&terminal.source().run_id)
                            == provenance.parent_run_id =>
                    {
                        verify_current_v2_member(
                            connection,
                            terminal,
                            current_parent,
                            provenance,
                            &event,
                            event_json,
                        )
                        .await?;
                        current_parent.clone()
                    }
                    _ => {
                        load_parent_source_v2(
                            connection,
                            provenance,
                            &source.schedule.identity.function_id,
                        )
                        .await?
                    }
                };
                (parent.identity().clone(), parent.function().slug.clone())
            }
        };
        if index > 0 && batch.events[index - 1].event.id != event.id {
            return Err(StoreError::InvalidSource);
        }
        if index == 0 && source.schedule.event.id != event.id {
            return Err(StoreError::InvalidSource);
        }
        let Some(link) = deferred_parent_link_from_parts(&event, &identity, &function_slug)? else {
            continue;
        };
        link_deferred_child_span_from_identity(
            connection,
            &identity,
            &link,
            &event.id,
            child_run_id,
        )
        .await?;
    }
    Ok(())
}

async fn verify_current_v2_member(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    current_parent: &VersionedScheduleSource,
    provenance: &TerminalProvenanceV2,
    event: &ScheduleEvent,
    event_json: &str,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let generated = terminal
        .generated_at(provenance.generated_index)
        .map_err(|_| StoreError::InvalidSource)?
        .ok_or(StoreError::InvalidSource)?;
    let internal =
        crate::run_status::ulid_bytes(&generated.internal_id).ok_or(StoreError::InvalidSource)?;
    let row = super::event_snapshot(connection, &internal).await?;
    let parent_outbox_id = match terminal.source().authority {
        SourceAuthority::Schedule { outbox_id } => outbox_id,
        _ => return Err(StoreError::InvalidSource),
    };
    if current_parent.identity().run_id != crate::intake::ulid_string(&terminal.source().run_id)
        || provenance.v != 2
        || provenance.parent_run_id != current_parent.identity().run_id
        || provenance.parent_outbox_id != parent_outbox_id
        || provenance.parent_source_sha256 != terminal.source().source_sha256
        || provenance.parent_schedule_sha256 != terminal.source().schedule_sha256
        || provenance.terminal_sha256 != terminal.digest()
        || provenance.status != terminal.status()
        || provenance.event_rowid != row.rowid
        || provenance.generated_index != generated.generated_index
        || provenance.external_event_id != generated.external_id
        || provenance.internal_event_id != generated.internal_id
        || event.id != generated.external_id
        || event_json != generated.delivery_event_json
    {
        return Err(StoreError::InvalidSource);
    }
    Ok(())
}

async fn load_parent_source_v1(
    connection: &mut SqliteConnection,
    provenance: &native_step_state::terminal::TerminalProvenanceV1,
) -> Result<VersionedScheduleSource, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let parent_run = crate::run_status::ulid_bytes(&provenance.parent_run_id)
        .ok_or(StoreError::InvalidSource)?;
    let row = sqlx::query(
        "SELECT f.payload,a.sealed,a.legacy_unknown FROM native_finalizations f
         JOIN native_terminal_anchors a ON a.run_id IS f.run_id AND a.receipt_rowid=f.rowid
         WHERE f.run_id=? LIMIT 2",
    )
    .bind(parent_run.as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(StoreError::InvalidSource)?;
    if row.try_get::<i64, _>("sealed")? != 1 || row.try_get::<i64, _>("legacy_unknown")? != 0 {
        return Err(StoreError::InvalidSource);
    }
    let payload: String = row.try_get("payload")?;
    let value: Value = serde_json::from_str(&payload).map_err(|_| StoreError::InvalidSource)?;
    let source_payload = value
        .pointer("/source/source_payload")
        .and_then(Value::as_str)
        .ok_or(StoreError::InvalidSource)?;
    if value
        .pointer("/source/source_sha256")
        .and_then(Value::as_str)
        != Some(provenance.parent_source_sha256.as_str())
        || value
            .pointer("/source/schedule_sha256")
            .and_then(Value::as_str)
            != Some(provenance.parent_schedule_sha256.as_str())
        || digest(payload.as_bytes()) != provenance.terminal_sha256
    {
        return Err(StoreError::InvalidSource);
    }
    let parent = VersionedScheduleSource::from_bytes(source_payload.as_bytes())
        .map_err(|_| StoreError::UnsupportedSource)?;
    if parent
        .to_bytes()
        .map_err(|_| StoreError::InvalidSource)?
        .as_slice()
        != source_payload.as_bytes()
        || parent.identity().run_id != provenance.parent_run_id
    {
        return Err(StoreError::InvalidSource);
    }
    Ok(parent)
}

async fn load_parent_source_v2(
    connection: &mut SqliteConnection,
    provenance: &TerminalProvenanceV2,
    function_id: &str,
) -> Result<VersionedScheduleSource, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let parent_run = crate::run_status::ulid_bytes(&provenance.parent_run_id)
        .ok_or(StoreError::InvalidSource)?;
    let row = sqlx::query(
        "SELECT f.payload,a.sealed,a.legacy_unknown FROM native_finalizations f
         JOIN native_terminal_anchors a ON a.run_id IS f.run_id AND a.receipt_rowid=f.rowid
         WHERE f.run_id=? LIMIT 2",
    )
    .bind(parent_run.as_slice())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(StoreError::InvalidSource)?;
    if row.try_get::<i64, _>("sealed")? != 1 || row.try_get::<i64, _>("legacy_unknown")? != 0 {
        return Err(StoreError::InvalidSource);
    }
    let payload: String = row.try_get("payload")?;
    if digest(payload.as_bytes()) != provenance.terminal_sha256 {
        return Err(StoreError::InvalidSource);
    }
    let parent_view = terminal_view_from_retained_payload(&payload)?;
    let receipt =
        crate::compact_terminal_evidence::validate_v32_compact_receipt_in(connection, &parent_view)
            .await?;
    crate::compact_terminal_evidence::verify_v32_selected_match_provenance(
        &parent_view,
        &receipt,
        provenance.generated_index,
        function_id,
        &TerminalProvenanceWire::V2(provenance.clone()),
    )?;
    VersionedScheduleSource::from_bytes(parent_view.source().source_payload.as_bytes())
        .map_err(|_| StoreError::UnsupportedSource)
}

fn terminal_view_from_retained_payload(
    payload: &str,
) -> Result<TerminalPayloadView, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let value: Value = serde_json::from_str(payload).map_err(|_| StoreError::InvalidSource)?;
    let source: native_step_state::operation::SourceFacts = serde_json::from_value(
        value
            .get("source")
            .cloned()
            .ok_or(StoreError::InvalidSource)?,
    )
    .map_err(|_| StoreError::InvalidSource)?;
    let metadata_identifier = value
        .get("metadata_identifier")
        .and_then(Value::as_str)
        .ok_or(StoreError::InvalidSource)?;
    let binding = TerminalBinding::from_data(source, metadata_identifier.to_owned())
        .map_err(|_| StoreError::InvalidSource)?;
    TerminalPayloadView::from_bytes(payload.as_bytes(), &digest(payload.as_bytes()), &binding)
        .map_err(|_| StoreError::InvalidSource)
}

fn deferred_parent_link_from_parts(
    event: &ScheduleEvent,
    identity: &native_step_state::RunIdentity,
    parent_fn_slug: &str,
) -> Result<Option<super::DeferredParentLink>, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    if event.name != "inngest/deferred.schedule" {
        return Ok(None);
    }
    let raw = event
        .data
        .get("_inngest")
        .cloned()
        .ok_or(StoreError::InvalidSource)?;
    let metadata: super::DeferredScheduleMetadata =
        serde_json::from_value(raw).map_err(|_| StoreError::InvalidSource)?;
    let trace_id = crate::run_trace::trace_id(&identity.run_id);
    let root_span_id = crate::run_trace::root_span_id(&identity.run_id);
    let span_id = metadata
        .parent_defer_span
        .dsid
        .as_deref()
        .ok_or(StoreError::InvalidSource)?;
    if metadata.fn_slug.is_empty()
        || metadata.fn_slug.len() > 1024
        || metadata.parent_app_id != identity.app_id
        || metadata.parent_fn_id != identity.function_id
        || metadata.parent_fn_slug != parent_fn_slug
        || metadata.parent_run_id != identity.run_id
        || span_id.len() != 16
        || !span_id.bytes().all(|byte| byte.is_ascii_hexdigit())
        || metadata.parent_defer_span.tp != format!("00-{trace_id}-{span_id}-00")
        || metadata.parent_defer_span.dstp.as_deref()
            != Some(format!("00-{trace_id}-{root_span_id}-00").as_str())
    {
        return Err(StoreError::InvalidSource);
    }
    Ok(Some(super::DeferredParentLink {
        fn_slug: metadata.fn_slug,
        run_id: identity.run_id.clone(),
        span_id: span_id.to_owned(),
    }))
}

async fn link_deferred_child_span_from_identity(
    connection: &mut SqliteConnection,
    identity: &native_step_state::RunIdentity,
    link: &super::DeferredParentLink,
    event_id: &str,
    child_run_id: &str,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let trace_id = crate::run_trace::trace_id(&link.run_id);
    let root_span_id = crate::run_trace::root_span_id(&link.run_id);
    let Some(row) = sqlx::query(
        "SELECT name,parent_span_id,account_id,app_id,function_id,run_id,env_id,
                dynamic_span_id,attributes
         FROM spans WHERE trace_id=? AND span_id=?",
    )
    .bind(&trace_id)
    .bind(&link.span_id)
    .fetch_optional(&mut *connection)
    .await?
    else {
        // Go's UpdateSpan is best effort and does not create an absent defer span.
        return Ok(());
    };
    if row.try_get::<String, _>("name")? != "executor.defer"
        || row.try_get::<String, _>("parent_span_id")? != root_span_id
        || row.try_get::<String, _>("account_id")? != identity.account_id
        || row.try_get::<String, _>("app_id")? != identity.app_id
        || row.try_get::<String, _>("function_id")? != identity.function_id
        || row.try_get::<String, _>("run_id")? != identity.run_id
        || row.try_get::<String, _>("env_id")? != identity.env_id
        || row.try_get::<String, _>("dynamic_span_id")? != link.span_id
    {
        return Err(StoreError::InvalidSource);
    }
    let raw_attributes: String = row.try_get("attributes")?;
    let attributes: Value =
        serde_json::from_str(&raw_attributes).map_err(|_| StoreError::InvalidSource)?;
    let hashed_id = attributes
        .get("defer.hashed_id")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= 1024)
        .ok_or(StoreError::InvalidSource)?;
    if crate::run_trace::defer_span_id(&link.run_id, hashed_id) != link.span_id
        || crate::run_trace::defer_event_id(&link.run_id, hashed_id)
            .map_err(|_| StoreError::InvalidSource)?
            != event_id
        || attributes.get("dynamic.status").and_then(Value::as_str) != Some("Completed")
        || attributes.get("account.id").and_then(Value::as_str)
            != Some(identity.account_id.as_str())
        || attributes.get("app.id").and_then(Value::as_str) != Some(identity.app_id.as_str())
        || attributes.get("env.id").and_then(Value::as_str) != Some(identity.env_id.as_str())
        || attributes.get("function.id").and_then(Value::as_str)
            != Some(identity.function_id.as_str())
        || attributes.get("run.id").and_then(Value::as_str) != Some(identity.run_id.as_str())
        || attributes.get("defer.event_id").and_then(Value::as_str) != Some(event_id)
        || attributes.get("defer.fn_slug").and_then(Value::as_str) != Some(link.fn_slug.as_str())
        || attributes.get("defer.status").and_then(Value::as_str) != Some("after_run")
        || attributes
            .get("defer.child_run_id")
            .is_some_and(|existing| existing.as_str() != Some(child_run_id))
    {
        return Err(StoreError::InvalidSource);
    }
    super::one(
        sqlx::query(
            "UPDATE spans SET attributes=json_set(
                 attributes,'$.\"account.id\"',?,'$.\"app.id\"',?,
                 '$.\"defer.child_run_id\"',?,'$.\"env.id\"',?,
                 '$.\"function.id\"',?,'$.\"run.id\"',?)
             WHERE trace_id=? AND span_id=? AND name='executor.defer'
               AND run_id=? AND function_id=? AND app_id=? AND account_id=? AND env_id=?",
        )
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(child_run_id)
        .bind(&identity.env_id)
        .bind(&identity.function_id)
        .bind(&identity.run_id)
        .bind(&trace_id)
        .bind(&link.span_id)
        .bind(&identity.run_id)
        .bind(&identity.function_id)
        .bind(&identity.app_id)
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .execute(&mut *connection)
        .await?
        .rows_affected(),
    )?;
    Ok(())
}
