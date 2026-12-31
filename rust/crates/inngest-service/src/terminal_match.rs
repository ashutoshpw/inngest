//! First-T2 registry certification only. Replays use immutable retained evidence.
use super::*;
#[cfg(test)]
use crate::internal_child::prepare_internal_child_versioned;
use crate::{
    intake,
    internal_child::prepare_internal_child,
    internal_source::{MatchDecision, MatchDisposition, Outbox, Reservation},
};
#[cfg(test)]
use native_step_state::schedule::VersionedScheduleSource;
#[cfg(test)]
use native_step_state::terminal::TerminalPayloadView;
use native_step_state::terminal::TerminalProvenanceV1;
#[cfg(test)]
use native_step_state::terminal::{
    InternalSourceVersionedV2, TerminalProvenanceV2, TerminalProvenanceWire,
};
use native_step_state::{RunIdentity, schedule::ScheduleFunction, terminal::InternalSourceV2};
use serde::Deserialize;
use serde_json::Value;

struct Registration {
    id: String,
    app: Option<String>,
    method: Option<String>,
    raw: Vec<u8>,
}

pub(crate) const MAX_TERMINAL_MATCH_PAIRS_V2: usize = 32_768;

#[cfg(test)]
#[path = "terminal_match/batch_v2.rs"]
pub(crate) mod batch_v2;

#[cfg(test)]
async fn load_registration_inventory(
    c: &mut SqliteConnection,
) -> Result<Vec<Registration>, StoreError> {
    let (count, bytes): (i64, i64) = sqlx::query_as(
        "SELECT count(*),coalesce(sum(octet_length(f.id)+coalesce(octet_length(f.app_id),0)+octet_length(f.config)+coalesce(octet_length(a.method),0)),0)
         FROM functions f LEFT JOIN apps a ON a.id=f.app_id
         WHERE f.archived_at IS NULL AND (a.archived_at IS NULL)",
    )
    .fetch_one(&mut *c)
    .await?;
    validate_registration_inventory_size(count, bytes)?;

    let rows = sqlx::query(
        "SELECT f.id,f.app_id,CAST(f.config AS BLOB) AS config_bytes,a.method
         FROM functions f LEFT JOIN apps a ON a.id=f.app_id
         WHERE f.archived_at IS NULL AND (a.archived_at IS NULL)
         ORDER BY f.id COLLATE BINARY",
    )
    .fetch_all(&mut *c)
    .await?;
    let registrations = rows
        .into_iter()
        .map(|row| {
            Ok(Registration {
                id: row.try_get("id")?,
                app: row.try_get("app_id")?,
                raw: row.try_get("config_bytes")?,
                method: row.try_get("method")?,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    if registrations.len() != usize::try_from(count).map_err(|_| StoreError::InvariantConflict)? {
        return Err(StoreError::InvariantConflict);
    }
    Ok(registrations)
}

#[cfg(test)]
fn validate_registration_inventory_size(count: i64, bytes: i64) -> Result<(), StoreError> {
    if count < 0
        || bytes < 0
        || count > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64 / 128
        || bytes > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64
    {
        return Err(StoreError::UnsupportedSource);
    }
    Ok(())
}

#[cfg(test)]
fn validate_v2_match_matrix(
    generated_count: usize,
    registration_count: usize,
) -> Result<usize, StoreError> {
    let pair_count = generated_count
        .checked_mul(registration_count)
        .ok_or(StoreError::UnsupportedSource)?;
    if pair_count > MAX_TERMINAL_MATCH_PAIRS_V2 {
        return Err(StoreError::UnsupportedSource);
    }
    Ok(pair_count)
}

#[cfg(test)]
struct TerminalMatchV2Handoff {
    terminal_sha256: String,
    registrations: Vec<Registration>,
    parent: VersionedScheduleSource,
    parent_outbox_id: i64,
    pair_count: usize,
}

#[cfg(test)]
async fn prepare_terminal_match_v2(
    c: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
) -> Result<TerminalMatchV2Handoff, StoreError> {
    // Capture and bound one complete ordered registry before streaming events.
    let registrations = load_registration_inventory(c).await?;
    let pair_count = validate_v2_match_matrix(terminal.generated_count(), registrations.len())?;
    let parent = VersionedScheduleSource::from_bytes(terminal.source().source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    let SourceAuthority::Schedule { outbox_id } = terminal.source().authority else {
        return Err(StoreError::InvalidSource);
    };
    if outbox_id <= 0 || parent.identity().run_id != intake::ulid_string(&terminal.source().run_id)
    {
        return Err(StoreError::InvalidSource);
    }
    Ok(TerminalMatchV2Handoff {
        terminal_sha256: terminal.digest().to_owned(),
        registrations,
        parent,
        parent_outbox_id: outbox_id,
        pair_count,
    })
}

#[cfg(test)]
fn compact_store_error(
    error: crate::compact_terminal_evidence::CompactEvidenceError,
) -> StoreError {
    match error {
        crate::compact_terminal_evidence::CompactEvidenceError::Oversize => {
            StoreError::UnsupportedSource
        }
        crate::compact_terminal_evidence::CompactEvidenceError::Invalid
        | crate::compact_terminal_evidence::CompactEvidenceError::NonCanonical => {
            StoreError::InvalidSource
        }
    }
}

#[cfg(test)]
async fn rollback_terminal_match_v2(c: &mut SqliteConnection) -> Result<(), StoreError> {
    sqlx::query("ROLLBACK TO SAVEPOINT terminal_match_v2")
        .execute(&mut *c)
        .await?;
    sqlx::query("RELEASE SAVEPOINT terminal_match_v2")
        .execute(&mut *c)
        .await?;
    Ok(())
}

/// The test-only V2 matcher writes children and bounded sidecar evidence in
/// one savepoint, with the V32 sidecar insert as its final write.
#[cfg(test)]
pub(super) async fn match_terminal_v2(
    c: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    now: i64,
    parent_run: &crate::internal_source::RunSnapshot,
    parent_event: &crate::compact_terminal_evidence::EventRowFactsV2,
    finish: &crate::internal_source::FinishSnapshot,
) -> Result<(), StoreError> {
    sqlx::query("SAVEPOINT terminal_match_v2")
        .execute(&mut *c)
        .await?;
    let result = async {
        let handoff = Box::pin(prepare_terminal_match_v2(c, terminal)).await?;
        let builder = crate::compact_terminal_evidence::CompactMatchEvidenceV2Builder::new(
            terminal,
            parent_run,
            parent_event,
            finish,
        )
        .map_err(compact_store_error)?;
        Box::pin(match_terminal_v2_in_savepoint(
            c, terminal, now, handoff, builder,
        ))
        .await
    }
    .await;
    match result {
        Ok(()) => match sqlx::query("RELEASE SAVEPOINT terminal_match_v2")
            .execute(&mut *c)
            .await
        {
            Ok(_) => Ok(()),
            Err(error) => {
                rollback_terminal_match_v2(c).await?;
                Err(StoreError::Sqlite(error))
            }
        },
        Err(error) => {
            rollback_terminal_match_v2(c).await?;
            Err(error)
        }
    }
}

#[cfg(test)]
async fn match_terminal_v2_in_savepoint(
    c: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    now: i64,
    handoff: TerminalMatchV2Handoff,
    mut builder: crate::compact_terminal_evidence::CompactMatchEvidenceV2Builder<'_>,
) -> Result<(), StoreError> {
    if handoff.terminal_sha256 != terminal.digest()
        || handoff.parent_outbox_id <= 0
        || handoff.parent.identity().run_id != intake::ulid_string(&terminal.source().run_id)
        || terminal
            .generated_count()
            .checked_mul(handoff.registrations.len())
            != Some(handoff.pair_count)
    {
        return Err(StoreError::InvalidSource);
    }
    if terminal.generated_count() > 0 {
        intake::prune_expired_function_event_keys(c, now)
            .await
            .map_err(|_| StoreError::InvariantConflict)?;
    }

    let identity = handoff.parent.identity();
    while let Some(pending) = builder.next_pending_event().map_err(compact_store_error)? {
        let generated = pending.event();
        if pending.terminal_sha256() != handoff.terminal_sha256 {
            return Err(StoreError::InvalidSource);
        }
        let event: native_step_state::schedule::ScheduleEvent =
            crate::internal_source::terminal_event(&generated.delivery_event_json)?;
        let deferred_parent = deferred_parent_link_versioned(&event, &handoff.parent)?;
        let internal = crate::run_status::ulid_bytes(&generated.internal_id)
            .ok_or(StoreError::InvalidSource)?;
        let received = intake::sqlite_timestamp(now);
        let event_rowid = sqlx::query("INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at) VALUES(?,?,?,?,?,?,?,?)")
            .bind(internal.as_slice())
            .bind(&generated.external_id)
            .bind(&event.name)
            .bind(&generated.sql_data_json)
            .bind(&generated.sql_user_json)
            .bind(&event.v)
            .bind(intake::sqlite_timestamp(event.ts))
            .bind(&received)
            .execute(&mut *c)
            .await?
            .last_insert_rowid();
        if event_rowid <= 0 {
            return Err(StoreError::InvalidSource);
        }
        let event_meta = event
            .meta
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| StoreError::InvalidSource)?;
        crate::event_delivery::enqueue_if_direct_owner_in(
            c,
            event_rowid,
            &internal,
            &identity.account_id,
            &identity.env_id,
            now,
            event_meta.as_deref(),
        )
        .await
        .map_err(|error| match error {
            crate::event_delivery::DirectEventDeliveryError::Sql(error) => {
                StoreError::Sqlite(error)
            }
            _ => StoreError::InvariantConflict,
        })?;
        let snapshot = event_snapshot(c, &internal).await?;
        if snapshot.rowid != event_rowid
            || !snapshot
                .matches_event(c, &generated.internal_id, &event)
                .await?
        {
            return Err(StoreError::InvalidSource);
        }
        link(
            c,
            &terminal.source().run_id,
            "event",
            &format!("generated:{}", generated.generated_index),
            Some(snapshot.rowid),
            Some(&internal),
        )
        .await?;
        if event.name == crate::pause::FUNCTION_FINISHED {
            let incoming: Value = serde_json::from_str(&generated.delivery_event_json)
                .map_err(|_| StoreError::InvalidSource)?;
            crate::pause::match_event(c, &incoming, &generated.internal_id, now, now).await?;
        }
        let event_value: Value = native_step_state::terminal::ProjectionEventV1::from_json(
            &generated.delivery_event_json,
        )
        .and_then(|event| event.map_json())
        .ok()
        .and_then(|map| serde_json::from_str(&map).ok())
        .ok_or(StoreError::InvalidSource)?;

        let mut decisions = Vec::with_capacity(handoff.registrations.len());
        for registration in &handoff.registrations {
            let (function_version, matching_trigger_indices, selection) =
                selected(registration, &event.name, &event_value);
            let disposition = match selection {
                Err(reason) => MatchDisposition::Skipped {
                    reason: reason.to_owned(),
                },
                Ok(schedule) => {
                    match batch_v2::append_and_schedule(batch_v2::AppendAndScheduleContext {
                        connection: c,
                        terminal,
                        parent: &handoff.parent,
                        parent_outbox_id: handoff.parent_outbox_id,
                        generated,
                        event_map: &event_value,
                        event_rowid: snapshot.rowid,
                        function_id: &registration.id,
                        schedule: &schedule,
                        now_ms: now,
                    })
                    .await?
                    {
                        batch_v2::BatchDecision::Disposition(disposition) => *disposition,
                        batch_v2::BatchDecision::Unbatched => {
                            Box::pin(schedule_internal_child_v2(
                                c,
                                ScheduleInternalChildV2Context {
                                    terminal,
                                    parent: &handoff.parent,
                                    parent_outbox_id: handoff.parent_outbox_id,
                                    deferred_parent: deferred_parent.as_ref(),
                                    generated,
                                    event: &event,
                                    event_value: &event_value,
                                    event_rowid: snapshot.rowid,
                                    registration,
                                    schedule,
                                    now,
                                },
                            ))
                            .await?
                        }
                    }
                }
            };
            decisions.push(
                crate::compact_terminal_evidence::CompactMatchDecisionV2::from_disposition(
                    generated.generated_index,
                    &registration.id,
                    registration.app.as_deref(),
                    function_version,
                    &digest(&registration.raw),
                    &matching_trigger_indices,
                    &disposition,
                )
                .map_err(compact_store_error)?,
            );
        }
        let row = crate::compact_terminal_evidence::EventRowFactsV2::from_snapshot(&snapshot);
        pending
            .commit(&row, decisions)
            .map_err(compact_store_error)?;
    }
    let evidence = builder.finish_bounded().map_err(compact_store_error)?;
    let compact_evidence =
        crate::compact_terminal_evidence::CompactMatchEvidenceV2::from_bounded_bytes(&evidence)
            .map_err(compact_store_error)?;
    crate::compact_terminal_evidence::validate_v32_batch_receipts_before_seal_in(
        c,
        &compact_evidence,
    )
    .await?;
    let evidence_text = std::str::from_utf8(&evidence).map_err(|_| StoreError::InvalidSource)?;
    // V32 validates the links and seals the anchor here; leave no later writes.
    one(
        sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
            .bind(terminal.source().run_id.as_slice())
            .bind(evidence_text)
            .execute(&mut *c)
            .await?
            .rows_affected(),
    )?;
    Ok(())
}

#[cfg(test)]
struct ScheduleInternalChildV2Context<'a> {
    terminal: &'a TerminalPayloadView,
    parent: &'a VersionedScheduleSource,
    parent_outbox_id: i64,
    deferred_parent: Option<&'a DeferredParentLink>,
    generated: &'a native_step_state::terminal::TerminalGeneratedEventView,
    event: &'a native_step_state::schedule::ScheduleEvent,
    event_value: &'a Value,
    event_rowid: i64,
    registration: &'a Registration,
    schedule: intake::FunctionSchedule,
    now: i64,
}

#[cfg(test)]
async fn schedule_internal_child_v2(
    c: &mut SqliteConnection,
    context: ScheduleInternalChildV2Context<'_>,
) -> Result<MatchDisposition, StoreError> {
    let ScheduleInternalChildV2Context {
        terminal,
        parent,
        parent_outbox_id,
        deferred_parent,
        generated,
        event,
        event_value,
        event_rowid,
        registration,
        schedule,
        now,
    } = context;
    let identity = parent.identity();
    if let Some(existing) = reservation(
        c,
        &identity.account_id,
        &identity.env_id,
        &registration.id,
        &generated.external_id,
    )
    .await?
    .filter(|existing| existing.expires_at_ms >= now)
    {
        return Ok(MatchDisposition::Deduplicated {
            reservation: existing,
        });
    }

    let child = intake::random_ulid(now).map_err(|_| StoreError::InvalidSource)?;
    let run_id = intake::ulid_string(&child);
    let function_version =
        u32::try_from(schedule.function_version).map_err(|_| StoreError::InvalidSource)?;
    let internal =
        crate::run_status::ulid_bytes(&generated.internal_id).ok_or(StoreError::InvalidSource)?;
    let incoming_event: Value = serde_json::from_str(&generated.delivery_event_json)
        .map_err(|_| StoreError::InvalidSource)?;
    let priority_factor =
        Some(schedule.priority_factor(&incoming_event)).filter(|factor| *factor != 0);
    let source = InternalSourceVersionedV2 {
        v: 2,
        identity: RunIdentity {
            run_id: run_id.clone(),
            function_id: registration.id.clone(),
            app_id: schedule.app_id.clone(),
            account_id: identity.account_id.clone(),
            env_id: identity.env_id.clone(),
        },
        internal_event_id: generated.internal_id.clone(),
        function: ScheduleFunction {
            version: function_version,
            name: schedule.name.clone(),
            slug: schedule.slug.clone(),
            step_id: schedule.step_id.clone(),
            step_name: schedule.step_name.clone(),
            step_uri: schedule.step_uri.clone(),
            retries: u32::try_from(schedule.retries).map_err(|_| StoreError::InvalidSource)?,
            priority_factor,
        },
        event_json: generated.delivery_event_json.clone(),
        received_at_ms: now,
        scheduled_at_ms: now.max(event.ts),
        provenance: TerminalProvenanceWire::V2(TerminalProvenanceV2 {
            v: 2,
            parent_run_id: identity.run_id.clone(),
            parent_outbox_id,
            parent_source_sha256: terminal.source().source_sha256.clone(),
            parent_schedule_sha256: terminal.source().schedule_sha256.clone(),
            terminal_sha256: terminal.digest().to_owned(),
            status: terminal.status(),
            generated_index: generated.generated_index,
            event_rowid,
            external_event_id: generated.external_id.clone(),
            internal_event_id: generated.internal_id.clone(),
        }),
    };
    let prepared = match prepare_internal_child_versioned(&source, now) {
        Ok(prepared) => prepared,
        Err(reason) => {
            return Ok(MatchDisposition::Skipped {
                reason: reason.as_str().into(),
            });
        }
    };

    let expires_at_ms = now
        .checked_add(86_400_000)
        .ok_or(StoreError::InvalidSource)?;
    one(sqlx::query(
        "INSERT INTO native_function_event_dedupe
         (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
         VALUES(?,?,?,?,?,?,?)
         ON CONFLICT(account_id,workspace_id,function_id,event_id) DO UPDATE SET
           run_id=excluded.run_id,created_at_ms=excluded.created_at_ms,
           expires_at_ms=excluded.expires_at_ms
         WHERE native_function_event_dedupe.expires_at_ms < excluded.created_at_ms",
    )
    .bind(&identity.account_id)
    .bind(&identity.env_id)
    .bind(&registration.id)
    .bind(&generated.external_id)
    .bind(child.as_slice())
    .bind(now)
    .bind(expires_at_ms)
    .execute(&mut *c)
    .await?
    .rows_affected())?;
    let reservation = reservation(
        c,
        &identity.account_id,
        &identity.env_id,
        &registration.id,
        &generated.external_id,
    )
    .await?
    .ok_or(StoreError::InvalidSource)?;
    if reservation.run_id != child
        || reservation.created_at_ms != now
        || reservation.expires_at_ms != expires_at_ms
    {
        return Err(StoreError::InvariantConflict);
    }

    one(sqlx::query(
        "INSERT INTO function_runs(run_id,run_started_at,function_id,function_version,trigger_type,event_id,workspace_id)
         VALUES(?,?,?,?,'event',?,?)",
    )
    .bind(child.as_slice())
    .bind(intake::sqlite_timestamp(now))
    .bind(&registration.id)
    .bind(function_version)
    .bind(internal.as_slice())
    .bind(&identity.env_id)
    .execute(&mut *c)
    .await?
    .rows_affected())?;
    one(sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES(?,?,?,'queued')",
    )
    .bind(child.as_slice())
    .bind(&registration.id)
    .bind(internal.as_slice())
    .execute(&mut *c)
    .await?
    .rows_affected())?;

    let source_payload = prepared.source_payload().to_owned();
    let source_sha256 = prepared.source_sha256().to_owned();
    let dedupe_key = format!("schedule:{run_id}");
    let outbox_row = sqlx::query(
        "INSERT INTO native_outbox
         (account_id,workspace_id,dedupe_key,kind,payload,available_at)
         VALUES(?,?,?,'schedule_run',?,?)",
    )
    .bind(&identity.account_id)
    .bind(&identity.env_id)
    .bind(&dedupe_key)
    .bind(&source_payload)
    .bind(intake::sqlite_timestamp(now))
    .execute(&mut *c)
    .await?;
    one(outbox_row.rows_affected())?;
    let outbox_id = outbox_row.last_insert_rowid();
    if !(1..=(1_i64 << 53) - 1).contains(&outbox_id) {
        return Err(StoreError::UnsupportedSource);
    }
    // Select direct ownership while the schedule row is still untouched, as
    // the owner guard requires, then seal its prepared witness.
    one(
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=?")
            .bind(&run_id)
            .bind(outbox_id)
            .execute(&mut *c)
            .await?
            .rows_affected(),
    )?;
    let prepared_payload = String::from_utf8(prepared.witness().as_bytes().to_vec())
        .map_err(|_| StoreError::InvalidSource)?;
    let prepared_sha256 = prepared.witness().digest().to_owned();
    one(sqlx::query(
        "UPDATE native_outbox SET prepared_payload=?,prepared_sha256=?
             WHERE id=? AND prepared_payload IS NULL AND prepared_sha256 IS NULL",
    )
    .bind(&prepared_payload)
    .bind(&prepared_sha256)
    .bind(outbox_id)
    .execute(&mut *c)
    .await?
    .rows_affected())?;
    let outbox = Outbox {
        id: outbox_id,
        account_id: identity.account_id.clone(),
        workspace_id: identity.env_id.clone(),
        dedupe_key,
        kind: "schedule_run".into(),
        payload: source_payload.clone(),
    };
    let run_association = run_snapshot(c, &child).await?;
    let role = format!("child:{}:{}", generated.generated_index, registration.id);
    link(
        c,
        &terminal.source().run_id,
        "source",
        &role,
        Some(outbox.id),
        None,
    )
    .await?;
    link(
        c,
        &terminal.source().run_id,
        "run",
        &role,
        Some(run_association.rowid),
        Some(&child),
    )
    .await?;
    link(
        c,
        &terminal.source().run_id,
        "status",
        &role,
        None,
        Some(&child),
    )
    .await?;
    crate::pause::create_cancellations(
        c,
        &crate::pause::NewCancellations {
            run_id: &run_id,
            function_id: &registration.id,
            account_id: &identity.account_id,
            cancel: &schedule.cancel,
            trigger_event: event_value,
        },
        now,
    )
    .await?;
    crate::timeouts::create(
        c,
        &run_id,
        &registration.id,
        &identity.account_id,
        schedule.timeouts.as_ref(),
        now,
    )
    .await?;
    if let Some(deferred_parent) = deferred_parent {
        link_deferred_child_span_versioned(
            c,
            parent,
            deferred_parent,
            &generated.external_id,
            &run_id,
        )
        .await?;
    }
    Ok(MatchDisposition::Scheduled {
        reservation,
        run_association: Box::new(run_association),
        internal_event_id: internal,
        outbox,
        source_payload,
        source_sha256,
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeferredScheduleMetadata {
    fn_slug: String,
    parent_app_id: String,
    parent_defer_span: DeferredSpanReference,
    parent_fn_id: String,
    parent_fn_slug: String,
    parent_run_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeferredSpanReference {
    tp: String,
    #[serde(default)]
    ts: Option<String>,
    #[serde(default)]
    dstp: Option<String>,
    #[serde(default)]
    dsts: Option<String>,
    #[serde(default)]
    dsid: Option<String>,
}

#[derive(Debug)]
struct DeferredParentLink {
    fn_slug: String,
    run_id: String,
    span_id: String,
}

fn deferred_parent_link(
    event: &native_step_state::schedule::ScheduleEvent,
    parent: &native_step_state::schedule::ScheduleSource,
) -> Result<Option<DeferredParentLink>, StoreError> {
    if event.name != "inngest/deferred.schedule" {
        return Ok(None);
    }
    let raw = event
        .data
        .get("_inngest")
        .cloned()
        .ok_or(StoreError::InvalidSource)?;
    let metadata: DeferredScheduleMetadata =
        serde_json::from_value(raw).map_err(|_| StoreError::InvalidSource)?;
    let identity = parent.identity();
    let parent_run = &identity.run_id;
    let trace_id = crate::run_trace::trace_id(parent_run);
    let root_span_id = crate::run_trace::root_span_id(parent_run);
    let span_id = metadata
        .parent_defer_span
        .dsid
        .as_deref()
        .ok_or(StoreError::InvalidSource)?;
    if metadata.fn_slug.is_empty()
        || metadata.fn_slug.len() > 1024
        || metadata.parent_app_id != identity.app_id
        || metadata.parent_fn_id != identity.function_id
        || metadata.parent_fn_slug != parent.function().slug
        || metadata.parent_run_id != *parent_run
        || span_id.len() != 16
        || !span_id.bytes().all(|byte| byte.is_ascii_hexdigit())
        || metadata.parent_defer_span.tp != format!("00-{trace_id}-{span_id}-00")
        || metadata.parent_defer_span.dstp.as_deref()
            != Some(format!("00-{trace_id}-{root_span_id}-00").as_str())
    {
        return Err(StoreError::InvalidSource);
    }
    // Trace-state is allowed by Go's SpanReference and is intentionally not
    // used as authority for the deterministic parent/child relationship.
    let _trace_state = (
        &metadata.parent_defer_span.ts,
        &metadata.parent_defer_span.dsts,
    );
    Ok(Some(DeferredParentLink {
        fn_slug: metadata.fn_slug,
        run_id: parent_run.clone(),
        span_id: span_id.to_owned(),
    }))
}

#[cfg(test)]
fn deferred_parent_link_versioned(
    event: &native_step_state::schedule::ScheduleEvent,
    parent: &VersionedScheduleSource,
) -> Result<Option<DeferredParentLink>, StoreError> {
    if event.name != "inngest/deferred.schedule" {
        return Ok(None);
    }
    let raw = event
        .data
        .get("_inngest")
        .cloned()
        .ok_or(StoreError::InvalidSource)?;
    let metadata: DeferredScheduleMetadata =
        serde_json::from_value(raw).map_err(|_| StoreError::InvalidSource)?;
    let identity = parent.identity();
    let parent_run = &identity.run_id;
    let trace_id = crate::run_trace::trace_id(parent_run);
    let root_span_id = crate::run_trace::root_span_id(parent_run);
    let span_id = metadata
        .parent_defer_span
        .dsid
        .as_deref()
        .ok_or(StoreError::InvalidSource)?;
    if metadata.fn_slug.is_empty()
        || metadata.fn_slug.len() > 1024
        || metadata.parent_app_id != identity.app_id
        || metadata.parent_fn_id != identity.function_id
        || metadata.parent_fn_slug != parent.function().slug
        || metadata.parent_run_id != *parent_run
        || span_id.len() != 16
        || !span_id.bytes().all(|byte| byte.is_ascii_hexdigit())
        || metadata.parent_defer_span.tp != format!("00-{trace_id}-{span_id}-00")
        || metadata.parent_defer_span.dstp.as_deref()
            != Some(format!("00-{trace_id}-{root_span_id}-00").as_str())
    {
        return Err(StoreError::InvalidSource);
    }
    let _trace_state = (
        &metadata.parent_defer_span.ts,
        &metadata.parent_defer_span.dsts,
    );
    Ok(Some(DeferredParentLink {
        fn_slug: metadata.fn_slug,
        run_id: parent_run.clone(),
        span_id: span_id.to_owned(),
    }))
}

async fn link_deferred_child_span(
    c: &mut SqliteConnection,
    parent: &native_step_state::schedule::ScheduleSource,
    link: &DeferredParentLink,
    event_id: &str,
    child_run_id: &str,
) -> Result<(), StoreError> {
    link_deferred_child_span_for_identity(c, parent.identity(), link, event_id, child_run_id).await
}

#[cfg(test)]
async fn link_deferred_child_span_versioned(
    c: &mut SqliteConnection,
    parent: &VersionedScheduleSource,
    link: &DeferredParentLink,
    event_id: &str,
    child_run_id: &str,
) -> Result<(), StoreError> {
    link_deferred_child_span_for_identity(c, parent.identity(), link, event_id, child_run_id).await
}

async fn link_deferred_child_span_for_identity(
    c: &mut SqliteConnection,
    identity: &RunIdentity,
    link: &DeferredParentLink,
    event_id: &str,
    child_run_id: &str,
) -> Result<(), StoreError> {
    let trace_id = crate::run_trace::trace_id(&link.run_id);
    let root_span_id = crate::run_trace::root_span_id(&link.run_id);
    let Some(row) = sqlx::query(
        "SELECT name,parent_span_id,account_id,app_id,function_id,run_id,env_id,
                dynamic_span_id,attributes
         FROM spans WHERE trace_id=? AND span_id=?",
    )
    .bind(&trace_id)
    .bind(&link.span_id)
    .fetch_optional(&mut *c)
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
    let expected_span = crate::run_trace::defer_span_id(&link.run_id, hashed_id);
    let expected_event = crate::run_trace::defer_event_id(&link.run_id, hashed_id)
        .map_err(|_| StoreError::InvalidSource)?;
    if expected_span != link.span_id
        || expected_event != event_id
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
    let changed = sqlx::query(
        "UPDATE spans SET attributes=json_set(
             attributes,
             '$.\"account.id\"',?,
             '$.\"app.id\"',?,
             '$.\"defer.child_run_id\"',?,
             '$.\"env.id\"',?,
             '$.\"function.id\"',?,
             '$.\"run.id\"',?)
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
    .execute(&mut *c)
    .await?
    .rows_affected();
    one(changed)?;
    Ok(())
}

async fn batch_schedule_receipt(
    c: &mut SqliteConnection,
    batch_id: &str,
    scheduled: Option<intake::ScheduledRun>,
) -> Result<Option<crate::internal_source::BatchScheduleReceipt>, StoreError> {
    let Some(scheduled) = scheduled else {
        return Ok(None);
    };
    let source = ScheduleSource::from_bytes(scheduled.source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    if source
        .to_bytes()
        .map_err(|_| StoreError::InvalidSource)?
        .as_slice()
        != scheduled.source_payload.as_bytes()
    {
        return Err(StoreError::InvalidSource);
    }
    if source.identity().run_id != scheduled.run_id
        || source.internal_event_id() != &intake::ulid_string(&scheduled.event_internal_id)
        || source.batch_id() != Some(batch_id)
    {
        return Err(StoreError::InvalidSource);
    }
    let row = sqlx::query(
        "SELECT id,account_id,workspace_id,dedupe_key,kind,payload
         FROM native_outbox WHERE dedupe_key=? AND kind='schedule_run'",
    )
    .bind(format!("schedule:{}", scheduled.run_id))
    .fetch_optional(&mut *c)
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
    if outbox.payload != scheduled.source_payload
        || outbox.account_id != source.identity().account_id
        || outbox.workspace_id != source.identity().env_id
    {
        return Err(StoreError::InvalidSource);
    }
    let child =
        crate::run_status::ulid_bytes(&scheduled.run_id).ok_or(StoreError::InvalidSource)?;
    let run_association = run_snapshot(c, &child).await?;
    Ok(Some(crate::internal_source::BatchScheduleReceipt {
        batch_id: batch_id.to_owned(),
        run_association: Box::new(run_association),
        internal_event_id: scheduled.event_internal_id,
        outbox,
        source_sha256: digest(scheduled.source_payload.as_bytes()),
        source_payload: scheduled.source_payload,
    }))
}

async fn parent_source_for_defer_member(
    c: &mut SqliteConnection,
    provenance: &TerminalProvenanceV1,
    current: &ScheduleSource,
) -> Result<ScheduleSource, StoreError> {
    if current.identity().run_id == provenance.parent_run_id {
        return Ok(current.clone());
    }
    let parent_id = crate::run_status::ulid_bytes(&provenance.parent_run_id)
        .ok_or(StoreError::InvalidSource)?;
    let row = sqlx::query(
        "SELECT f.payload FROM native_finalizations f
         JOIN native_terminal_anchors a ON a.run_id IS f.run_id AND a.receipt_rowid=f.rowid
         WHERE f.run_id=? AND a.sealed=1 AND a.legacy_unknown=0",
    )
    .bind(parent_id.as_slice())
    .fetch_optional(&mut *c)
    .await?
    .ok_or(StoreError::InvalidSource)?;
    let payload: String = row.try_get("payload")?;
    let payload: Value = serde_json::from_str(&payload).map_err(|_| StoreError::InvalidSource)?;
    let source_payload = payload
        .pointer("/source/source_payload")
        .and_then(Value::as_str)
        .ok_or(StoreError::InvalidSource)?;
    let source = ScheduleSource::from_bytes(source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    let retained_source_sha = payload
        .pointer("/source/source_sha256")
        .and_then(Value::as_str)
        .ok_or(StoreError::InvalidSource)?;
    let retained_schedule_sha = payload
        .pointer("/source/schedule_sha256")
        .and_then(Value::as_str)
        .ok_or(StoreError::InvalidSource)?;
    if source.identity().run_id != provenance.parent_run_id
        || retained_source_sha != provenance.parent_source_sha256
        || retained_schedule_sha != provenance.parent_schedule_sha256
    {
        return Err(StoreError::InvalidSource);
    }
    Ok(source)
}

async fn link_deferred_batch_spans(
    c: &mut SqliteConnection,
    source_payload: &str,
    current_parent: &ScheduleSource,
    child_run_id: &str,
) -> Result<(), StoreError> {
    let source = ScheduleSource::from_bytes(source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    let internal_batch = source.internal_batch().ok_or(StoreError::InvalidSource)?;
    let batch = internal_batch
        .schedule
        .batch
        .as_ref()
        .ok_or(StoreError::InvalidSource)?;
    if batch.events.len() + 1 != internal_batch.members.len() {
        return Err(StoreError::InvalidSource);
    }
    for member in &internal_batch.members {
        let (Some(event_json), Some(provenance)) = (&member.event_json, &member.provenance) else {
            if member.event_json.is_some() || member.provenance.is_some() {
                return Err(StoreError::InvalidSource);
            }
            continue;
        };
        let parent = parent_source_for_defer_member(c, provenance, current_parent).await?;
        let event = crate::internal_source::terminal_event(event_json)?;
        if event.id != provenance.external_event_id {
            return Err(StoreError::InvalidSource);
        }
        let Some(link) = deferred_parent_link(&event, &parent)? else {
            return Err(StoreError::InvalidSource);
        };
        link_deferred_child_span(c, &parent, &link, &event.id, child_run_id).await?;
    }
    Ok(())
}

async fn link_deferred_batch_spans_if_present(
    c: &mut SqliteConnection,
    source_payload: &str,
    current_parent: &ScheduleSource,
    child_run_id: &str,
) -> Result<(), StoreError> {
    let source = ScheduleSource::from_bytes(source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    if source.internal_batch().is_some() {
        link_deferred_batch_spans(c, source_payload, current_parent, child_run_id).await?;
    }
    Ok(())
}

async fn link_batch_schedule_receipt(
    c: &mut SqliteConnection,
    parent_run: &[u8; 16],
    generated_index: u8,
    function_id: &str,
    receipt: &crate::internal_source::BatchScheduleReceipt,
) -> Result<(), StoreError> {
    let role = format!("child:{generated_index}:{function_id}");
    let run_id = receipt.run_association.run_id;
    link(
        c,
        parent_run,
        "run",
        &role,
        Some(receipt.run_association.rowid),
        Some(&run_id),
    )
    .await?;
    link(
        c,
        parent_run,
        "source",
        &role,
        Some(receipt.outbox.id),
        None,
    )
    .await?;
    link(c, parent_run, "status", &role, None, Some(&run_id)).await?;
    Ok(())
}

fn selected(
    r: &Registration,
    event: &str,
    event_map: &Value,
) -> (
    Option<u32>,
    Vec<u32>,
    Result<intake::FunctionSchedule, &'static str>,
) {
    let Ok(value) = serde_json::from_slice::<Value>(&r.raw) else {
        return (None, vec![], Err("invalid_configuration"));
    };
    let Some(config) = value.as_object() else {
        return (None, vec![], Err("invalid_configuration"));
    };
    let version = config
        .get("fv")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok());
    let Some(triggers) = config.get("triggers").and_then(Value::as_array) else {
        return (version, vec![], Err("no_matching_trigger"));
    };
    let mut indices = vec![];
    let mut unsupported = false;
    let patterns = intake::matching_patterns(event);
    for (i, t) in triggers.iter().enumerate() {
        let Some(t) = t.as_object() else {
            unsupported = true;
            continue;
        };
        match t.get("event").and_then(Value::as_str) {
            Some(n) if patterns.iter().any(|p| p == n) => {
                if t.keys().any(|key| key != "event" && key != "expression") {
                    unsupported = true;
                }
                // Go runner.handleEvent: a trigger whose expression is not
                // true over the event is skipped.
                if !intake::trigger_expression_passes(t.get("expression"), event_map, &r.id) {
                    continue;
                }
                if let Ok(i) = u32::try_from(i) {
                    indices.push(i);
                } else {
                    unsupported = true;
                }
            }
            Some(_) => {}
            None if t.contains_key("cron") => {}
            None => unsupported = true,
        }
    }
    let schedule = if version.is_none() {
        Err("invalid_function_version")
    } else if unsupported {
        Err("unsupported_trigger")
    } else if indices.is_empty() {
        Err("no_matching_trigger")
    } else if r.method.as_deref() == Some("connect") {
        Err("unsupported_connect")
    } else if r.method.is_none() || r.app.is_none() {
        Err("invalid_app")
    } else {
        intake::select_function_schedule(r.id.clone(), r.app.clone().unwrap(), config)
            .map_err(|_| "unsupported_configuration")
    };
    (version, indices, schedule)
}

#[cfg(all(test, feature = "postgres-repositories"))]
pub(crate) fn select_postgres_generated_child_for_test(
    id: String,
    app: Option<String>,
    method: Option<String>,
    raw: Vec<u8>,
    event: &str,
    event_map: &Value,
) -> Result<Option<(intake::FunctionSchedule, Vec<u32>)>, &'static str> {
    let registration = Registration {
        id,
        app,
        method,
        raw,
    };
    let (_, matching_indices, selection) = selected(&registration, event, event_map);
    match selection {
        Ok(schedule) if !matching_indices.is_empty() => Ok(Some((schedule, matching_indices))),
        Err("no_matching_trigger") if matching_indices.is_empty() => Ok(None),
        Err(reason) => Err(reason),
        Ok(_) => Err("unsupported_trigger"),
    }
}

#[cfg(all(test, feature = "postgres-repositories"))]
pub(crate) fn require_no_matching_trigger(
    id: String,
    app: Option<String>,
    method: Option<String>,
    raw: Vec<u8>,
    event: &str,
    event_map: &Value,
) -> Result<(), &'static str> {
    let registration = Registration {
        id,
        app,
        method,
        raw,
    };
    let (_, matching_indices, selection) = selected(&registration, event, event_map);
    match selection {
        Err("no_matching_trigger") if matching_indices.is_empty() => Ok(()),
        Err(reason) => Err(reason),
        Ok(_) => Err("selected"),
    }
}

async fn reservation(
    c: &mut SqliteConnection,
    account: &str,
    workspace: &str,
    function: &str,
    event: &str,
) -> Result<Option<Reservation>, StoreError> {
    let row=sqlx::query("SELECT account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms,typeof(run_id) AS run_type,typeof(created_at_ms) AS created_type,typeof(expires_at_ms) AS expires_type FROM native_function_event_dedupe WHERE account_id=? AND workspace_id=? AND function_id=? AND event_id=?").bind(account).bind(workspace).bind(function).bind(event).fetch_optional(c).await?;
    row.map(|r| {
        if r.try_get::<String, _>("run_type")? != "blob"
            || r.try_get::<String, _>("created_type")? != "integer"
            || r.try_get::<String, _>("expires_type")? != "integer"
        {
            return Err(StoreError::InvalidSource);
        }
        let run: Vec<u8> = r.try_get("run_id")?;
        Ok(Reservation {
            account_id: r.try_get("account_id")?,
            workspace_id: r.try_get("workspace_id")?,
            function_id: r.try_get("function_id")?,
            event_id: r.try_get("event_id")?,
            run_id: run.try_into().map_err(|_| StoreError::InvalidSource)?,
            created_at_ms: r.try_get("created_at_ms")?,
            expires_at_ms: r.try_get("expires_at_ms")?,
        })
    })
    .transpose()
}
pub(super) async fn match_generated(
    c: &mut SqliteConnection,
    terminal: &TerminalPayload,
    now: i64,
) -> Result<(Vec<EventSnapshot>, Vec<MatchDecision>), StoreError> {
    let t = terminal.payload();
    let generated_events = t.all_generated_events().collect::<Vec<_>>();
    if generated_events.is_empty() {
        return Ok((vec![], vec![]));
    }
    let parent = &t.source;
    let generic = ScheduleSource::from_bytes(parent.source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    let ident = generic.identity();
    let SourceAuthority::Schedule {
        outbox_id: parent_outbox_id,
    } = parent.authority
    else {
        return Err(StoreError::InvalidSource);
    };
    // Bound complete inventory BEFORE loading raw configs. Refuse the whole
    // transaction on excess; no truncated set can be sealed as complete.
    let (count,bytes):(i64,i64)=sqlx::query_as("SELECT count(*),coalesce(sum(octet_length(f.id)+coalesce(octet_length(f.app_id),0)+octet_length(f.config)+coalesce(octet_length(a.method),0)),0) FROM functions f LEFT JOIN apps a ON a.id=f.app_id WHERE f.archived_at IS NULL AND (a.archived_at IS NULL)").fetch_one(&mut *c).await?;
    if count > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64 / 128
        || bytes > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64
    {
        return Err(StoreError::UnsupportedSource);
    }
    let rows=sqlx::query("SELECT f.id,f.app_id,CAST(f.config AS BLOB) AS config_bytes,a.method FROM functions f LEFT JOIN apps a ON a.id=f.app_id WHERE f.archived_at IS NULL AND (a.archived_at IS NULL) ORDER BY f.id COLLATE BINARY").fetch_all(&mut *c).await?;
    let regs = rows
        .into_iter()
        .map(|r| {
            Ok(Registration {
                id: r.try_get("id")?,
                app: r.try_get("app_id")?,
                raw: r.try_get("config_bytes")?,
                method: r.try_get("method")?,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    if regs.len() != count as usize {
        return Err(StoreError::InvariantConflict);
    }
    intake::prune_expired_function_event_keys(c, now)
        .await
        .map_err(|_| StoreError::InvariantConflict)?;
    let mut events = vec![];
    let mut matches = vec![];
    for g in &generated_events {
        let event: native_step_state::schedule::ScheduleEvent =
            crate::internal_source::terminal_event(&g.delivery_event_json)?;
        let deferred_parent = deferred_parent_link(&event, &generic)?;
        let internal =
            crate::run_status::ulid_bytes(&g.internal_id).ok_or(StoreError::InvalidSource)?;
        let received = intake::sqlite_timestamp(now);
        let event_rowid = sqlx::query("INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at) VALUES(?,?,?,?,?,?,?,?)").bind(internal.as_slice()).bind(&g.external_id).bind(&event.name).bind(&g.sql_data_json).bind(&g.sql_user_json).bind(&event.v).bind(intake::sqlite_timestamp(event.ts)).bind(&received).execute(&mut *c).await?.last_insert_rowid();
        let event_meta = event
            .meta
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| StoreError::InvalidSource)?;
        crate::event_delivery::enqueue_if_direct_owner_in(
            c,
            event_rowid,
            &internal,
            &ident.account_id,
            &ident.env_id,
            now,
            event_meta.as_deref(),
        )
        .await
        .map_err(|error| match error {
            crate::event_delivery::DirectEventDeliveryError::Sql(error) => {
                StoreError::Sqlite(error)
            }
            _ => StoreError::InvariantConflict,
        })?;
        let mut snapshot = event_snapshot(c, &internal).await?;
        snapshot.generated_index = Some(g.generated_index);
        snapshot.publication_json = Some(g.publication_json.clone());
        snapshot.delivery_event_json = Some(g.delivery_event_json.clone());
        if !snapshot.matches_event(c, &g.internal_id, &event).await? {
            return Err(StoreError::InvalidSource);
        }
        link(
            c,
            &parent.run_id,
            "event",
            &format!("generated:{}", g.generated_index),
            Some(snapshot.rowid),
            Some(&internal),
        )
        .await?;
        // Go finalizeEvents -> HandleInvokeFinish (and HandlePauses for the
        // published event): function.finished resumes the step.invoke pause
        // waiting on its correlation ID, in the transaction that stores it.
        if event.name == crate::pause::FUNCTION_FINISHED {
            let incoming: Value = serde_json::from_str(&g.delivery_event_json)
                .map_err(|_| StoreError::InvalidSource)?;
            crate::pause::match_event(c, &incoming, &g.internal_id, now, now).await?;
        }
        // Go Event.Map(): the `event` of trigger and cancellation expressions.
        let event_value: Value =
            native_step_state::terminal::ProjectionEventV1::from_json(&g.delivery_event_json)
                .and_then(|e| e.map_json())
                .ok()
                .and_then(|map| serde_json::from_str(&map).ok())
                .ok_or(StoreError::InvalidSource)?;
        for reg in &regs {
            let (version, indices, selection) = selected(reg, &event.name, &event_value);
            let selection = match selection {
                Ok(schedule) => {
                    if let Some(batch) = &schedule.batch {
                        let member = native_step_state::terminal::InternalBatchMemberV1 {
                            event_json: Some(g.delivery_event_json.clone()),
                            provenance: Some(TerminalProvenanceV1 {
                                v: 1,
                                parent_run_id: ident.run_id.clone(),
                                parent_outbox_id,
                                parent_source_sha256: parent.source_sha256.clone(),
                                parent_schedule_sha256: parent.schedule_sha256.clone(),
                                terminal_sha256: terminal.digest().into(),
                                status: t.status,
                                generated_index: g.generated_index,
                                event_rowid: snapshot.rowid,
                                external_event_id: g.external_id.clone(),
                                internal_event_id: g.internal_id.clone(),
                            }),
                        };
                        match crate::batch::append_with_member(
                            c,
                            &schedule.function_id,
                            batch,
                            &event_value,
                            &internal,
                            now,
                            Some(&member),
                        )
                        .await?
                        {
                            crate::batch::AppendedWithMember::Unbatched => Ok(schedule),
                            crate::batch::AppendedWithMember::Held { batch_id } => {
                                matches.push(MatchDecision {
                                    generated_index: g.generated_index,
                                    function_id: reg.id.clone(),
                                    app_id: reg.app.clone(),
                                    function_version: version,
                                    configuration_sha256: digest(&reg.raw),
                                    matching_trigger_indices: indices,
                                    disposition: MatchDisposition::BatchHeld { batch_id },
                                });
                                continue;
                            }
                            crate::batch::AppendedWithMember::Started {
                                started,
                                incoming_item_started,
                                held_batch_id,
                            } => {
                                let started_batch_id = started.id.clone();
                                let has_deferred_member = started.items.iter().any(|item| {
                                    item.internal_member
                                        .as_ref()
                                        .is_some_and(|member| member.provenance.is_some())
                                });
                                // `schedule` came from the active registration inventory loaded
                                // above in this same BEGIN IMMEDIATE transaction. Keep it for the
                                // public overflow path instead of resolving that same config again.
                                let scheduled = if has_deferred_member {
                                    intake::schedule_internal_batch(c, schedule, started, now)
                                        .await
                                        .map_err(|_| StoreError::InvariantConflict)?
                                } else {
                                    intake::schedule_started_batch_with_resolved_schedule(
                                        c, schedule, started, now,
                                    )
                                    .await
                                    .map_err(|_| StoreError::InvariantConflict)?
                                };
                                let receipt =
                                    batch_schedule_receipt(c, &started_batch_id, scheduled).await?;
                                let disposition = if incoming_item_started {
                                    match receipt {
                                        Some(scheduled) => {
                                            link_batch_schedule_receipt(
                                                c,
                                                &parent.run_id,
                                                g.generated_index,
                                                &reg.id,
                                                &scheduled,
                                            )
                                            .await?;
                                            link_deferred_batch_spans_if_present(
                                                c,
                                                &scheduled.source_payload,
                                                &generic,
                                                &intake::ulid_string(
                                                    &scheduled.run_association.run_id,
                                                ),
                                            )
                                            .await?;
                                            MatchDisposition::BatchScheduled {
                                                scheduled: Box::new(scheduled),
                                            }
                                        }
                                        None => MatchDisposition::Skipped {
                                            reason: "batch_schedule_skipped".into(),
                                        },
                                    }
                                } else {
                                    let held_batch_id =
                                        held_batch_id.ok_or(StoreError::InvalidSource)?;
                                    if let Some(scheduled) = &receipt {
                                        link_batch_schedule_receipt(
                                            c,
                                            &parent.run_id,
                                            g.generated_index,
                                            &reg.id,
                                            scheduled,
                                        )
                                        .await?;
                                        link_deferred_batch_spans_if_present(
                                            c,
                                            &scheduled.source_payload,
                                            &generic,
                                            &intake::ulid_string(&scheduled.run_association.run_id),
                                        )
                                        .await?;
                                    }
                                    MatchDisposition::BatchStartedAndHeld {
                                        held_batch_id,
                                        scheduled: receipt.map(Box::new),
                                    }
                                };
                                matches.push(MatchDecision {
                                    generated_index: g.generated_index,
                                    function_id: reg.id.clone(),
                                    app_id: reg.app.clone(),
                                    function_version: version,
                                    configuration_sha256: digest(&reg.raw),
                                    matching_trigger_indices: indices,
                                    disposition,
                                });
                                continue;
                            }
                        }
                    } else {
                        Ok(schedule)
                    }
                }
                Err(reason) => Err(reason),
            };
            let disposition = match selection {
                Err(reason) => MatchDisposition::Skipped {
                    reason: reason.into(),
                },
                Ok(schedule) => {
                    let existing =
                        reservation(c, &ident.account_id, &ident.env_id, &reg.id, &g.external_id)
                            .await?;
                    if let Some(existing) = existing.filter(|r| r.expires_at_ms >= now) {
                        MatchDisposition::Deduplicated {
                            reservation: existing,
                        }
                    } else {
                        let child =
                            intake::random_ulid(now).map_err(|_| StoreError::InvalidSource)?;
                        let run = intake::ulid_string(&child);
                        let version = u32::try_from(schedule.function_version)
                            .map_err(|_| StoreError::InvalidSource)?;
                        let priority_factor = Some(
                            schedule.priority_factor(
                                &serde_json::from_str(&g.delivery_event_json)
                                    .map_err(|_| StoreError::InvalidSource)?,
                            ),
                        )
                        .filter(|factor| *factor != 0);
                        let source = InternalSourceV2 {
                            v: 2,
                            identity: RunIdentity {
                                run_id: run.clone(),
                                function_id: reg.id.clone(),
                                app_id: schedule.app_id,
                                account_id: ident.account_id.clone(),
                                env_id: ident.env_id.clone(),
                            },
                            internal_event_id: g.internal_id.clone(),
                            function: ScheduleFunction {
                                version,
                                name: schedule.name,
                                slug: schedule.slug,
                                step_id: schedule.step_id,
                                step_name: schedule.step_name,
                                step_uri: schedule.step_uri,
                                retries: u32::try_from(schedule.retries)
                                    .map_err(|_| StoreError::InvalidSource)?,
                                priority_factor,
                            },
                            event_json: g.delivery_event_json.clone(),
                            received_at_ms: now,
                            scheduled_at_ms: now.max(event.ts),
                            provenance: TerminalProvenanceV1 {
                                v: 1,
                                parent_run_id: ident.run_id.clone(),
                                parent_outbox_id,
                                parent_source_sha256: parent.source_sha256.clone(),
                                parent_schedule_sha256: parent.schedule_sha256.clone(),
                                terminal_sha256: terminal.digest().into(),
                                status: t.status,
                                generated_index: g.generated_index,
                                event_rowid: snapshot.rowid,
                                external_event_id: g.external_id.clone(),
                                internal_event_id: g.internal_id.clone(),
                            },
                        };
                        match prepare_internal_child(
                            &native_step_state::schedule::ScheduleSource::InternalV2(
                                source.clone(),
                            ),
                            now,
                        ) {
                            Err(reason) => MatchDisposition::Skipped {
                                reason: reason.as_str().into(),
                            },
                            Ok(prepared) => {
                                // Reserve only after all future reader/SDK representations fit.
                                one(sqlx::query("INSERT INTO native_function_event_dedupe(account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms) VALUES(?,?,?,?,?,?,?) ON CONFLICT(account_id,workspace_id,function_id,event_id) DO UPDATE SET run_id=excluded.run_id,created_at_ms=excluded.created_at_ms,expires_at_ms=excluded.expires_at_ms WHERE native_function_event_dedupe.expires_at_ms < excluded.created_at_ms").bind(&ident.account_id).bind(&ident.env_id).bind(&reg.id).bind(&g.external_id).bind(child.as_slice()).bind(now).bind(now+86400000).execute(&mut *c).await?.rows_affected())?;
                                let reservation = reservation(
                                    c,
                                    &ident.account_id,
                                    &ident.env_id,
                                    &reg.id,
                                    &g.external_id,
                                )
                                .await?
                                .ok_or(StoreError::InvalidSource)?;
                                if reservation.run_id != child
                                    || reservation.created_at_ms != now
                                    || reservation.expires_at_ms != now + 86400000
                                {
                                    return Err(StoreError::InvariantConflict);
                                }
                                one(sqlx::query("INSERT INTO function_runs(run_id,function_id,function_version,trigger_type,event_id,workspace_id) VALUES(?,?,?,'event',?,?)").bind(child.as_slice()).bind(&reg.id).bind(version).bind(internal.as_slice()).bind(&ident.env_id).execute(&mut *c).await?.rows_affected())?;
                                one(sqlx::query("INSERT INTO native_run_status(run_id,function_id,event_internal_id,status) VALUES(?,?,?,'queued')").bind(child.as_slice()).bind(&reg.id).bind(internal.as_slice()).execute(&mut *c).await?.rows_affected())?;
                                let key = format!("schedule:{run}");
                                let row=sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload,available_at) VALUES(?,?,?,'schedule_run',?,?)").bind(&ident.account_id).bind(&ident.env_id).bind(&key).bind(prepared.source_payload()).bind(&received).execute(&mut *c).await?;
                                one(row.rows_affected())?;
                                if !(1..=(1_i64 << 53) - 1).contains(&row.last_insert_rowid()) {
                                    return Err(StoreError::UnsupportedSource);
                                }
                                let outbox = Outbox {
                                    id: row.last_insert_rowid(),
                                    account_id: ident.account_id.clone(),
                                    workspace_id: ident.env_id.clone(),
                                    dedupe_key: key,
                                    kind: "schedule_run".into(),
                                    payload: prepared.source_payload().into(),
                                };
                                let assoc = run_snapshot(c, &child).await?;
                                let role = format!("child:{}:{}", g.generated_index, reg.id);
                                link(c, &parent.run_id, "source", &role, Some(outbox.id), None)
                                    .await?;
                                link(
                                    c,
                                    &parent.run_id,
                                    "run",
                                    &role,
                                    Some(assoc.rowid),
                                    Some(&child),
                                )
                                .await?;
                                link(c, &parent.run_id, "status", &role, None, Some(&child))
                                    .await?;
                                // Go Schedule -> createCancellationPauses for
                                // the run this lifecycle event triggers.
                                crate::pause::create_cancellations(
                                    c,
                                    &crate::pause::NewCancellations {
                                        run_id: &run,
                                        function_id: &reg.id,
                                        account_id: &ident.account_id,
                                        cancel: &schedule.cancel,
                                        trigger_event: &event_value,
                                    },
                                    now,
                                )
                                .await?;
                                crate::timeouts::create(
                                    c,
                                    &run,
                                    &reg.id,
                                    &ident.account_id,
                                    schedule.timeouts.as_ref(),
                                    now,
                                )
                                .await?;
                                if let Some(deferred_parent) = &deferred_parent {
                                    link_deferred_child_span(
                                        c,
                                        &generic,
                                        deferred_parent,
                                        &g.external_id,
                                        &run,
                                    )
                                    .await?;
                                }
                                MatchDisposition::Scheduled {
                                    reservation,
                                    run_association: Box::new(assoc),
                                    internal_event_id: internal,
                                    outbox,
                                    source_payload: prepared.source_payload().into(),
                                    source_sha256: prepared.source_sha256().into(),
                                }
                            }
                        }
                    }
                }
            };
            matches.push(MatchDecision {
                generated_index: g.generated_index,
                function_id: reg.id.clone(),
                app_id: reg.app.clone(),
                function_version: version,
                configuration_sha256: digest(&reg.raw),
                matching_trigger_indices: indices,
                disposition,
            });
        }
        events.push(snapshot);
    }
    Ok((events, matches))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[path = "../tests/terminal_match_batch_v2.rs"]
    mod batch_v2_tests;

    use crate::compact_terminal_evidence::{CompactMatchDispositionV2, CompactMatchEvidenceV2};
    use native_step_state::{
        operation::{SourceAuthority, SourceFacts},
        schedule::{
            PreparedScheduleV1, ScheduleBatch, ScheduleBatchEvent, ScheduleEvent, ScheduleSourceV1,
            VersionedScheduleSource,
        },
        terminal::{
            CompactGeneratedRefV2, CompactLifecycleKindV2, CompactProjectionV2,
            CompactProjectionV2Input, InternalSourceVersionedV2, PinnedEventIdentityV1,
            ProjectionEventV1, TerminalBinding, TerminalInputV1, TerminalOutputV1, TerminalPayload,
            TerminalProvenanceWire, TerminalStatus,
        },
    };
    use serde::Serialize;

    /// Go `runner.functions` matches the published `inngest/function.*` events
    /// against wildcard triggers too.
    #[test]
    fn a_wildcard_trigger_matches_a_published_function_event() {
        let registration = Registration {
            id: "listener".into(),
            app: Some("app".into()),
            raw: json!({"fv":1,"name":"listener","slug":"listener",
                "triggers":[{"event":"orders/*"},{"event":"inngest/*"}],
                "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/sdk"}]})
            .to_string()
            .into_bytes(),
            method: Some("serve".into()),
        };
        let name = "inngest/function.finished";
        let (_, indices, selection) = selected(&registration, name, &json!({"name": name}));
        assert_eq!(indices, [1]);
        assert!(selection.is_ok());
    }

    #[test]
    fn registration_inventory_uses_binary_id_order_and_checks_both_bounds() {
        let maximum_registrations = crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64 / 128;
        assert!(validate_registration_inventory_size(maximum_registrations, 0).is_ok());
        assert!(matches!(
            validate_registration_inventory_size(maximum_registrations + 1, 0),
            Err(StoreError::UnsupportedSource)
        ));
        assert!(
            validate_registration_inventory_size(
                1,
                crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64
            )
            .is_ok()
        );
        assert!(matches!(
            validate_registration_inventory_size(
                1,
                crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64 + 1
            ),
            Err(StoreError::UnsupportedSource)
        ));
    }

    #[test]
    fn v2_registration_matrix_checks_boundary_and_overflow() {
        assert!(matches!(
            validate_v2_match_matrix(1, MAX_TERMINAL_MATCH_PAIRS_V2),
            Ok(MAX_TERMINAL_MATCH_PAIRS_V2)
        ));
        assert!(matches!(
            validate_v2_match_matrix(1, MAX_TERMINAL_MATCH_PAIRS_V2 + 1),
            Err(StoreError::UnsupportedSource)
        ));
        assert!(matches!(
            validate_v2_match_matrix(usize::MAX, 2),
            Err(StoreError::UnsupportedSource)
        ));
        assert!(matches!(validate_v2_match_matrix(0, usize::MAX), Ok(0)));
    }

    #[tokio::test]
    async fn registration_inventory_is_loaded_in_binary_order() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let ids = [
            "inventory/b",
            "inventory/A",
            "inventory/a",
            "inventory/aa",
            "inventory/á",
            "inventory/_",
        ];
        for id in ids {
            sqlx::query("INSERT INTO functions(id,name,slug,config) VALUES(?,?,?,'{}')")
                .bind(id)
                .bind(id)
                .bind(id)
                .execute(&pool)
                .await
                .unwrap();
        }
        let mut connection = pool.acquire().await.unwrap();
        let registrations = load_registration_inventory(&mut connection).await.unwrap();
        let actual = registrations
            .into_iter()
            .map(|registration| registration.id)
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            [
                "inventory/A",
                "inventory/_",
                "inventory/a",
                "inventory/aa",
                "inventory/b",
                "inventory/á",
            ]
        );
    }

    #[tokio::test]
    async fn v2_validates_inventory_bytes_with_zero_events() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let op = super::super::super::tests::fixture(&pool, 1, true).await;
        let facts = &op.envelope().source;
        let now = 1_800_000_000_000;
        let native_step_state::schedule::ScheduleSource::PublicV1(mut parent) =
            native_step_state::schedule::ScheduleSource::from_bytes(
                facts.source_payload.as_bytes(),
            )
            .unwrap()
        else {
            panic!("fixture parent uses a public schedule source");
        };
        parent.event.name = "inngest/function.finished".into();
        let source_payload = String::from_utf8(parent.to_bytes().unwrap()).unwrap();
        let prepared = native_step_state::schedule::prepare(&parent, now).unwrap();
        let binding = TerminalBinding::from_data(
            native_step_state::operation::SourceFacts {
                authority: facts.authority.clone(),
                run_id: facts.run_id,
                source_payload: source_payload.clone(),
                source_sha256: digest(source_payload.as_bytes()),
                schedule_sha256: prepared.digest().to_owned(),
            },
            prepared.metadata()["id"].clone(),
        )
        .unwrap();
        let terminal = TerminalPayload::new_with_deferred_events(
            &binding,
            native_step_state::terminal::TerminalInputV1 {
                status: native_step_state::terminal::TerminalStatus::Completed,
                finished_at_ms: now,
                finished_at: "2027-01-15T08:00:00.000Z".into(),
                output: native_step_state::terminal::TerminalOutputV1::RawJson("null".into()),
                error_json: None,
                pinned_ids: vec![],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
            vec![],
        )
        .unwrap();
        let view =
            TerminalPayloadView::from_bytes(terminal.as_bytes(), terminal.digest(), &binding)
                .unwrap();
        assert_eq!(view.generated_count(), 0);

        let mut connection = pool.acquire().await.unwrap();
        let empty_handoff = prepare_terminal_match_v2(&mut connection, &view)
            .await
            .unwrap();
        assert_eq!(empty_handoff.pair_count, 0);
        assert_eq!(view.generated_count(), 0);

        sqlx::query("INSERT INTO functions(id,name,slug,config) VALUES('oversized','oversized','oversized',?)")
            .bind("x".repeat(crate::internal_source::MAX_MATCH_EVIDENCE_BYTES + 1))
            .execute(&mut *connection)
            .await
            .unwrap();

        assert!(matches!(
            prepare_terminal_match_v2(&mut connection, &view).await,
            Err(StoreError::UnsupportedSource)
        ));
    }

    // Authoring gate: same function matching both generated events must get two
    // pair-key decisions/reservations/children. This is honestly SQL component
    // Failed DATA, not D authority or a fabricated SDK completion. Existing
    // codec cases cannot exercise this real first-T2 matcher and SQL tuple.
    #[tokio::test]
    async fn v1_failed_terminal_and_deferred_events_share_the_atomic_matcher() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let op = super::super::super::tests::fixture(&pool, 1, true).await;
        let facts = &op.envelope().source;
        let raw: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=?")
                .bind(sql_schedule_id(&facts.authority).unwrap())
                .fetch_one(&pool)
                .await
                .unwrap();
        let witness =
            PreparedScheduleV1::from_bytes(raw.as_bytes(), &facts.schedule_sha256).unwrap();
        let binding =
            TerminalBinding::from_data(facts.clone(), witness.metadata()["id"].clone()).unwrap();
        let now = 1_800_000_000_000;
        let parent_source = native_step_state::schedule::ScheduleSource::from_bytes(
            facts.source_payload.as_bytes(),
        )
        .unwrap();
        let parent_identity = parent_source.identity();
        let deferred_hash = "deferred-match-test";
        let deferred_external =
            crate::run_trace::defer_event_id(&parent_identity.run_id, deferred_hash).unwrap();
        let deferred_internal =
            crate::run_trace::defer_internal_event_id(&parent_identity.run_id, deferred_hash)
                .unwrap();
        let defer_span_id = crate::run_trace::defer_span_id(&parent_identity.run_id, deferred_hash);
        let defer_trace_id = crate::run_trace::trace_id(&parent_identity.run_id);
        let defer_root_span_id = crate::run_trace::root_span_id(&parent_identity.run_id);
        let pins = (0..2)
            .map(|index| native_step_state::terminal::PinnedEventIdentityV1 {
                external_id: if index == 1 {
                    intake::ulid_string(&facts.run_id)
                } else {
                    intake::ulid_string(&intake::random_ulid(now).unwrap())
                },
                internal_id: intake::ulid_string(&intake::random_ulid(now).unwrap()),
            })
            .collect();
        let deferred_data = json!({
            "_inngest": {
                "fn_slug": "handler",
                "parent_app_id": parent_identity.app_id,
                "parent_defer_span": {
                    "tp": format!("00-{defer_trace_id}-{defer_span_id}-00"),
                    "dsid": defer_span_id,
                    "dstp": format!("00-{defer_trace_id}-{defer_root_span_id}-00")
                },
                "parent_fn_id": parent_identity.function_id,
                "parent_fn_slug": parent_source.function().slug,
                "parent_run_id": parent_identity.run_id
            }
        });
        let deferred_event = native_step_state::terminal::GeneratedEventV1 {
            generated_index: 2,
            external_id: deferred_external.clone(),
            internal_id: deferred_internal.clone(),
            publication_json: format!(
                "{{\"internal_id\":\"{deferred_internal}\",\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{{\"id\":\"{deferred_external}\",\"name\":\"inngest/deferred.schedule\",\"data\":{},\"ts\":{now}}}}}",
                serde_json::to_string(&deferred_data).unwrap()
            ),
            delivery_event_json: format!(
                "{{\"id\":\"{deferred_external}\",\"name\":\"inngest/deferred.schedule\",\"data\":{},\"ts\":{now}}}",
                serde_json::to_string(&deferred_data).unwrap()
            ),
            sql_data_json: native_step_state::go_json::go_json(&deferred_data).unwrap(),
            sql_user_json: "null".into(),
        };
        let terminal = TerminalPayload::new_with_deferred_events(
            &binding,
            native_step_state::terminal::TerminalInputV1 {
                status: native_step_state::terminal::TerminalStatus::Failed,
                finished_at_ms: now,
                finished_at: "2027-01-15T08:00:00.000Z".into(),
                output: native_step_state::terminal::TerminalOutputV1::RawJson(
                    "9007199254740993".into(),
                ),
                error_json: None,
                pinned_ids: pins,
                attempt: 0,
                group_id: None,
                history_result: None,
            },
            vec![deferred_event],
        )
        .unwrap();
        assert_eq!(terminal.payload().finish_output, "9007199254740993");
        assert!(
            terminal.payload().generated_events[0]
                .sql_data_json
                .contains("9007199254740992"),
            "receiver uses Go float64 while finish retains raw token"
        );
        let app = "00000000-0000-4000-c000-000000000000";
        let function = "11111111-1111-4111-a111-111111111111";
        sqlx::query("INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url) VALUES(?,'handler','js','4.3.0','ok','fixture','http://127.0.0.1:9999')").bind(app).execute(&pool).await.unwrap();
        let raw=json!({"id":"handler","fv":1,"name":"handler","slug":"handler","triggers":[{"event":"inngest/function.finished"},{"event":"inngest/function.failed"},{"event":"inngest/deferred.schedule"}],"steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/handler","retries":0}]}).to_string();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config) VALUES(?,?,'handler','handler',?)",
        )
        .bind(function)
        .bind(app)
        .bind(&raw)
        .execute(&pool)
        .await
        .unwrap();
        let defer_attributes = json!({
            "dynamic.status": "Completed",
            "run.id": parent_identity.run_id,
            "function.id": parent_identity.function_id,
            "app.id": parent_identity.app_id,
            "account.id": parent_identity.account_id,
            "env.id": parent_identity.env_id,
            "defer.hashed_id": deferred_hash,
            "defer.fn_slug": "handler",
            "defer.status": "after_run",
            "defer.event_id": deferred_external
        });
        sqlx::query(
            "INSERT INTO spans
             (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,
              dynamic_span_id,account_id,app_id,function_id,run_id,env_id,output,status,input,
              event_ids,is_deferred)
             VALUES (?, ?, ?, 'executor.defer', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL,
                     'Completed', NULL, NULL, FALSE)",
        )
        .bind(&defer_span_id)
        .bind(&defer_trace_id)
        .bind(&defer_root_span_id)
        .bind(intake::sqlite_timestamp(now))
        .bind(intake::sqlite_timestamp(now))
        .bind(defer_attributes.to_string())
        .bind(&defer_span_id)
        .bind(&parent_identity.account_id)
        .bind(&parent_identity.app_id)
        .bind(&parent_identity.function_id)
        .bind(&parent_identity.run_id)
        .bind(&parent_identity.env_id)
        .execute(&pool)
        .await
        .unwrap();
        let mut c = pool.acquire().await.unwrap();
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
            .bind(facts.run_id.as_slice())
            .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
            .execute(&mut *tx)
            .await
            .unwrap();
        let (events, matches) = match_generated(&mut tx, &terminal, now).await.unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(matches.len(), 3);
        assert_eq!(
            terminal.payload().all_generated_events().count(),
            3,
            "SDK lifecycle and defer events are matched in order"
        );
        let mut children = vec![];
        for (index, m) in matches.iter().enumerate() {
            assert_eq!(m.generated_index, index as u8);
            assert_eq!(m.function_id, function);
            assert_eq!(m.configuration_sha256, digest(raw.as_bytes()));
            assert_eq!(m.matching_trigger_indices, vec![index as u32]);
            let MatchDisposition::Scheduled {
                reservation,
                run_association,
                source_payload,
                ..
            } = &m.disposition
            else {
                let why = match &m.disposition {
                    MatchDisposition::Skipped { reason } => format!("skipped: {reason}"),
                    MatchDisposition::Deduplicated { .. } => "deduplicated".into(),
                    MatchDisposition::Scheduled { .. } => unreachable!(),
                    MatchDisposition::BatchHeld { batch_id } => {
                        format!("batch held: {batch_id}")
                    }
                    MatchDisposition::BatchScheduled { .. } => "batch scheduled".into(),
                    MatchDisposition::BatchStartedAndHeld { .. } => {
                        "batch started and current event held".into()
                    }
                };
                panic!("pair must schedule, got {why}");
            };
            assert_eq!(reservation.run_id, run_association.run_id);
            assert_eq!(
                reservation.event_id,
                terminal
                    .payload()
                    .all_generated_events()
                    .nth(index)
                    .unwrap()
                    .external_id
            );
            assert_eq!(reservation.created_at_ms, now);
            assert_eq!(reservation.expires_at_ms, now + 86400000);
            let source = InternalSourceV2::from_bytes(
                source_payload.as_bytes(),
                &digest(source_payload.as_bytes()),
            )
            .unwrap();
            let generated = terminal
                .payload()
                .all_generated_events()
                .nth(index)
                .unwrap();
            assert_eq!(source.provenance.generated_index, index as u8);
            assert_eq!(source.provenance.parent_run_id, parent_identity.run_id);
            assert_eq!(source.provenance.terminal_sha256, terminal.digest());
            assert_eq!(source.provenance.external_event_id, generated.external_id);
            assert_eq!(source.provenance.internal_event_id, generated.internal_id);
            if index == 2 {
                let deferred_source_event: Value =
                    serde_json::from_str(&source.event_json).unwrap();
                assert_eq!(deferred_source_event["name"], "inngest/deferred.schedule");
                assert_eq!(
                    deferred_source_event["data"]["_inngest"]["parent_run_id"],
                    parent_identity.run_id
                );
            }
            assert_eq!(events[index].account_id, None);
            assert_eq!(events[index].event_user, "null");
            children.push(reservation.run_id);
        }
        assert_ne!(children[0], children[1]);
        assert_ne!(children[1], children[2]);
        let linked_attributes: String =
            sqlx::query_scalar("SELECT attributes FROM spans WHERE trace_id=? AND span_id=?")
                .bind(&defer_trace_id)
                .bind(&defer_span_id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let linked_attributes: Value = serde_json::from_str(&linked_attributes).unwrap();
        assert_eq!(
            linked_attributes["defer.child_run_id"],
            intake::ulid_string(&children[2])
        );
        assert_eq!(linked_attributes["defer.status"], "after_run");

        tx.rollback().await.unwrap();
        let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM native_finalizations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            receipts, 0,
            "DATA component probe never claims C authority or publishes a receipt"
        );
    }

    #[tokio::test]
    async fn v1_public_batch_overflow_production_seal_rejection_rolls_back_generated_effects() {
        let (_directory, pool) = super::super::super::tests::database().await;
        let op = super::super::super::tests::fixture(&pool, 1, true).await;
        let facts = op.envelope().source.clone();
        let parent_outbox_id = sql_schedule_id(&facts.authority).unwrap();

        let prepared_json: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=?")
                .bind(parent_outbox_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let prepared =
            PreparedScheduleV1::from_bytes(prepared_json.as_bytes(), &facts.schedule_sha256)
                .unwrap();
        let binding =
            TerminalBinding::from_data(facts.clone(), prepared.metadata()["id"].clone()).unwrap();
        let now = 1_800_000_000_000;
        let (terminal, generated_ids) = deferred_terminal_for_test(
            &facts,
            &binding,
            now,
            &["public-overflow-rollback"],
            38_000,
        );
        let app_id = "00000000-0000-4000-c000-000000000092";
        let function_id = "11111111-1111-4111-a111-111111111192";
        insert_v2_test_function(
            &pool,
            app_id,
            function_id,
            "serve",
            "svc/public",
            "overflow-handler",
            Some(serde_json::json!({"maxSize": 5, "timeout": "30s"})),
        )
        .await;
        let function_config_json: String =
            sqlx::query_scalar("SELECT config FROM functions WHERE id = ?")
                .bind(function_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut function_config: serde_json::Value =
            serde_json::from_str(&function_config_json).unwrap();
        function_config["triggers"]
            .as_array_mut()
            .expect("test function triggers")
            .push(serde_json::json!({"event": "inngest/deferred.schedule"}));
        sqlx::query("UPDATE functions SET config = ? WHERE id = ?")
            .bind(function_config.to_string())
            .bind(function_id)
            .execute(&pool)
            .await
            .unwrap();

        let parent = native_step_state::schedule::ScheduleSource::from_bytes(
            facts.source_payload.as_bytes(),
        )
        .unwrap();
        let parent_event = parent.event().unwrap();
        let parent_internal_id = crate::run_status::ulid_bytes(parent.internal_event_id()).unwrap();
        let parent_identity = parent.identity().clone();
        let parent_received_at_ms = parent.received_at_ms();
        // A direct owner in the same tenant causes V1 generated events to enqueue delivery rows.
        let direct_run_id = intake::ulid_string(&intake::random_ulid(now).unwrap());
        let mut direct_source = match parent {
            native_step_state::schedule::ScheduleSource::PublicV1(source) => source,
            _ => panic!("the test parent uses a public schedule source"),
        };
        direct_source.identity.run_id = direct_run_id.clone();
        direct_source.internal_event_id = intake::ulid_string(&intake::random_ulid(now).unwrap());
        let direct_source_payload = String::from_utf8(direct_source.to_bytes().unwrap()).unwrap();
        let direct_outbox_id = sqlx::query(
            "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
             VALUES(?,?,?,'schedule_run',?)",
        )
        .bind(&parent_identity.account_id)
        .bind(&parent_identity.env_id)
        .bind(format!("schedule:{direct_run_id}"))
        .bind(direct_source_payload)
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE outbox_id=?")
            .bind(direct_outbox_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at)
             VALUES(?,?,?,?,?,?,?,?)",
        )
        .bind(parent_internal_id.as_slice())
        .bind(&parent_event.id)
        .bind(&parent_event.name)
        .bind(native_step_state::go_json::go_json(&parent_event.data).unwrap())
        .bind(native_step_state::go_json::go_json(&parent_event.user).unwrap())
        .bind(&parent_event.v)
        .bind(intake::sqlite_timestamp(parent_event.ts))
        .bind(intake::sqlite_timestamp(parent_received_at_ms))
        .execute(&pool)
        .await
        .unwrap();

        let public_event = serde_json::json!({
            "id": "public-overflow-event",
            "name": "svc/public",
            "data": {"payload": "p".repeat(61_000)},
            "user": {},
            "ts": now,
        });
        let public_internal_id = intake::random_ulid(now).unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let mut setup = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let selected_schedule = intake::current_schedule(&mut setup, function_id)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let batch = selected_schedule.batch.as_ref().unwrap();
        assert!(matches!(
            crate::batch::append(
                &mut setup,
                function_id,
                batch,
                &public_event,
                &public_internal_id,
                now,
            )
            .await
            .unwrap(),
            crate::batch::Appended::Held
        ));
        setup.commit().await.unwrap();

        let old_batch_id: String =
            sqlx::query_scalar("SELECT batch_id FROM native_batches WHERE function_id=?")
                .bind(function_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let before_items: Vec<String> = sqlx::query_scalar(
            "SELECT json_array(seq,event_id,hex(event_internal_id),event,source_provenance)
             FROM native_batch_items WHERE batch_id=? ORDER BY seq",
        )
        .bind(&old_batch_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(before_items.len(), 1);
        let first_item: serde_json::Value = serde_json::from_str(&before_items[0]).unwrap();
        assert!(
            first_item[4].is_null(),
            "the open batch contains only public members"
        );
        let before_bytes: i64 =
            sqlx::query_scalar("SELECT event_bytes FROM native_batches WHERE batch_id=?")
                .bind(&old_batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let before_outboxes: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let before_child_runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id=?")
                .bind(function_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let before_child_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links WHERE receipt_run_id=? AND role=?",
        )
        .bind(facts.run_id.as_slice())
        .bind(format!("child:2:{function_id}"))
        .fetch_one(&pool)
        .await
        .unwrap();
        let before_generated_events =
            generated_event_row_count(&mut connection, &generated_ids).await;
        let before_generated_deliveries =
            generated_event_delivery_row_count(&mut connection, &generated_ids).await;
        assert_eq!(before_generated_events, 0);
        assert_eq!(before_generated_deliveries, 0);
        sqlx::query(
            "CREATE TRIGGER reject_v1_batch_match_seal
             BEFORE UPDATE OF match_evidence ON native_finalizations
             BEGIN SELECT RAISE(ABORT,'injected V1 batch seal rejection'); END",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
            .bind(facts.run_id.as_slice())
            .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
            .execute(&mut *transaction)
            .await
            .unwrap();
        let seal_error =
            crate::operation_store::terminal_store::write_legacy_match_evidence_for_test_in(
                &mut transaction,
                &terminal,
                now,
            )
            .await
            .expect_err(
                "the production V1 evidence writer must propagate the injected seal rejection",
            );
        match seal_error {
            StoreError::Sqlite(sqlx::Error::Database(database_error)) => {
                assert_eq!(database_error.message(), "injected V1 batch seal rejection")
            }
            other => panic!("expected the injected SQLite seal trigger error, got {other:?}"),
        }

        let generated_events_in_failed_transaction =
            generated_event_row_count(&mut transaction, &generated_ids).await;
        assert_eq!(
            generated_events_in_failed_transaction,
            before_generated_events + generated_ids.len() as i64,
            "the V1 wrapper wrote every generated event before seal rejection"
        );
        let generated_deliveries_in_failed_transaction =
            generated_event_delivery_row_count(&mut transaction, &generated_ids).await;
        assert_eq!(
            generated_deliveries_in_failed_transaction,
            before_generated_deliveries + generated_ids.len() as i64,
            "the V1 wrapper enqueued every direct delivery before seal rejection"
        );
        let match_evidence: Option<String> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=?")
                .bind(facts.run_id.as_slice())
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert!(
            match_evidence.is_none(),
            "the rejected receipt was not sealed"
        );

        let taken_old_batch: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_batches WHERE batch_id=?")
                .bind(&old_batch_id)
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_eq!(taken_old_batch, 0, "overflow took the old public batch");
        let held_batch: (String, i64) =
            sqlx::query_as("SELECT batch_id,event_bytes FROM native_batches WHERE function_id=?")
                .bind(function_id)
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_ne!(held_batch.0, old_batch_id);
        let held_generated_members: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_batch_items
             WHERE batch_id=? AND event_id=? AND source_provenance IS NOT NULL",
        )
        .bind(&held_batch.0)
        .bind(&generated_ids[0])
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert_eq!(
            held_generated_members, 1,
            "the deferred event is held in the new batch"
        );
        let after_outboxes: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_eq!(after_outboxes, before_outboxes + 1);
        let latest_outbox_payload: String = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE kind='schedule_run' ORDER BY id DESC LIMIT 1",
        )
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        let latest_schedule = native_step_state::schedule::ScheduleSource::from_bytes(
            latest_outbox_payload.as_bytes(),
        )
        .unwrap();
        let native_step_state::schedule::ScheduleSource::PublicV1(latest_schedule) =
            latest_schedule
        else {
            panic!("the overflow receipt keeps its public V1 schedule source");
        };
        assert_eq!(latest_schedule.batch.as_ref().unwrap().id, old_batch_id);
        let after_child_runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id=?")
                .bind(function_id)
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_eq!(after_child_runs, before_child_runs + 1);
        let after_child_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links WHERE receipt_run_id=? AND role=?",
        )
        .bind(facts.run_id.as_slice())
        .bind(format!("child:2:{function_id}"))
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert_eq!(after_child_links, before_child_links + 3);

        transaction.rollback().await.unwrap();
        let after_items: Vec<String> = sqlx::query_scalar(
            "SELECT json_array(seq,event_id,hex(event_internal_id),event,source_provenance)
             FROM native_batch_items WHERE batch_id=? ORDER BY seq",
        )
        .bind(&old_batch_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        let after_bytes: i64 =
            sqlx::query_scalar("SELECT event_bytes FROM native_batches WHERE batch_id=?")
                .bind(&old_batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let remaining_batches: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_batches WHERE function_id=?")
                .bind(function_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let rolled_back_outboxes: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let rolled_back_child_runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id=?")
                .bind(function_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let rolled_back_child_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links WHERE receipt_run_id=? AND role=?",
        )
        .bind(facts.run_id.as_slice())
        .bind(format!("child:2:{function_id}"))
        .fetch_one(&pool)
        .await
        .unwrap();
        let rolled_back_receipts: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(facts.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let rolled_back_generated_events =
            generated_event_row_count(&mut connection, &generated_ids).await;
        let rolled_back_generated_deliveries =
            generated_event_delivery_row_count(&mut connection, &generated_ids).await;
        assert_eq!(
            after_items, before_items,
            "the original public batch is restored"
        );
        assert_eq!(after_bytes, before_bytes);
        assert_eq!(remaining_batches, 1, "the newly held batch is removed");
        assert_eq!(rolled_back_outboxes, before_outboxes);
        assert_eq!(rolled_back_child_runs, before_child_runs);
        assert_eq!(rolled_back_child_links, before_child_links);
        assert_eq!(
            rolled_back_generated_events, before_generated_events,
            "generated event rows are rolled back"
        );
        assert_eq!(
            rolled_back_generated_deliveries, before_generated_deliveries,
            "generated direct delivery rows are rolled back"
        );
        assert_eq!(
            rolled_back_receipts, 0,
            "the rejected terminal receipt is rolled back"
        );
        sqlx::query("DROP TRIGGER reject_v1_batch_match_seal")
            .execute(&pool)
            .await
            .unwrap();
    }

    fn deferred_terminal_for_test(
        facts: &native_step_state::operation::SourceFacts,
        binding: &native_step_state::terminal::TerminalBinding,
        now: i64,
        tokens: &[&str],
        payload_size: usize,
    ) -> (TerminalPayload, Vec<String>) {
        let parent = VersionedScheduleSource::from_bytes(facts.source_payload.as_bytes()).unwrap();
        let identity = parent.identity();
        let mut external_ids = Vec::with_capacity(tokens.len());
        let deferred_events = tokens
            .iter()
            .enumerate()
            .map(|(index, token)| {
                let deferred_hash = format!("single-pass-{token}");
                let external_id =
                    crate::run_trace::defer_event_id(&identity.run_id, &deferred_hash).unwrap();
                let internal_id = crate::run_trace::defer_internal_event_id(
                    &identity.run_id,
                    &deferred_hash,
                )
                .unwrap();
                let span_id = crate::run_trace::defer_span_id(&identity.run_id, &deferred_hash);
                let trace_id = crate::run_trace::trace_id(&identity.run_id);
                let root_span_id = crate::run_trace::root_span_id(&identity.run_id);
                let mut data = json!({
                    "_inngest": {
                        "fn_slug": "handler",
                        "parent_app_id": identity.app_id,
                        "parent_defer_span": {
                            "tp": format!("00-{trace_id}-{span_id}-00"),
                            "dsid": span_id,
                            "dstp": format!("00-{trace_id}-{root_span_id}-00")
                        },
                        "parent_fn_id": identity.function_id,
                        "parent_fn_slug": parent.function().slug,
                        "parent_run_id": identity.run_id
                    }
                });
                if payload_size > 0 {
                    data.as_object_mut()
                        .expect("test deferred data is an object")
                        .insert("payload".into(), json!("d".repeat(payload_size)));
                }
                let delivery_event_json = format!(
                    "{{\"id\":\"{external_id}\",\"name\":\"inngest/deferred.schedule\",\"data\":{},\"ts\":{now}}}",
                    serde_json::to_string(&data).unwrap()
                );
                let event = native_step_state::terminal::GeneratedEventV1 {
                    generated_index: u8::try_from(index + 2).unwrap(),
                    external_id: external_id.clone(),
                    internal_id: internal_id.clone(),
                    publication_json: format!(
                        "{{\"internal_id\":\"{internal_id}\",\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{delivery_event_json}}}"
                    ),
                    delivery_event_json,
                    sql_data_json: native_step_state::go_json::go_json(&data).unwrap(),
                    sql_user_json: "null".into(),
                };
                external_ids.push(external_id);
                event
            })
            .collect::<Vec<_>>();
        let first_pin = native_step_state::terminal::PinnedEventIdentityV1 {
            external_id: intake::ulid_string(&intake::random_ulid(now).unwrap()),
            internal_id: intake::ulid_string(&intake::random_ulid(now).unwrap()),
        };
        let parent_run_id = intake::ulid_string(&facts.run_id);
        let second_pin = native_step_state::terminal::PinnedEventIdentityV1 {
            external_id: parent_run_id,
            internal_id: intake::ulid_string(&intake::random_ulid(now).unwrap()),
        };
        let terminal = TerminalPayload::new_with_deferred_events(
            binding,
            native_step_state::terminal::TerminalInputV1 {
                status: native_step_state::terminal::TerminalStatus::Failed,
                finished_at_ms: now,
                finished_at: "2027-01-15T08:00:00.000Z".into(),
                output: native_step_state::terminal::TerminalOutputV1::RawJson("null".into()),
                error_json: None,
                pinned_ids: vec![first_pin, second_pin],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
            deferred_events,
        )
        .unwrap();
        (terminal, external_ids)
    }

    #[derive(serde::Serialize)]
    struct CompactTerminalPayloadTestV2 {
        v: u32,
        source: native_step_state::operation::SourceFacts,
        metadata_identifier: String,
        status: native_step_state::terminal::TerminalStatus,
        completed_step_count: u32,
        finished_at_ms: i64,
        finished_at: String,
        output: native_step_state::terminal::TerminalOutputV1,
        error_json: Option<String>,
        finish_output: String,
        compact_projection: native_step_state::terminal::CompactProjectionV2,
        #[serde(default, skip_serializing_if = "is_zero_i64")]
        attempt: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        history_result: Option<native_step_state::terminal::TerminalHistoryResultV1>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_encoding: Option<native_step_state::terminal::TerminalErrorEncodingV1>,
    }

    fn is_zero_i64(value: &i64) -> bool {
        *value == 0
    }

    fn compact_view_for_terminal_v2_test(
        terminal: &TerminalPayload,
        binding: &TerminalBinding,
    ) -> TerminalPayloadView {
        use native_step_state::terminal::{
            CompactDeferredEventV2, CompactGeneratedRefV2, CompactLifecycleKindV2,
            CompactProjectionV2, CompactProjectionV2Input, ProjectionEventV1,
        };

        let payload = terminal.payload();
        let source =
            VersionedScheduleSource::from_bytes(payload.source.source_payload.as_bytes()).unwrap();
        let input_event = source.event().unwrap();
        let input_events = vec![
            ProjectionEventV1::from_json(&serde_json::to_string(&input_event).unwrap()).unwrap(),
        ];
        let lifecycle = payload
            .generated_events
            .iter()
            .map(|event| {
                let delivery: Value = serde_json::from_str(&event.delivery_event_json).unwrap();
                let kind = match delivery["name"].as_str().unwrap() {
                    "inngest/function.finished" => CompactLifecycleKindV2::Finished,
                    "inngest/function.failed" => CompactLifecycleKindV2::Failed,
                    "inngest/function.cancelled" => CompactLifecycleKindV2::Cancelled,
                    other => panic!("unexpected terminal lifecycle event {other}"),
                };
                CompactGeneratedRefV2 {
                    input_index: 0,
                    kind,
                    external_id: event.external_id.clone(),
                    internal_id: event.internal_id.clone(),
                }
            })
            .collect();
        let deferred_events = payload
            .deferred_events
            .iter()
            .map(|event| CompactDeferredEventV2 {
                external_id: event.external_id.clone(),
                internal_id: event.internal_id.clone(),
                publication_json: event.publication_json.clone(),
                delivery_event_json: event.delivery_event_json.clone(),
                sql_data_json: event.sql_data_json.clone(),
                sql_user_json: event.sql_user_json.clone(),
            })
            .collect();
        let compact_projection = CompactProjectionV2::new(CompactProjectionV2Input {
            status: payload.status,
            finished_at_ms: payload.finished_at_ms,
            function_slug: source.function().slug.clone(),
            parent_run_id: source.identity().run_id.clone(),
            input_events,
            output: payload.output.clone(),
            error_json: payload.error_json.clone(),
            lifecycle,
            deferred_events,
        })
        .unwrap();
        let wire = CompactTerminalPayloadTestV2 {
            v: 2,
            source: payload.source.clone(),
            metadata_identifier: payload.metadata_identifier.clone(),
            status: payload.status,
            completed_step_count: payload.completed_step_count,
            finished_at_ms: payload.finished_at_ms,
            finished_at: payload.finished_at.clone(),
            output: payload.output.clone(),
            error_json: payload.error_json.clone(),
            finish_output: payload.finish_output.clone(),
            compact_projection,
            attempt: payload.attempt,
            group_id: payload.group_id.clone(),
            history_result: payload.history_result.clone(),
            error_encoding: payload.error_encoding,
        };
        let bytes = serde_json::to_vec(&wire).unwrap();
        let digest = crate::operation_store::terminal_store::digest(&bytes);
        TerminalPayloadView::from_bytes(&bytes, &digest, binding).unwrap()
    }

    async fn insert_v2_test_function(
        pool: &sqlx::SqlitePool,
        app_id: &str,
        function_id: &str,
        method: &str,
        trigger: &str,
        function_name: &str,
        batch_events: Option<Value>,
    ) {
        sqlx::query(
            "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url,method)
             VALUES(?,?,'js','4.3.0','ok','fixture','http://127.0.0.1:9999',?)",
        )
        .bind(app_id)
        .bind(function_name)
        .bind(method)
        .execute(pool)
        .await
        .unwrap();
        let mut config = json!({
            "fv": 1,
            "name": function_name,
            "slug": function_name,
            "triggers": [{"event": trigger}],
            "steps": [{
                "id": "step",
                "name": "step",
                "uri": format!("http://127.0.0.1:9999/{function_name}"),
                "retries": 0
            }]
        });
        if let Some(batch_events) = batch_events {
            config
                .as_object_mut()
                .expect("test config object")
                .insert("batchEvents".into(), batch_events);
        }
        sqlx::query("INSERT INTO functions(id,app_id,name,slug,config) VALUES(?,?,?,?,?)")
            .bind(function_id)
            .bind(app_id)
            .bind(function_name)
            .bind(function_name)
            .bind(config.to_string())
            .execute(pool)
            .await
            .unwrap();
    }

    async fn terminal_v2_test_input(
        pool: &sqlx::SqlitePool,
        now: i64,
        tokens: &[&str],
    ) -> (TerminalPayload, TerminalPayloadView, Vec<String>) {
        let op = super::super::super::tests::fixture(pool, 1, true).await;
        let mut facts = op.envelope().source.clone();
        let prepared_json: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=?")
                .bind(sql_schedule_id(&facts.authority).unwrap())
                .fetch_one(pool)
                .await
                .unwrap();
        let witness =
            PreparedScheduleV1::from_bytes(prepared_json.as_bytes(), &facts.schedule_sha256)
                .unwrap();
        let parent = ScheduleSource::from_bytes(facts.source_payload.as_bytes()).unwrap();
        let schedule_outbox_id = sqlx::query(
            "INSERT INTO native_outbox
               (account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256,
                outcome,completed_at)
             VALUES(?,?,?,'schedule_run',?,?,?,'applied','2027-01-15 08:00:00')",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(format!("schedule:{}", intake::ulid_string(&facts.run_id)))
        .bind(&facts.source_payload)
        .bind(&prepared_json)
        .bind(&facts.schedule_sha256)
        .execute(pool)
        .await
        .unwrap()
        .last_insert_rowid();
        facts.authority = native_step_state::operation::SourceAuthority::Schedule {
            outbox_id: schedule_outbox_id,
        };
        let parent_event = parent.event().unwrap();
        let parent_internal_id = crate::run_status::ulid_bytes(parent.internal_event_id()).unwrap();
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at)
             VALUES(?,?,?,?,?,?,?,?)",
        )
        .bind(parent_internal_id.as_slice())
        .bind(&parent_event.id)
        .bind(&parent_event.name)
        .bind(native_step_state::go_json::go_json(&parent_event.data).unwrap())
        .bind(native_step_state::go_json::go_json(&parent_event.user).unwrap())
        .bind(&parent_event.v)
        .bind(intake::sqlite_timestamp(parent_event.ts))
        .bind(intake::sqlite_timestamp(parent.received_at_ms()))
        .execute(pool)
        .await
        .unwrap();
        let binding =
            TerminalBinding::from_data(facts.clone(), witness.metadata()["id"].clone()).unwrap();
        let (terminal, _) = deferred_terminal_for_test(&facts, &binding, now, tokens, 0);
        let terminal_view = compact_view_for_terminal_v2_test(&terminal, &binding);
        let generated_ids: Vec<String> = terminal
            .payload()
            .all_generated_events()
            .map(|event| event.external_id.clone())
            .collect();
        (terminal, terminal_view, generated_ids)
    }

    struct TerminalJournalValkey {
        child: std::process::Child,
        _directory: tempfile::TempDir,
        config: native_step_state::schedule::ScheduleStoreConfig,
    }

    impl Drop for TerminalJournalValkey {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl TerminalJournalValkey {
        async fn start() -> Self {
            use std::{
                net::TcpListener,
                path::PathBuf,
                process::{Command, Stdio},
                time::{Duration, Instant},
            };

            let directory = tempfile::tempdir().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);
            let password = uuid::Uuid::new_v4().to_string();
            let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
                });
            let child = Command::new(binary)
                .args([
                    "--bind",
                    "127.0.0.1",
                    "--port",
                    &address.port().to_string(),
                    "--requirepass",
                    &password,
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "always",
                    "--save",
                    "",
                    "--dir",
                    directory.path().to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let valkey = Self {
                child,
                _directory: directory,
                config: native_step_state::schedule::ScheduleStoreConfig {
                    address,
                    username: None,
                    password,
                    uri: None,
                },
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if native_step_state::schedule::ScheduleClient::connect(&valkey.config)
                    .await
                    .is_ok()
                {
                    return valkey;
                }
                assert!(Instant::now() < deadline, "Valkey did not start");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    struct TerminalJournalPolicy;
    impl native_step_state::schedule::BlockingPolicy for TerminalJournalPolicy {
        async fn is_blocked(
            &mut self,
            _: &str,
            _: &str,
        ) -> Result<bool, native_step_state::schedule::ScheduleError> {
            Ok(false)
        }

        async fn block(
            &mut self,
            _: &str,
            _: &str,
            _: native_step_state::schedule::UnknownReason,
        ) -> Result<(), native_step_state::schedule::ScheduleError> {
            panic!("the terminal journal fixture must not block native work")
        }
    }

    async fn compact_terminal_v2_journal_input(
        pool: &sqlx::SqlitePool,
        finished_at_ms: i64,
    ) -> (
        native_step_state::operation::SourceFacts,
        PreparedScheduleV1,
        TerminalPayloadView,
        Vec<String>,
    ) {
        let op = super::super::super::tests::fixture(pool, 1, true).await;
        let mut schedule =
            match ScheduleSource::from_bytes(op.envelope().source.source_payload.as_bytes())
                .unwrap()
            {
                ScheduleSource::PublicV1(schedule) => schedule,
                _ => panic!("fixture parent uses a public schedule source"),
            };
        let scheduled_at_ms = finished_at_ms - 30_000;
        schedule.received_at_ms = scheduled_at_ms;
        schedule.scheduled_at_ms = scheduled_at_ms;
        schedule.event.ts = scheduled_at_ms;
        let source_payload = String::from_utf8(schedule.to_bytes().unwrap()).unwrap();
        let witness = native_step_state::schedule::prepare(&schedule, scheduled_at_ms).unwrap();
        let mut facts = op.envelope().source.clone();
        facts.source_payload = source_payload.clone();
        facts.source_sha256 = digest(source_payload.as_bytes());
        facts.schedule_sha256 = witness.digest().to_owned();
        let parent_outbox_id = sqlx::query(
            "INSERT INTO native_outbox
               (account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256,
                outcome,completed_at)
             VALUES(?,?,?,'schedule_run',?,?,?,'applied',?)",
        )
        .bind(&schedule.identity.account_id)
        .bind(&schedule.identity.env_id)
        .bind(format!("schedule:{}", schedule.identity.run_id))
        .bind(&source_payload)
        .bind(std::str::from_utf8(witness.as_bytes()).unwrap())
        .bind(witness.digest())
        .bind(intake::sqlite_timestamp(scheduled_at_ms))
        .execute(pool)
        .await
        .unwrap()
        .last_insert_rowid();
        facts.authority = native_step_state::operation::SourceAuthority::Schedule {
            outbox_id: parent_outbox_id,
        };

        let parent_event = &schedule.event;
        let parent_internal_id =
            crate::run_status::ulid_bytes(&schedule.internal_event_id).unwrap();
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at)
             VALUES(?,?,?,?,?,?,?,?)",
        )
        .bind(parent_internal_id.as_slice())
        .bind(&parent_event.id)
        .bind(&parent_event.name)
        .bind(native_step_state::go_json::go_json(&parent_event.data).unwrap())
        .bind(native_step_state::go_json::go_json(&parent_event.user).unwrap())
        .bind(&parent_event.v)
        .bind(intake::sqlite_timestamp(parent_event.ts))
        .bind(intake::sqlite_timestamp(schedule.received_at_ms))
        .execute(pool)
        .await
        .unwrap();

        let binding =
            TerminalBinding::from_data(facts.clone(), witness.metadata()["id"].clone()).unwrap();
        let lifecycle_ids = (0..2)
            .map(|index| native_step_state::terminal::PinnedEventIdentityV1 {
                external_id: if index == 0 {
                    ulid::Ulid::from_parts(finished_at_ms as u64, 700).to_string()
                } else {
                    intake::ulid_string(&facts.run_id)
                },
                internal_id: ulid::Ulid::from_parts(finished_at_ms as u64, 701 + index * 2)
                    .to_string(),
            })
            .collect();
        let finished_at = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(finished_at_ms)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let terminal = TerminalPayloadView::new_compact_v2(
            &binding,
            native_step_state::terminal::CompactTerminalInputV2 {
                status: native_step_state::terminal::TerminalStatus::Failed,
                finished_at_ms,
                finished_at,
                output: native_step_state::terminal::TerminalOutputV1::RawJson("null".into()),
                error_json: None,
                lifecycle_ids,
                deferred_events: vec![],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();
        let generated_ids = (0..terminal.generated_count())
            .map(|index| {
                terminal
                    .generated_at(index as u16)
                    .unwrap()
                    .unwrap()
                    .external_id
            })
            .collect();
        (facts, witness, terminal, generated_ids)
    }

    async fn persist_terminal_intent_for_test(
        pool: &sqlx::SqlitePool,
        operation: &native_step_state::queue::PreparedQueueOperation,
    ) -> crate::operation_store::OperationSnapshot {
        let envelope = operation.stored().envelope();
        let native_step_state::operation::SourceAuthority::Schedule { outbox_id } =
            &envelope.source.authority
        else {
            panic!("fixture terminal intent must have schedule authority")
        };
        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query(
            "INSERT INTO native_operation_intents
               (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,
                schedule_sha256,operation_payload,operation_sha256,send_deadline_ms)
             VALUES(?,'terminal_intent',?,'schedule',?,?,?,?,?,?)",
        )
        .bind(&envelope.operation_id)
        .bind(envelope.source.run_id.as_slice())
        .bind(outbox_id.to_string())
        .bind(*outbox_id)
        .bind(&envelope.source.schedule_sha256)
        .bind(operation.as_bytes())
        .bind(operation.digest())
        .bind(envelope.send_deadline_ms)
        .execute(&mut *tx)
        .await
        .unwrap();
        let snapshot = crate::operation_store::load_snapshot(&mut tx, &envelope.operation_id)
            .await
            .unwrap()
            .unwrap();
        tx.commit().await.unwrap();
        snapshot
    }

    async fn generated_event_row_count(connection: &mut SqliteConnection, ids: &[String]) -> i64 {
        let mut count = 0;
        for id in ids {
            count += sqlx::query_scalar::<_, i64>("SELECT count(*) FROM events WHERE event_id=?")
                .bind(id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        }
        count
    }

    async fn generated_event_delivery_row_count(
        connection: &mut SqliteConnection,
        ids: &[String],
    ) -> i64 {
        let mut count = 0;
        for id in ids {
            count += sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM native_direct_event_deliveries d
                 JOIN events e ON e.rowid=d.event_rowid WHERE e.event_id=?",
            )
            .bind(id)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        }
        count
    }

    async fn assert_no_v2_terminal_projection(
        pool: &sqlx::SqlitePool,
        run_id: &[u8; 16],
        generated_ids: &[String],
    ) {
        let receipts: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(pool)
                .await
                .unwrap();
        let anchors: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_anchors WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(pool)
                .await
                .unwrap();
        let sidecars: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(pool)
                .await
                .unwrap();
        let generated_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links
             WHERE receipt_run_id=? AND role LIKE 'generated:%'",
        )
        .bind(run_id.as_slice())
        .fetch_one(pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            generated_event_row_count(&mut connection, generated_ids).await,
            0
        );
        assert_eq!(generated_links, 0);
        assert_eq!(sidecars, 0);
        assert_eq!(anchors, 0);
        assert_eq!(receipts, 0);
    }

    async fn drop_sqlite_table_triggers(pool: &sqlx::SqlitePool, table: &str) -> Vec<String> {
        let triggers: Vec<(String, String)> = sqlx::query_as(
            "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name=? ORDER BY name",
        )
        .bind(table)
        .fetch_all(pool)
        .await
        .unwrap();
        for (name, _) in &triggers {
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP TRIGGER \"{name}\"")))
                .execute(pool)
                .await
                .unwrap();
        }
        triggers.into_iter().map(|(_, sql)| sql).collect()
    }

    async fn restore_sqlite_table_triggers(pool: &sqlx::SqlitePool, triggers: Vec<String>) {
        for trigger in triggers {
            sqlx::raw_sql(sqlx::AssertSqlSafe(trigger))
                .execute(pool)
                .await
                .unwrap();
        }
    }

    #[derive(Serialize)]
    struct CompactTerminalWireTestV2 {
        v: u32,
        source: SourceFacts,
        metadata_identifier: String,
        status: TerminalStatus,
        completed_step_count: u32,
        finished_at_ms: i64,
        finished_at: String,
        output: TerminalOutputV1,
        error_json: Option<String>,
        finish_output: String,
        compact_projection: CompactProjectionV2,
        #[serde(default, skip_serializing_if = "is_zero_i64_test")]
        attempt: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        history_result: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_encoding: Option<Value>,
    }

    fn is_zero_i64_test(value: &i64) -> bool {
        *value == 0
    }

    async fn wide_terminal_v2_fixture(
        pool: &sqlx::SqlitePool,
        input_count: usize,
        now: i64,
    ) -> (TerminalPayload, TerminalPayloadView) {
        assert!(input_count > 128);
        let run_id = ulid::Ulid::from_parts((now - 10_000) as u64, 900).to_string();
        let parent_event_id = ulid::Ulid::from_parts((now - 10_000) as u64, 901).to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            function_id: "00000000-0000-4000-a000-000000000001".into(),
            app_id: "00000000-0000-4000-c000-000000000001".into(),
            account_id: "00000000-0000-4000-a000-000000000000".into(),
            env_id: "00000000-0000-4000-b000-000000000000".into(),
        };
        let make_input = |index: usize| ScheduleEvent {
            id: format!("input-{index}"),
            name: native_step_state::schedule::INVOKE_EVENT_NAME.into(),
            data: json!({
                "_inngest": { "correlation_id": format!("correlation-{index}") },
                "ordinal": index
            }),
            ts: now - 1_000,
            v: None,
            user: json!({}),
            meta: None,
        };
        let input_events = (0..input_count).map(make_input).collect::<Vec<_>>();
        let batch = input_events
            .iter()
            .enumerate()
            .skip(1)
            .map(|(index, event)| ScheduleBatchEvent {
                internal_event_id: ulid::Ulid::from_parts(
                    (now - 1_000) as u64,
                    1_000 + index as u128,
                )
                .to_string(),
                event: event.clone(),
            })
            .collect::<Vec<_>>();
        let source = ScheduleSourceV1 {
            v: 1,
            identity: identity.clone(),
            internal_event_id: parent_event_id.clone(),
            function: ScheduleFunction {
                version: 1,
                name: "parent".into(),
                slug: "parent/function".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://127.0.0.1:9999/parent".into(),
                retries: 0,
                priority_factor: None,
            },
            event: input_events[0].clone(),
            constraints: None,
            received_at_ms: now - 1_000,
            scheduled_at_ms: now - 1_000,
            batch: Some(ScheduleBatch {
                id: ulid::Ulid::from_parts((now - 1_000) as u64, 950).to_string(),
                events: batch,
            }),
        };
        let source_payload =
            String::from_utf8(source.to_bytes().expect("valid parent schedule source")).unwrap();
        let prepared = native_step_state::schedule::prepare(&source, now).unwrap();
        let prepared_payload = String::from_utf8(prepared.as_bytes().to_vec()).unwrap();
        let outbox_id = sqlx::query(
            "INSERT INTO native_outbox
             (account_id,workspace_id,dedupe_key,kind,payload)
             VALUES(?,?,?,'schedule_run',?)",
        )
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .bind(format!("schedule:{run_id}"))
        .bind(&source_payload)
        .execute(pool)
        .await
        .unwrap()
        .last_insert_rowid();
        let owner_rows = sqlx::query(
            "UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=?",
        )
        .bind(&run_id)
        .bind(outbox_id)
        .execute(pool)
        .await
        .unwrap()
        .rows_affected();
        assert_eq!(
            owner_rows, 1,
            "the wide root takes its valid direct owner first"
        );
        let prepared_rows = sqlx::query(
            "UPDATE native_outbox SET prepared_payload=?,prepared_sha256=?
             WHERE id=? AND prepared_payload IS NULL AND prepared_sha256 IS NULL",
        )
        .bind(&prepared_payload)
        .bind(prepared.digest())
        .bind(outbox_id)
        .execute(pool)
        .await
        .unwrap()
        .rows_affected();
        assert_eq!(
            prepared_rows, 1,
            "the direct owner precedes witness sealing"
        );
        let parent_batch_id = source
            .batch
            .as_ref()
            .map(|batch| ulid::Ulid::from_string(&batch.id).unwrap().to_bytes());
        sqlx::query(
            "INSERT INTO function_runs
             (run_id,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
             VALUES(?,?,1,'event',?,?,?)",
        )
        .bind(
            ulid::Ulid::from_string(&run_id)
                .unwrap()
                .to_bytes()
                .as_slice(),
        )
        .bind(&identity.function_id)
        .bind(
            ulid::Ulid::from_string(&parent_event_id)
                .unwrap()
                .to_bytes()
                .as_slice(),
        )
        .bind(parent_batch_id.map(|id| id.to_vec()))
        .bind(&identity.env_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
             VALUES(?,?,?,'queued')",
        )
        .bind(
            ulid::Ulid::from_string(&run_id)
                .unwrap()
                .to_bytes()
                .as_slice(),
        )
        .bind(&identity.function_id)
        .bind(
            ulid::Ulid::from_string(&parent_event_id)
                .unwrap()
                .to_bytes()
                .as_slice(),
        )
        .execute(pool)
        .await
        .unwrap();
        let parent_event = &input_events[0];
        let parent_internal_id = crate::run_status::ulid_bytes(&parent_event_id).unwrap();
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at)
             VALUES(?,?,?,?,?,?,?,?)",
        )
        .bind(parent_internal_id.as_slice())
        .bind(&parent_event.id)
        .bind(&parent_event.name)
        .bind(native_step_state::go_json::go_json(&parent_event.data).unwrap())
        .bind(native_step_state::go_json::go_json(&parent_event.user).unwrap())
        .bind(&parent_event.v)
        .bind(intake::sqlite_timestamp(parent_event.ts))
        .bind(intake::sqlite_timestamp(source.received_at_ms))
        .execute(pool)
        .await
        .unwrap();

        let source_facts = SourceFacts {
            authority: SourceAuthority::Schedule { outbox_id },
            run_id: ulid::Ulid::from_string(&run_id).unwrap().to_bytes(),
            source_sha256: digest(source_payload.as_bytes()),
            source_payload,
            schedule_sha256: prepared.digest().to_owned(),
        };
        let metadata_identifier = prepared.metadata()["id"].to_owned();
        let projection_inputs = input_events
            .iter()
            .map(|event| {
                ProjectionEventV1::from_json(&serde_json::to_string(event).unwrap()).unwrap()
            })
            .collect::<Vec<_>>();
        let finished_at_ms = now;
        let mut lifecycle = Vec::with_capacity(input_count * 2);
        for index in 0..input_count {
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: u16::try_from(index).unwrap(),
                kind: CompactLifecycleKindV2::Finished,
                external_id: ulid::Ulid::from_parts(
                    finished_at_ms as u64,
                    10_000 + index as u128 * 2,
                )
                .to_string(),
                internal_id: ulid::Ulid::from_parts(
                    finished_at_ms as u64,
                    20_000 + index as u128 * 2,
                )
                .to_string(),
            });
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: u16::try_from(index).unwrap(),
                kind: CompactLifecycleKindV2::Failed,
                external_id: run_id.clone(),
                internal_id: ulid::Ulid::from_parts(
                    finished_at_ms as u64,
                    20_001 + index as u128 * 2,
                )
                .to_string(),
            });
        }
        let terminal_pins = lifecycle
            .iter()
            .take(2)
            .map(|event| PinnedEventIdentityV1 {
                external_id: event.external_id.clone(),
                internal_id: event.internal_id.clone(),
            })
            .collect::<Vec<_>>();
        let projection = CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Failed,
            finished_at_ms,
            function_slug: source.function.slug.clone(),
            parent_run_id: run_id,
            input_events: projection_inputs,
            output: TerminalOutputV1::RawJson(serde_json::to_string("terminal failed").unwrap()),
            error_json: None,
            lifecycle,
            deferred_events: vec![],
        })
        .unwrap();
        let wire = CompactTerminalWireTestV2 {
            v: 2,
            source: source_facts.clone(),
            metadata_identifier: metadata_identifier.clone(),
            status: TerminalStatus::Failed,
            completed_step_count: 0,
            finished_at_ms,
            finished_at: chrono::DateTime::<chrono::Utc>::from_timestamp_millis(finished_at_ms)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            output: projection.output.clone(),
            error_json: None,
            finish_output: projection.finish_output().unwrap(),
            compact_projection: projection,
            attempt: 0,
            group_id: None,
            history_result: None,
            error_encoding: None,
        };
        let bytes = serde_json::to_vec(&wire).unwrap();
        let terminal_sha256 = digest(&bytes);
        let binding =
            TerminalBinding::from_data(source_facts.clone(), metadata_identifier).unwrap();
        let terminal_payload = TerminalPayload::new(
            &binding,
            TerminalInputV1 {
                status: TerminalStatus::Failed,
                finished_at_ms,
                finished_at: wire.finished_at.clone(),
                output: wire.output.clone(),
                error_json: None,
                pinned_ids: terminal_pins,
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();
        let terminal = TerminalPayloadView::from_bytes(&bytes, &terminal_sha256, &binding).unwrap();
        assert_eq!(terminal.generated_count(), input_count * 2);
        (terminal_payload, terminal)
    }

    #[tokio::test]
    async fn single_pass_terminal_match_schedules_versioned_child_at_index_256() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let now = 1_800_000_000_000;
        let (terminal, terminal_view) = wide_terminal_v2_fixture(&pool, 129, now).await;
        for (index, expected) in terminal.payload().all_generated_events().enumerate() {
            let generated = terminal_view
                .generated_at(u16::try_from(index).unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(generated.generated_index, u16::try_from(index).unwrap());
            assert_eq!(generated.external_id, expected.external_id);
            assert_eq!(generated.internal_id, expected.internal_id);
        }
        let facts = terminal_view.source().clone();
        let run_id = facts.run_id;
        crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
        let function_id = "33333333-3333-4333-a333-333333333333";
        let app_id = "00000000-0000-4000-c000-000000000031";
        insert_v2_test_function(
            &pool,
            app_id,
            function_id,
            "serve",
            "inngest/function.finished",
            "index-256-handler",
            None,
        )
        .await;
        let function_config_json: String =
            sqlx::query_scalar("SELECT config FROM functions WHERE id=?")
                .bind(function_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut function_config: Value = serde_json::from_str(&function_config_json).unwrap();
        function_config["triggers"][0]["expression"] =
            json!("event.data.event.data.ordinal == 128");
        sqlx::query("UPDATE functions SET config=? WHERE id=?")
            .bind(function_config.to_string())
            .bind(function_id)
            .execute(&pool)
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
            &mut tx,
            &terminal_view,
            now,
            false,
        )
        .await
        .unwrap();
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let evidence =
            CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap();
        assert_eq!(evidence.generated_events.len(), 258);
        assert_eq!(evidence.matches.len(), 258);
        for generated in &evidence.generated_events {
            let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE internal_id=?")
                .bind(generated.internal_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            assert_eq!(
                rows, 1,
                "each compact generated internal ID has one SQL row"
            );
        }
        let scheduled_decision = evidence
            .matches
            .iter()
            .find(|decision| decision.generated_index == 256)
            .expect("generated event 256 has a match decision");
        assert_eq!(scheduled_decision.function_id, function_id);
        assert_eq!(scheduled_decision.matching_trigger_indices, [0]);
        assert!(
            evidence
                .matches
                .iter()
                .filter(|decision| {
                    matches!(
                        decision.disposition,
                        CompactMatchDispositionV2::Scheduled { .. }
                    )
                })
                .count()
                == 1
        );
        let CompactMatchDispositionV2::Scheduled { scheduled } = &scheduled_decision.disposition
        else {
            panic!(
                "the matching generated event schedules one child, got {:?}",
                scheduled_decision.disposition
            );
        };
        assert_eq!(
            scheduled.reservation.as_ref().unwrap().run_id,
            scheduled.run.run_id
        );
        let retained_run_started_at: String =
            sqlx::query_scalar("SELECT run_started_at FROM function_runs WHERE run_id=?")
                .bind(scheduled.run.run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(retained_run_started_at, intake::sqlite_timestamp(now));
        assert_eq!(
            scheduled.internal_event_id,
            evidence.generated_events[256].internal_id
        );
        assert_eq!(scheduled.source_sha256, scheduled.outbox.payload_sha256);

        let (outbox_id, outbox_account, outbox_workspace, outbox_dedupe_key, outbox_kind,
            source_payload, prepared_payload, prepared_sha256):
            (i64, String, String, String, String, String, String, String) = sqlx::query_as(
                "SELECT id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256
                 FROM native_outbox WHERE id=?",
            )
            .bind(scheduled.outbox.id)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(outbox_id, scheduled.outbox.id);
        assert_eq!(outbox_account, scheduled.outbox.account_id);
        assert_eq!(outbox_account, "00000000-0000-4000-a000-000000000000");
        assert_eq!(outbox_workspace, scheduled.outbox.workspace_id);
        assert_eq!(outbox_workspace, "00000000-0000-4000-b000-000000000000");
        assert_eq!(outbox_dedupe_key, scheduled.outbox.dedupe_key);
        assert_eq!(
            outbox_dedupe_key,
            format!("schedule:{}", intake::ulid_string(&scheduled.run.run_id))
        );
        assert_eq!(outbox_kind, scheduled.outbox.kind);
        assert_eq!(outbox_kind, "schedule_run");
        assert_eq!(scheduled.source_sha256, digest(source_payload.as_bytes()));
        assert_eq!(
            scheduled.outbox.payload_sha256,
            digest(source_payload.as_bytes())
        );

        let source = InternalSourceVersionedV2::from_bytes(
            source_payload.as_bytes(),
            &digest(source_payload.as_bytes()),
        )
        .unwrap();
        assert_eq!(
            source.to_bytes().unwrap().as_slice(),
            source_payload.as_bytes()
        );
        assert_eq!(
            source.identity.run_id,
            intake::ulid_string(&scheduled.run.run_id)
        );
        assert_eq!(source.identity.function_id, function_id);
        let native_step_state::terminal::TerminalProvenanceWire::V2(provenance) =
            &source.provenance
        else {
            panic!("the retained child source has V2 terminal provenance");
        };
        assert_eq!(provenance.generated_index, 256);
        assert_eq!(provenance.event_rowid, evidence.generated_events[256].rowid);
        assert_eq!(
            provenance.external_event_id,
            evidence.generated_events[256].external_id
        );
        assert_eq!(
            provenance.internal_event_id,
            intake::ulid_string(&evidence.generated_events[256].internal_id)
        );
        let generated_256 = terminal_view.generated_at(256).unwrap().unwrap();
        assert_eq!(source.event_json, generated_256.delivery_event_json);

        let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
            prepared_payload.as_bytes(),
            &prepared_sha256,
        )
        .unwrap();
        assert_eq!(witness.as_bytes(), prepared_payload.as_bytes());
        assert_eq!(witness.source_digest(), scheduled.source_sha256);
        assert_eq!(witness.digest(), prepared_sha256);
        let witness_json: Value = serde_json::from_slice(witness.as_bytes()).unwrap();
        assert_eq!(
            witness_json["source"],
            serde_json::from_str::<Value>(&source_payload).unwrap()
        );

        let generated_link = sqlx::query(
            "SELECT target_rowid,target_id FROM native_terminal_links
             WHERE receipt_run_id=? AND kind='event' AND role='generated:256'",
        )
        .bind(run_id.as_slice())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(
            generated_link
                .try_get::<Option<i64>, _>("target_rowid")
                .unwrap(),
            Some(evidence.generated_events[256].rowid)
        );
        assert_eq!(
            generated_link
                .try_get::<Option<Vec<u8>>, _>("target_id")
                .unwrap(),
            Some(evidence.generated_events[256].internal_id.to_vec())
        );
        let role = format!("child:256:{function_id}");
        let links = sqlx::query(
            "SELECT kind,target_rowid,target_id FROM native_terminal_links
             WHERE receipt_run_id=? AND role=? ORDER BY kind",
        )
        .bind(run_id.as_slice())
        .bind(&role)
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        assert_eq!(links.len(), 3);
        for row in links {
            let kind: String = row.try_get("kind").unwrap();
            match kind.as_str() {
                "source" => {
                    assert_eq!(
                        row.try_get::<Option<i64>, _>("target_rowid").unwrap(),
                        Some(scheduled.outbox.id)
                    );
                    assert_eq!(
                        row.try_get::<Option<Vec<u8>>, _>("target_id").unwrap(),
                        None
                    );
                }
                "run" => {
                    assert_eq!(
                        row.try_get::<Option<i64>, _>("target_rowid").unwrap(),
                        Some(scheduled.run.rowid)
                    );
                    assert_eq!(
                        row.try_get::<Option<Vec<u8>>, _>("target_id").unwrap(),
                        Some(scheduled.run.run_id.to_vec())
                    );
                }
                "status" => {
                    assert_eq!(row.try_get::<Option<i64>, _>("target_rowid").unwrap(), None);
                    assert_eq!(
                        row.try_get::<Option<Vec<u8>>, _>("target_id").unwrap(),
                        Some(scheduled.run.run_id.to_vec())
                    );
                }
                other => panic!("unexpected child link kind {other}"),
            }
        }
        let scheduled_children: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox WHERE kind='schedule_run' AND id<>?",
        )
        .bind(sql_schedule_id(&facts.authority).unwrap())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let child_runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE run_id=?")
                .bind(scheduled.run.run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let reservations: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id=? AND event_id=?",
        )
        .bind(function_id)
        .bind(&evidence.generated_events[256].external_id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let sealed: i64 =
            sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(scheduled_children, 1);
        assert_eq!(child_runs, 1);
        assert_eq!(reservations, 1);
        assert_eq!(sealed, 1, "the authentic V2 child seals the V32 sidecar");
        tx.commit().await.unwrap();

        sqlx::query("UPDATE functions SET config='{}',archived_at=1 WHERE id=?")
            .bind(function_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id=?")
            .bind(function_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        crate::compact_terminal_evidence::validate_v32_compact_receipt_in(
            &mut connection,
            &terminal_view,
        )
        .await
        .unwrap();
        crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &terminal_view)
            .await
            .unwrap();
        let scheduled_children_after_replay: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox WHERE kind='schedule_run' AND id<>?",
        )
        .bind(sql_schedule_id(&facts.authority).unwrap())
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        let child_runs_after_replay: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE run_id=?")
                .bind(scheduled.run.run_id.as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let child_links_after_replay: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links WHERE receipt_run_id=? AND role=?",
        )
        .bind(run_id.as_slice())
        .bind(&role)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        let reservations_after_replay: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id=? AND event_id=?",
        )
        .bind(function_id)
        .bind(&evidence.generated_events[256].external_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(scheduled_children_after_replay, 1);
        assert_eq!(child_runs_after_replay, 1);
        assert_eq!(child_links_after_replay, 3);
        assert_eq!(
            reservations_after_replay, 0,
            "replay uses retained evidence after dedupe removal"
        );
        for generated in &evidence.generated_events {
            let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE internal_id=?")
                .bind(generated.internal_id.as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            assert_eq!(rows, 1, "receipt replay does not duplicate generated rows");
        }
        let sidecars_after_replay: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(
            sidecars_after_replay, 1,
            "replay does not duplicate sealed evidence"
        );
    }

    #[derive(Clone)]
    struct NestedLineageSdkState {
        requests: std::sync::Arc<std::sync::Mutex<Vec<Value>>>,
    }

    async fn nested_lineage_sdk(
        axum::extract::State(state): axum::extract::State<NestedLineageSdkState>,
        body: axum::body::Bytes,
    ) -> axum::http::Response<axum::body::Body> {
        state
            .requests
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&body).unwrap());
        axum::http::Response::builder()
            .status(axum::http::StatusCode::PARTIAL_CONTENT)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .header("x-inngest-sdk", "inngest-js:v4.3.0")
            .header("x-inngest-req-version", "2")
            .body(axum::body::Body::from(
                r#"[{"op":"DeferAdd","id":"nested-lineage-deferred","userland":{"id":"scheduleLater"},"opts":{"fn_slug":"nested-grandchild","input":{"value":73},"meta":{"sessions":{"tenant":"session-1"}}}},{"op":"RunComplete","data":{"ok":true,"value":73}}]"#,
            ))
            .unwrap()
    }

    #[tokio::test]
    async fn nested_v2_lineage_streams_lifecycle_and_deferred_events_without_rematching() {
        let inner =
            nested_v2_lineage_streams_lifecycle_and_deferred_events_without_rematching_inner();
        // Keep the wide nested-lineage integration future off the test thread stack.
        Box::pin(inner).await;
    }

    async fn nested_v2_lineage_streams_lifecycle_and_deferred_events_without_rematching_inner() {
        let (_dir, pool) = super::super::super::tests::database().await;
        crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
        let dispatch_valkey = TerminalJournalValkey::start().await;
        let dispatch_connection = redis::Client::open(format!(
            "redis://:{}@{}/",
            dispatch_valkey.config.password, dispatch_valkey.config.address
        ))
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
        let dispatch_state_keys = native_step_state::run_state::RunStateKeys::default();
        let dispatch_queue_keys = native_step_state::queue_store::QueueKeys {
            prefix: "r008-versioned-dispatch".into(),
        };
        let dispatch_queue = native_step_state::queue_store::QueueStore::new_direct(
            dispatch_connection.clone(),
            dispatch_queue_keys.clone(),
        );
        let dispatch_consumer =
            crate::schedule_dispatch::direct::DirectScheduleConsumer::new_with_keys(
                pool.clone(),
                dispatch_connection.clone(),
                dispatch_state_keys.clone(),
                dispatch_queue_keys.clone(),
            );
        let sdk_requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sdk_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sdk_address = sdk_listener.local_addr().unwrap();
        let sdk_app = axum::Router::new()
            .route("/serve", axum::routing::post(nested_lineage_sdk))
            .with_state(NestedLineageSdkState {
                requests: sdk_requests.clone(),
            });
        let sdk_server = tokio::spawn(async move {
            axum::serve(sdk_listener, sdk_app).await.unwrap();
        });
        let mut root_clock = dispatch_connection.clone();
        let (root_seconds, root_micros): (i64, i64) = redis::cmd("TIME")
            .query_async(&mut root_clock)
            .await
            .unwrap();
        let root_now = root_seconds * 1_000 + root_micros / 1_000 - 60_000;
        let (_root_terminal, root_view) = wide_terminal_v2_fixture(&pool, 129, root_now).await;
        let root_run = root_view.source().run_id;
        assert_eq!(root_view.generated_count(), 258);
        assert_eq!(
            serde_json::from_str::<Value>(
                &root_view
                    .generated_at(256)
                    .unwrap()
                    .unwrap()
                    .delivery_event_json,
            )
            .unwrap()["name"],
            "inngest/function.finished",
        );
        let root_outbox_id = match &root_view.source().authority {
            SourceAuthority::Schedule { outbox_id } => *outbox_id,
            _ => panic!("the root fixture is schedule-owned"),
        };
        let child_app = "00000000-0000-4000-c000-000000000041";
        let child_function = "11111111-1111-4111-a111-111111111141";
        insert_v2_test_function(
            &pool,
            child_app,
            child_function,
            "serve",
            "inngest/function.finished",
            "nested-child",
            None,
        )
        .await;
        let child_function_config: String =
            sqlx::query_scalar("SELECT config FROM functions WHERE id=?")
                .bind(child_function)
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut child_function_config: Value =
            serde_json::from_str(&child_function_config).unwrap();
        child_function_config["triggers"][0]["expression"] =
            json!("event.data.event.data.ordinal == 128");
        child_function_config["steps"][0]["uri"] = json!(format!("http://{sdk_address}/serve"));
        sqlx::query("UPDATE functions SET config=? WHERE id=?")
            .bind(child_function_config.to_string())
            .bind(child_function)
            .execute(&pool)
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        Box::pin(
            crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
                &mut tx, &root_view, root_now, false,
            ),
        )
        .await
        .unwrap();
        let root_evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(root_run.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let root_evidence =
            CompactMatchEvidenceV2::from_bounded_bytes(root_evidence_bytes.as_bytes()).unwrap();
        let root_child = root_evidence
            .matches
            .iter()
            .find(|decision| {
                decision.function_id == child_function && decision.generated_index == 256
            })
            .expect("the full-width lifecycle event selected the nested child");
        let CompactMatchDispositionV2::Scheduled {
            scheduled: root_schedule,
        } = &root_child.disposition
        else {
            panic!("the root terminal schedules one V2 child");
        };
        let child_run = root_schedule.run.run_id;
        let child_run_id = intake::ulid_string(&child_run);
        let child_outbox_id = root_schedule.outbox.id;
        tx.commit().await.unwrap();

        let root_owner: String = sqlx::query_scalar(
            "SELECT owner FROM native_run_owners WHERE run_id=? AND outbox_id=?",
        )
        .bind(intake::ulid_string(&root_run))
        .bind(root_outbox_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(root_owner, "direct");

        sqlx::query("UPDATE functions SET config='{}',archived_at=1 WHERE id=?")
            .bind(child_function)
            .execute(&mut *connection)
            .await
            .unwrap();
        let mut dispatch_clock = dispatch_connection.clone();
        let (dispatch_seconds, dispatch_micros): (i64, i64) = redis::cmd("TIME")
            .query_async(&mut dispatch_clock)
            .await
            .unwrap();
        let dispatch_now = dispatch_seconds * 1_000 + dispatch_micros / 1_000;
        let not_due = intake::sqlite_timestamp(dispatch_now + 60_000);
        let due_now = intake::sqlite_timestamp(dispatch_now - 5_000);
        sqlx::query("UPDATE native_outbox SET available_at=? WHERE kind='schedule_run'")
            .bind(&not_due)
            .execute(&mut *connection)
            .await
            .unwrap();

        // A public V1 row starts in the untouched legacy owner state. The
        // active consumer proves the real direct owner adoption and queues it
        // before this same consumer dispatches the sealed V2 child below.
        let root_source =
            VersionedScheduleSource::from_bytes(root_view.source().source_payload.as_bytes())
                .unwrap();
        let legacy_run = intake::random_ulid(dispatch_now).unwrap();
        let legacy_event_internal = intake::random_ulid(dispatch_now + 1).unwrap();
        let legacy_run_id = intake::ulid_string(&legacy_run);
        let legacy_event_internal_id = intake::ulid_string(&legacy_event_internal);
        let legacy_source = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: legacy_run_id.clone(),
                function_id: "33333333-3333-4333-a333-333333333343".into(),
                account_id: root_source.identity().account_id.clone(),
                env_id: root_source.identity().env_id.clone(),
                app_id: "00000000-0000-4000-c000-000000000044".into(),
            },
            internal_event_id: legacy_event_internal_id,
            function: ScheduleFunction {
                version: 3,
                name: "legacy owner adoption".into(),
                slug: "legacy/owner-adoption".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://127.0.0.1:9999/legacy-owner-adoption".into(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "legacy-owner-adoption-event".into(),
                name: "test/legacy-owner-adoption".into(),
                data: json!({"from": "legacy"}),
                ts: dispatch_now,
                v: None,
                user: json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: dispatch_now,
            scheduled_at_ms: dispatch_now + 1_000,
            batch: None,
        };
        let legacy_payload = String::from_utf8(
            native_step_state::schedule::ScheduleSource::PublicV1(legacy_source.clone())
                .to_bytes()
                .unwrap(),
        )
        .unwrap();
        let legacy_outbox_id = sqlx::query(
            "INSERT INTO native_outbox
             (account_id,workspace_id,dedupe_key,kind,payload,available_at)
             VALUES(?,?,?,'schedule_run',?,?)",
        )
        .bind(&legacy_source.identity.account_id)
        .bind(&legacy_source.identity.env_id)
        .bind(format!("schedule:{legacy_run_id}"))
        .bind(&legacy_payload)
        .bind(&due_now)
        .execute(&mut *connection)
        .await
        .unwrap()
        .last_insert_rowid();
        assert_eq!(
            Box::pin(dispatch_consumer.dispatch_next()).await.unwrap(),
            crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied {
                outbox_id: legacy_outbox_id,
            }
        );
        let legacy_owner: String = sqlx::query_scalar(
            "SELECT owner FROM native_run_owners WHERE run_id=? AND outbox_id=?",
        )
        .bind(&legacy_run_id)
        .bind(legacy_outbox_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(legacy_owner, "direct");
        let legacy_attempts: i64 =
            sqlx::query_scalar("SELECT attempts FROM native_outbox WHERE id=?")
                .bind(legacy_outbox_id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(legacy_attempts, 1);

        sqlx::query("UPDATE native_outbox SET available_at=? WHERE kind='schedule_run'")
            .bind(&not_due)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET available_at=? WHERE id=?")
            .bind(&due_now)
            .bind(child_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        let child_claim = crate::schedule_store::claim_next_direct(&pool, dispatch_now)
            .await
            .unwrap()
            .expect("the real direct claim adopts the generated V2 child");
        assert_eq!(child_claim.id, child_outbox_id);
        assert!(child_claim.prepared.is_some());
        let child_source_for_dispatch =
            VersionedScheduleSource::from_bytes(child_claim.source_payload.as_bytes()).unwrap();
        let child_owner_after_adoption: String = sqlx::query_scalar(
            "SELECT owner FROM native_run_owners WHERE run_id=? AND outbox_id=?",
        )
        .bind(&child_run_id)
        .bind(child_outbox_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(child_owner_after_adoption, "direct");

        let mut queue_count_connection = dispatch_connection.clone();
        let queue_items_before_dispatch: i64 = redis::cmd("HLEN")
            .arg(dispatch_queue_keys.queue_item())
            .query_async(&mut queue_count_connection)
            .await
            .unwrap();
        assert_eq!(queue_items_before_dispatch, 1);
        macro_rules! assert_no_native_writes {
            ($identity:expr, $queue_items_before:expr) => {{
                let mut state_key_connection = dispatch_connection.clone();
                let state_key_count: i64 = redis::cmd("EXISTS")
                    .arg(dispatch_state_keys.metadata(&$identity.run_id))
                    .arg(dispatch_state_keys.events(&$identity.function_id, &$identity.run_id))
                    .arg(dispatch_state_keys.actions(&$identity.function_id, &$identity.run_id))
                    .arg(dispatch_state_keys.inputs(&$identity.function_id, &$identity.run_id))
                    .arg(dispatch_state_keys.pending(&$identity.function_id, &$identity.run_id))
                    .arg(dispatch_state_keys.stack(&$identity.run_id))
                    .arg(dispatch_state_keys.run_fence(&$identity.run_id))
                    .query_async(&mut state_key_connection)
                    .await
                    .unwrap();
                assert_eq!(
                    state_key_count, 0,
                    "rejected source wrote no run-state keys"
                );
                let mut queue_check_connection = dispatch_connection.clone();
                let queue_items: i64 = redis::cmd("HLEN")
                    .arg(dispatch_queue_keys.queue_item())
                    .query_async(&mut queue_check_connection)
                    .await
                    .unwrap();
                assert_eq!(
                    queue_items, $queue_items_before,
                    "rejected source wrote no queue item"
                );
            }};
        }

        let mut tenant_tampered = child_claim.clone();
        tenant_tampered.account_id = "99999999-9999-4999-8999-999999999991".into();
        assert!(matches!(
            dispatch_consumer
                .dispatch_claim_versioned_for_test(tenant_tampered, false)
                .await,
            Err(crate::schedule_dispatch::direct::DirectScheduleError::InvalidSource)
        ));
        assert_no_native_writes!(
            child_source_for_dispatch.identity(),
            queue_items_before_dispatch
        );

        let mut source_tampered = child_claim.clone();
        source_tampered.source_payload.push(' ');
        assert!(matches!(
            dispatch_consumer
                .dispatch_claim_versioned_for_test(source_tampered, false)
                .await,
            Err(crate::schedule_dispatch::direct::DirectScheduleError::InvalidSource)
        ));
        assert_no_native_writes!(
            child_source_for_dispatch.identity(),
            queue_items_before_dispatch
        );

        let mut provenance_tampered = child_claim.clone();
        let mut changed_source = InternalSourceVersionedV2::from_bytes(
            child_claim.source_payload.as_bytes(),
            &digest(child_claim.source_payload.as_bytes()),
        )
        .unwrap();
        let TerminalProvenanceWire::V2(provenance) = &mut changed_source.provenance else {
            panic!("the generated child carries V2 provenance");
        };
        provenance.terminal_sha256 = "0".repeat(64);
        provenance_tampered.source_payload =
            String::from_utf8(changed_source.to_bytes().unwrap()).unwrap();
        assert!(matches!(
            dispatch_consumer
                .dispatch_claim_versioned_for_test(provenance_tampered, false)
                .await,
            Err(crate::schedule_dispatch::direct::DirectScheduleError::InvalidSource)
        ));
        assert_no_native_writes!(
            child_source_for_dispatch.identity(),
            queue_items_before_dispatch
        );

        let stored_witness_payload = child_claim.prepared.as_ref().unwrap().payload();
        let stored_witness_value: Value = serde_json::from_str(stored_witness_payload).unwrap();
        let alternate_prepared_at = stored_witness_value["generated"]["prepared_at_ms"]
            .as_i64()
            .unwrap()
            + 1;
        let alternate_witness = native_step_state::schedule::prepare_source_versioned(
            &child_source_for_dispatch,
            alternate_prepared_at,
        )
        .unwrap();
        let mut retained_witness_tampered = child_claim.clone();
        retained_witness_tampered.prepared = Some(crate::schedule_store::PreparedWitness::new(
            String::from_utf8(alternate_witness.as_bytes().to_vec()).unwrap(),
        ));
        assert!(matches!(
            dispatch_consumer
                .dispatch_claim_versioned_for_test(retained_witness_tampered, false)
                .await,
            Err(crate::schedule_dispatch::direct::DirectScheduleError::InvalidWitness)
        ));
        assert_no_native_writes!(
            child_source_for_dispatch.identity(),
            queue_items_before_dispatch
        );
        let witness_before_dispatch: Option<String> =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=?")
                .bind(child_outbox_id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert!(
            witness_before_dispatch.is_some(),
            "the rejected claim cannot replace the sealed witness"
        );
        assert!(
            sdk_requests.lock().unwrap().is_empty(),
            "tampered claims do not reach the pinned child SDK"
        );

        // The legacy ownership proof above leaves its real start item queued;
        // remove that unrelated fixture work so this consumer leases the V2 child.
        let (legacy_prepared_payload, legacy_prepared_sha256): (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
                .bind(legacy_outbox_id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let legacy_witness = PreparedScheduleV1::from_bytes_versioned(
            legacy_prepared_payload.as_bytes(),
            &legacy_prepared_sha256,
        )
        .unwrap();
        dispatch_queue
            .remove_item(
                &legacy_source.identity.function_id,
                legacy_witness.item_id(),
            )
            .await
            .unwrap();
        assert!(dispatch_queue.load(legacy_witness.item_id()).await.is_err());

        sqlx::query("UPDATE native_outbox SET claim_until_ms=0 WHERE id=?")
            .bind(child_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        assert!(matches!(
            dispatch_consumer
                .with_versioned_test_source_mode(true)
                .dispatch_next()
                .await,
            Err(crate::schedule_dispatch::direct::DirectScheduleError::InjectedCrashAfterState)
        ));
        let prepared_after_crash: (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
                .bind(child_outbox_id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let adopted_witness = PreparedScheduleV1::from_bytes_versioned(
            prepared_after_crash.0.as_bytes(),
            &prepared_after_crash.1,
        )
        .unwrap();
        let adopted_item_id = adopted_witness.item_id().to_owned();
        let dispatch_state = native_step_state::run_state::RunStateStore::new_direct(
            dispatch_connection.clone(),
            dispatch_state_keys.clone(),
        );
        assert!(
            dispatch_state
                .load_state(&intake::ulid_string(&child_run))
                .await
                .is_ok()
        );
        assert!(dispatch_queue.load(&adopted_item_id).await.is_err());
        sqlx::query("UPDATE native_outbox SET claim_until_ms=0 WHERE id=?")
            .bind(child_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        let restarted_consumer =
            crate::schedule_dispatch::direct::DirectScheduleConsumer::new_with_keys(
                pool.clone(),
                dispatch_connection.clone(),
                dispatch_state_keys.clone(),
                dispatch_queue_keys.clone(),
            );
        assert_eq!(
            restarted_consumer
                .with_versioned_test_source_mode(false)
                .dispatch_next()
                .await
                .unwrap(),
            crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied {
                outbox_id: child_outbox_id,
            }
        );
        let queue_receipt = dispatch_queue.load(&adopted_item_id).await.unwrap();
        assert_eq!(queue_receipt.id, adopted_item_id);
        let (expected_state, expected_item, expected_job_id) =
            crate::schedule_dispatch::direct::build_direct_inputs_versioned_for_test(
                child_claim.source_payload.as_bytes(),
                prepared_after_crash.0.as_bytes(),
                &prepared_after_crash.1,
            )
            .unwrap();
        let mut expected_data = expected_item;
        expected_data.job_id = Some(adopted_item_id.clone());
        expected_data.attempt = queue_receipt.data.attempt;
        assert_eq!(
            serde_json::to_value(&expected_data).unwrap(),
            serde_json::to_value(&queue_receipt.data).unwrap()
        );
        let mut raw_queue_connection = dispatch_connection.clone();
        let raw_queue_item: String = redis::cmd("HGET")
            .arg(dispatch_queue_keys.queue_item())
            .arg(&adopted_item_id)
            .query_async(&mut raw_queue_connection)
            .await
            .unwrap();
        let mut expected_queue_receipt = queue_receipt.clone();
        expected_queue_receipt.data = expected_data;
        assert_eq!(
            raw_queue_item,
            serde_json::to_string(&expected_queue_receipt).unwrap(),
            "the queue stores the exact witnessed start item bytes"
        );
        assert_eq!(
            adopted_item_id,
            native_step_state::queue_item::hash_id(&expected_job_id)
        );
        assert_eq!(
            expected_state.identifier.run_id,
            child_source_for_dispatch.identity().run_id
        );
        assert_eq!(
            dispatch_queue
                .run_jobs(&child_run_id, &child_source_for_dispatch.identity().env_id)
                .await
                .unwrap()
                .len(),
            1,
            "retry after the state-to-queue crash enqueues one item"
        );
        assert_eq!(
            restarted_consumer
                .with_versioned_test_source_mode(false)
                .dispatch_next()
                .await
                .unwrap(),
            crate::schedule_dispatch::direct::DirectScheduleOutcome::Idle
        );

        let grandchild_app = "00000000-0000-4000-c000-000000000042";
        let grandchild_function = "22222222-2222-4222-a222-222222222242";
        insert_v2_test_function(
            &pool,
            grandchild_app,
            grandchild_function,
            "serve",
            "inngest/deferred.schedule",
            "nested-grandchild",
            None,
        )
        .await;

        let (child_payload, child_prepared_payload, child_prepared_sha256): (
            String,
            String,
            String,
        ) = sqlx::query_as(
            "SELECT payload,prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?",
        )
        .bind(child_outbox_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        let child_source = VersionedScheduleSource::from_bytes(child_payload.as_bytes()).unwrap();
        assert_eq!(
            child_source.function().step_uri,
            format!("http://{sdk_address}/serve"),
            "the SDK URI is pinned before the child source is projected"
        );
        let child_witness = PreparedScheduleV1::from_bytes_versioned(
            child_prepared_payload.as_bytes(),
            &child_prepared_sha256,
        )
        .unwrap();
        let child_facts = SourceFacts {
            authority: SourceAuthority::Schedule {
                outbox_id: child_outbox_id,
            },
            run_id: crate::run_status::ulid_bytes(child_source.identity().run_id.as_str()).unwrap(),
            source_payload: child_payload.clone(),
            source_sha256: digest(child_payload.as_bytes()),
            schedule_sha256: child_witness.digest().to_owned(),
        };
        let child_run_id = intake::ulid_string(&child_run);
        drop(connection);
        let child_executor = crate::executor::Executor {
            state: native_step_state::run_state::RunStateStore::new_direct(
                dispatch_connection.clone(),
                dispatch_state_keys.clone(),
            ),
            queue: dispatch_queue.clone(),
            pauses: native_step_state::pause_store::PauseStore::new_direct(
                dispatch_connection.clone(),
                native_step_state::pause_store::PauseKeys::default(),
            ),
        };
        let child_adapter = crate::direct_worker::DirectRequestAdapter::new(
            pool.clone(),
            child_executor,
            sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
            b"r008-direct-worker-test-key",
        );
        let child_finalizer =
            crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalFinalizer::new_with_keyspaces(
                pool.clone(),
                dispatch_connection.clone(),
                dispatch_queue_keys.clone(),
                dispatch_state_keys.clone(),
                native_step_state::pause_store::PauseKeys::default(),
            );
        let child_retained = std::sync::Arc::new(
            child_finalizer
                .retain_versioned_v2_for_test(&child_facts)
                .await
                .unwrap(),
        );
        let child_facts_for_worker = child_retained.clone();
        let pending_finalizer = child_finalizer.clone();
        let (terminal_tx, mut terminal_rx) =
            tokio::sync::mpsc::unbounded_channel::<Result<TerminalPayloadView, String>>();
        let child_callback =
            move |info: native_step_state::queue_consumer::RunInfo,
                  item: native_step_state::queue_item::Item| {
                let adapter = child_adapter.clone();
                let finalizer = child_finalizer.clone();
                let retained = child_facts_for_worker.clone();
                let terminal_tx = terminal_tx.clone();
                async move {
                    use native_step_state::queue_consumer::{Retry, RunError};

                    let cached_proofs = retained
                        .internal
                        .as_ref()
                        .map(|internal| internal.generated_receipt_proofs())
                        .unwrap_or(&[]);
                    let adapter_result = adapter
                        .handle_versioned_with_generated_proofs_for_test(
                            info.clone(),
                            item.clone(),
                            cached_proofs,
                        )
                        .await;
                    let result = match adapter_result {
                        Ok(crate::direct_worker::DirectRunOutcome::Completed {
                            output,
                            history_result,
                            ..
                        }) => {
                            let output = match output {
                                sdk_transport::sdk_response::ParsedOutput::Empty => {
                                    TerminalOutputV1::Empty
                                }
                                sdk_transport::sdk_response::ParsedOutput::Object(raw) => {
                                    match String::from_utf8(raw) {
                                        Ok(raw) => TerminalOutputV1::Object(raw),
                                        Err(_) => {
                                            let error =
                                                "SDK object output was not UTF-8".to_owned();
                                            let _ = terminal_tx.send(Err(error.clone()));
                                            return Err(RunError::new(Retry::Always, error));
                                        }
                                    }
                                }
                                sdk_transport::sdk_response::ParsedOutput::RawJson(raw) => {
                                    match String::from_utf8(raw) {
                                        Ok(raw) => TerminalOutputV1::RawJson(raw),
                                        Err(_) => {
                                            let error = "SDK JSON output was not UTF-8".to_owned();
                                            let _ = terminal_tx.send(Err(error.clone()));
                                            return Err(RunError::new(Retry::Always, error));
                                        }
                                    }
                                }
                                sdk_transport::sdk_response::ParsedOutput::Text(text) => {
                                    TerminalOutputV1::Text(text)
                                }
                            };
                            Box::pin(finalizer.finish_versioned_v2_claimed_for_test(
                                &info,
                                &item,
                                &retained,
                                output,
                                history_result,
                            ))
                            .await
                            .map_err(|error| error.to_string())
                        }
                        Ok(_) => Err("the child SDK request did not complete".into()),
                        Err(error) => Err(error.message),
                    };
                    let callback_error = result
                        .as_ref()
                        .err()
                        .cloned()
                        .map(|message| RunError::new(Retry::Always, message));
                    let _ = terminal_tx.send(result);
                    callback_error.map_or(Ok(()), Err)
                }
            };
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let child_consumer = tokio::spawn(native_step_state::queue_consumer::consume(
            dispatch_queue.clone(),
            native_step_state::queue_consumer::ConsumerOptions {
                workers: 5,
                partition_workers: 1,
                poll_tick: std::time::Duration::from_millis(10),
                peek_min: 10,
                peek_max: 20,
                sequential: false,
                scavenger: false,
                retry_interval: Some(std::time::Duration::from_millis(10)),
                ..native_step_state::queue_consumer::ConsumerOptions::default()
            },
            child_callback,
            async move {
                let _ = shutdown_rx.await;
            },
        ));
        let terminal_result =
            tokio::time::timeout(std::time::Duration::from_secs(8), terminal_rx.recv()).await;
        let _ = shutdown_tx.send(());
        tokio::time::timeout(std::time::Duration::from_secs(4), child_consumer)
            .await
            .expect("nested V2 queue consumer did not stop")
            .unwrap()
            .unwrap();
        let child_view = terminal_result
            .expect("the pinned child SDK did not return a terminal result")
            .expect("the child worker or terminal finalizer failed")
            .expect("the queue consumer closed before the child completed");
        let child_finished_at = child_view.finished_at_ms();
        assert_eq!(sdk_requests.lock().unwrap().len(), 1);
        assert_eq!(
            sdk_requests.lock().unwrap()[0]["ctx"]["run_id"],
            child_run_id
        );
        assert_eq!(
            child_view.output(),
            &TerminalOutputV1::RawJson(r#"{"ok":true,"value":73}"#.into())
        );
        assert!(child_view.history_result().is_some());
        let deferred_ids = [child_view
            .generated_at(0)
            .unwrap()
            .unwrap()
            .external_id
            .clone()];
        assert_eq!(
            deferred_ids[0],
            crate::run_trace::defer_event_id(&child_run_id, "nested-lineage-deferred").unwrap()
        );
        let mut connection = pool.acquire().await.unwrap();
        let generated_names = (0..child_view.generated_count())
            .map(|index| {
                let event = child_view
                    .generated_at(u16::try_from(index).unwrap())
                    .unwrap()
                    .unwrap();
                serde_json::from_str::<Value>(&event.delivery_event_json).unwrap()["name"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>();
        assert_eq!(generated_names, ["inngest/deferred.schedule"]);
        assert_eq!(child_source.identity().run_id, child_run_id);
        let retained_child_receipt =
            crate::operation_store::retained_source_versioned_v2_receipt_for_test_in(
                &mut connection,
                &child_facts,
            )
            .await
            .expect("the receipt adapter retains full-width V2 provenance");
        assert!(retained_child_receipt.versioned.is_some());
        let retained_child = crate::operation_store::retained_source_versioned_v2_for_test_in(
            &mut connection,
            &child_facts,
        )
        .await
        .expect("full-width V2 provenance is retained without narrowing");
        let retained_child_wire = InternalSourceVersionedV2::from_bytes(
            child_payload.as_bytes(),
            &digest(child_payload.as_bytes()),
        )
        .unwrap();
        assert!(matches!(
            retained_child_wire.provenance,
            TerminalProvenanceWire::V2(ref provenance) if provenance.generated_index == 256
        ));
        assert!(retained_child.versioned.is_some());
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let child_evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(child_run.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let child_evidence =
            CompactMatchEvidenceV2::from_bounded_bytes(child_evidence_bytes.as_bytes()).unwrap();
        let child_status: String =
            sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=?")
                .bind(child_run.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(child_status, "completed");
        assert_eq!(child_evidence.generated_events.len(), 1);
        let grandchild_decision = child_evidence
            .matches
            .iter()
            .find(|decision| {
                decision.function_id == grandchild_function && decision.generated_index == 0
            })
            .expect("the nested deferred event is retained at its exact index");
        let CompactMatchDispositionV2::Scheduled {
            scheduled: grandchild_schedule,
        } = &grandchild_decision.disposition
        else {
            panic!("the deferred event schedules the grandchild");
        };
        let grandchild_outbox_id = grandchild_schedule.outbox.id;
        let grandchild_run = grandchild_schedule.run.run_id;
        tx.commit().await.unwrap();

        let (grandchild_payload,): (String,) =
            sqlx::query_as("SELECT payload FROM native_outbox WHERE id=?")
                .bind(grandchild_outbox_id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let mut grandchild_dispatch_clock = dispatch_connection.clone();
        let (grandchild_dispatch_seconds, grandchild_dispatch_micros): (i64, i64) =
            redis::cmd("TIME")
                .query_async(&mut grandchild_dispatch_clock)
                .await
                .unwrap();
        let grandchild_dispatch_now =
            grandchild_dispatch_seconds * 1_000 + grandchild_dispatch_micros / 1_000;
        let grandchild_not_due = intake::sqlite_timestamp(grandchild_dispatch_now + 60_000);
        let grandchild_due_now = intake::sqlite_timestamp(grandchild_dispatch_now - 5_000);
        sqlx::query("UPDATE native_outbox SET available_at=? WHERE kind='schedule_run'")
            .bind(&grandchild_not_due)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET available_at=? WHERE id=?")
            .bind(&grandchild_due_now)
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE functions SET config='{}',archived_at=1 WHERE id=?")
            .bind(grandchild_function)
            .execute(&mut *connection)
            .await
            .unwrap();
        let grandchild_source_for_dispatch =
            VersionedScheduleSource::from_bytes(grandchild_payload.as_bytes()).unwrap();
        let mut queue_count_connection = dispatch_connection.clone();
        let queue_items_before_grandchild: i64 = redis::cmd("HLEN")
            .arg(dispatch_queue_keys.queue_item())
            .query_async(&mut queue_count_connection)
            .await
            .unwrap();
        let root_terminal_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(root_run.as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let finalizations_guard: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='native_finalizations_receipt_immutable'",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        let terminal_update_guard: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='native_terminal_receipt_update'",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        sqlx::query("DROP TRIGGER native_finalizations_receipt_immutable")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER native_terminal_receipt_update")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE native_finalizations SET payload=? WHERE run_id=?")
            .bind(format!("{root_terminal_payload} "))
            .bind(root_run.as_slice())
            .execute(&mut *connection)
            .await
            .unwrap();
        let retained_grandchild_source: String =
            sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=?")
                .bind(grandchild_outbox_id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(retained_grandchild_source, grandchild_payload);
        assert!(matches!(
            dispatch_consumer
                .with_versioned_test_source_mode(false)
                .dispatch_next()
                .await,
            Err(crate::schedule_dispatch::direct::DirectScheduleError::InvalidSource)
        ));
        assert_no_native_writes!(
            grandchild_source_for_dispatch.identity(),
            queue_items_before_grandchild
        );
        sqlx::query("UPDATE native_finalizations SET payload=? WHERE run_id=?")
            .bind(&root_terminal_payload)
            .bind(root_run.as_slice())
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(finalizations_guard.clone()))
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(terminal_update_guard.clone()))
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET claim_until_ms=0 WHERE id=?")
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        assert_eq!(
            restarted_consumer
                .with_versioned_test_source_mode(false)
                .dispatch_next()
                .await
                .unwrap(),
            crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied {
                outbox_id: grandchild_outbox_id,
            }
        );
        let lineage = crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
            &mut connection,
            &grandchild_payload,
            grandchild_outbox_id,
            2,
        )
        .await
        .expect("the verifier walks grandchild to child to the public root");
        assert_eq!(lineage.len(), 2);
        assert_eq!(
            lineage[0].child_run_id,
            intake::ulid_string(&grandchild_run)
        );
        assert_eq!(lineage[0].parent_run_id, child_run_id);
        assert_eq!(lineage[0].generated_index, 0);
        assert_eq!(
            lineage[0].event_rowid,
            child_evidence.generated_events[0].rowid
        );
        assert_eq!(lineage[0].external_event_id, deferred_ids[0]);
        assert_eq!(
            lineage[0].internal_event_id,
            child_view.generated_at(0).unwrap().unwrap().internal_id
        );
        assert_eq!(lineage[0].function_id, grandchild_function);
        assert_eq!(lineage[0].selected_run_id, grandchild_run);
        assert_eq!(lineage[0].selected_outbox_id, grandchild_outbox_id);
        assert_eq!(lineage[0].parent_terminal_sha256, child_view.digest());
        assert_eq!(lineage[0].parent_status, child_view.status().as_str());
        assert_eq!(lineage[1].child_run_id, child_run_id);
        assert_eq!(lineage[1].parent_run_id, intake::ulid_string(&root_run));
        assert_eq!(lineage[1].generated_index, 256);
        assert_eq!(
            lineage[1].event_rowid,
            root_evidence.generated_events[256].rowid
        );
        assert_eq!(lineage[1].function_id, child_function);
        assert_eq!(lineage[1].selected_run_id, child_run);
        assert_eq!(lineage[1].selected_outbox_id, child_outbox_id);
        assert_eq!(lineage[1].parent_terminal_sha256, root_view.digest());
        assert_eq!(lineage[1].parent_status, root_view.status().as_str());
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                &mut connection,
                &grandchild_payload,
                grandchild_outbox_id,
                1,
            )
            .await
            .is_err(),
            "one edge of budget cannot accept the two-edge chain"
        );

        let child_owner: String = sqlx::query_scalar(
            "SELECT owner FROM native_run_owners WHERE run_id=? AND outbox_id=?",
        )
        .bind(&child_run_id)
        .bind(child_outbox_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(child_owner, "direct");
        let grandchild_run_id = intake::ulid_string(&grandchild_run);
        let grandchild_owner: String = sqlx::query_scalar(
            "SELECT owner FROM native_run_owners WHERE run_id=? AND outbox_id=?",
        )
        .bind(&grandchild_run_id)
        .bind(grandchild_outbox_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(grandchild_owner, "direct");
        let root_owner_run_id = intake::ulid_string(&root_run);
        for (owner_run_id, owner_outbox_id) in [
            (grandchild_run_id.as_str(), grandchild_outbox_id),
            (child_run_id.as_str(), child_outbox_id),
            (root_owner_run_id.as_str(), root_outbox_id),
        ] {
            let mut corrupted = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
            sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
                .execute(&mut *corrupted)
                .await
                .unwrap();
            sqlx::query(
                "UPDATE native_run_owners SET owner='legacy' WHERE run_id=? AND outbox_id=?",
            )
            .bind(owner_run_id)
            .bind(owner_outbox_id)
            .execute(&mut *corrupted)
            .await
            .unwrap();
            assert!(
                crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                    &mut corrupted,
                    &grandchild_payload,
                    grandchild_outbox_id,
                    2,
                )
                .await
                .is_err(),
                "a changed owner without matching ownership evidence fails closed",
            );
            corrupted.rollback().await.unwrap();
        }
        for (owner_run_id, owner_outbox_id) in [
            (grandchild_run_id.as_str(), grandchild_outbox_id),
            (child_run_id.as_str(), child_outbox_id),
        ] {
            let mut missing_owner = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
            sqlx::query("DROP TRIGGER native_run_owners_delete_guard")
                .execute(&mut *missing_owner)
                .await
                .unwrap();
            let deleted_owner =
                sqlx::query("DELETE FROM native_run_owners WHERE run_id=? AND outbox_id=?")
                    .bind(owner_run_id)
                    .bind(owner_outbox_id)
                    .execute(&mut *missing_owner)
                    .await
                    .unwrap()
                    .rows_affected();
            assert_eq!(deleted_owner, 1);
            assert!(
                crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                    &mut missing_owner,
                    &grandchild_payload,
                    grandchild_outbox_id,
                    2,
                )
                .await
                .is_err(),
                "every visited run must retain its exact owner",
            );
            missing_owner.rollback().await.unwrap();
        }

        let (grandchild_prepared_payload, grandchild_prepared_sha256): (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
                .bind(grandchild_outbox_id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let original_account = grandchild_schedule.outbox.account_id.clone();
        let original_workspace = grandchild_schedule.outbox.workspace_id.clone();
        // Simulate out of band storage corruption after sealing; the normal
        // immutable triggers remain active in production.
        sqlx::query("DROP TRIGGER native_terminal_source_update")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER native_outbox_source_immutable")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER native_finalizations_receipt_immutable")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER native_terminal_receipt_update")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET account_id=? WHERE id=?")
            .bind("99999999-9999-4999-8999-999999999999")
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                &mut connection,
                &grandchild_payload,
                grandchild_outbox_id,
                2,
            )
            .await
            .is_err(),
            "account mismatch fails closed"
        );
        sqlx::query("UPDATE native_outbox SET account_id=? WHERE id=?")
            .bind(&original_account)
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET workspace_id=? WHERE id=?")
            .bind("99999999-9999-4999-8999-999999999998")
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                &mut connection,
                &grandchild_payload,
                grandchild_outbox_id,
                2,
            )
            .await
            .is_err(),
            "workspace mismatch fails closed"
        );
        sqlx::query("UPDATE native_outbox SET workspace_id=? WHERE id=?")
            .bind(&original_workspace)
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET prepared_sha256=? WHERE id=?")
            .bind("0".repeat(64))
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                &mut connection,
                &grandchild_payload,
                grandchild_outbox_id,
                2,
            )
            .await
            .is_err(),
            "schedule witness hash mismatch fails closed"
        );
        sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=? WHERE id=?")
            .bind(&grandchild_prepared_payload)
            .bind(&grandchild_prepared_sha256)
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();

        let original_grandchild_source = InternalSourceVersionedV2::from_bytes(
            grandchild_payload.as_bytes(),
            &digest(grandchild_payload.as_bytes()),
        )
        .unwrap();
        let child_parent_terminal_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(child_run.as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        sqlx::query("UPDATE native_finalizations SET payload=? WHERE run_id=?")
            .bind(format!("{child_parent_terminal_payload} "))
            .bind(child_run.as_slice())
            .execute(&mut *connection)
            .await
            .unwrap();
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                &mut connection,
                &grandchild_payload,
                grandchild_outbox_id,
                2,
            )
            .await
            .is_err(),
            "terminal digest mismatch fails closed"
        );
        sqlx::query("UPDATE native_finalizations SET payload=? WHERE run_id=?")
            .bind(&child_parent_terminal_payload)
            .bind(child_run.as_slice())
            .execute(&mut *connection)
            .await
            .unwrap();

        let provenance_cases = [
            "parent_run_id",
            "parent_outbox_id",
            "parent_source_sha256",
            "parent_schedule_sha256",
            "terminal_sha256",
            "status",
            "generated_index",
            "event_rowid",
            "external_event_id",
            "internal_event_id",
            "child_run_id",
            "child_function_id",
            "child_app_id",
            "child_account_id",
            "child_workspace_id",
        ];
        for case in provenance_cases {
            let mut changed = original_grandchild_source.clone();
            let TerminalProvenanceWire::V2(provenance) = &mut changed.provenance else {
                panic!("the nested child has V2 provenance");
            };
            match case {
                "parent_run_id" => {
                    let old_id = provenance.parent_run_id.clone();
                    let new_id = intake::ulid_string(
                        &intake::random_ulid(child_finished_at.saturating_add(1)).unwrap(),
                    );
                    assert_ne!(old_id, new_id);
                    provenance.parent_run_id = new_id.clone();
                    let old_metadata = format!(r#""parent_run_id":"{old_id}""#);
                    assert!(changed.event_json.contains(&old_metadata));
                    changed.event_json = changed.event_json.replacen(
                        &old_metadata,
                        &format!(r#""parent_run_id":"{new_id}""#),
                        1,
                    );
                }
                "parent_outbox_id" => provenance.parent_outbox_id = root_outbox_id,
                "parent_source_sha256" => provenance.parent_source_sha256 = "0".repeat(64),
                "parent_schedule_sha256" => provenance.parent_schedule_sha256 = "0".repeat(64),
                "terminal_sha256" => provenance.terminal_sha256 = "0".repeat(64),
                "status" => provenance.status = TerminalStatus::Failed,
                "generated_index" => provenance.generated_index = 1,
                "event_rowid" => provenance.event_rowid += 1,
                "external_event_id" => {
                    let changed_id =
                        intake::ulid_string(&intake::random_ulid(child_finished_at).unwrap());
                    let old_id = provenance.external_event_id.clone();
                    provenance.external_event_id = changed_id.clone();
                    changed.event_json = changed.event_json.replacen(
                        &format!("\"id\":\"{old_id}\""),
                        &format!("\"id\":\"{changed_id}\""),
                        1,
                    );
                }
                "internal_event_id" => {
                    let changed_id =
                        intake::ulid_string(&intake::random_ulid(child_finished_at + 1).unwrap());
                    provenance.internal_event_id = changed_id.clone();
                    changed.internal_event_id = changed_id;
                }
                "child_run_id" => {
                    changed.identity.run_id = intake::ulid_string(&root_run);
                }
                "child_function_id" => {
                    changed.identity.function_id = "33333333-3333-4333-a333-333333333343".into()
                }
                "child_app_id" => {
                    changed.identity.app_id = "00000000-0000-4000-c000-000000000043".into()
                }
                "child_account_id" => {
                    changed.identity.account_id = "99999999-9999-4999-8999-999999999997".into()
                }
                "child_workspace_id" => {
                    changed.identity.env_id = "99999999-9999-4999-8999-999999999996".into()
                }
                _ => unreachable!(),
            }
            let (changed_payload, changed_witness, changed_witness_sha256) =
                match prepare_internal_child_versioned(&changed, child_finished_at) {
                    Ok(changed_prepared) => (
                        changed_prepared.source_payload().to_owned(),
                        String::from_utf8(changed_prepared.witness().as_bytes().to_vec()).unwrap(),
                        changed_prepared.witness().digest().to_owned(),
                    ),
                    Err(_) => {
                        // Some mutations are invalid at source admission. Keep the
                        // mutated source bytes and prior witness so the retained reader
                        // proves it rejects the malformed source before ancestry replay.
                        (
                            String::from_utf8(serde_json::to_vec(&changed).unwrap()).unwrap(),
                            grandchild_prepared_payload.clone(),
                            grandchild_prepared_sha256.clone(),
                        )
                    }
                };
            sqlx::query(
                "UPDATE native_outbox SET payload=?,prepared_payload=?,prepared_sha256=? WHERE id=?",
            )
            .bind(&changed_payload)
            .bind(&changed_witness)
            .bind(&changed_witness_sha256)
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
            assert!(
                crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                    &mut connection,
                    &changed_payload,
                    grandchild_outbox_id,
                    2,
                )
                .await
                .is_err(),
                "tampered {case} fails closed"
            );
            sqlx::query(
                "UPDATE native_outbox SET payload=?,prepared_payload=?,prepared_sha256=? WHERE id=?",
            )
            .bind(&grandchild_payload)
            .bind(&grandchild_prepared_payload)
            .bind(&grandchild_prepared_sha256)
            .bind(grandchild_outbox_id)
            .execute(&mut *connection)
            .await
            .unwrap();
        }
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                &mut connection,
                &grandchild_payload,
                grandchild_outbox_id,
                2,
            )
            .await
            .is_ok(),
            "restoring source, outbox, and witness restores the lineage proof"
        );

        let root_schedules_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let run_count_before: i64 = sqlx::query_scalar("SELECT count(*) FROM function_runs")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        sqlx::query("UPDATE functions SET config='{}',archived_at=1 WHERE id=?")
            .bind(grandchild_function)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id IN (?,?)")
            .bind(child_function)
            .bind(grandchild_function)
            .execute(&mut *connection)
            .await
            .unwrap();
        crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &root_view)
            .await
            .expect("root replay verifies retained decisions after registration removal");
        crate::compact_terminal_evidence::verify_v32_receipt_nested_for_test_in(
            &mut connection,
            &child_view,
        )
        .await
        .expect("child replay verifies retained decisions after registration removal");
        let schedules_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let runs_after: i64 = sqlx::query_scalar("SELECT count(*) FROM function_runs")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(schedules_after, root_schedules_before);
        assert_eq!(runs_after, run_count_before);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM function_runs WHERE run_id=?")
                .bind(grandchild_run.as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap(),
            1,
            "receipt replay does not rematch or duplicate the grandchild",
        );

        let retained_grandchild_facts = SourceFacts {
            authority: SourceAuthority::Schedule {
                outbox_id: grandchild_outbox_id,
            },
            run_id: grandchild_run,
            source_payload: grandchild_payload.clone(),
            source_sha256: digest(grandchild_payload.as_bytes()),
            schedule_sha256: grandchild_prepared_sha256.clone(),
        };
        let retained_grandchild = crate::operation_store::retained_source_versioned_v2_for_test_in(
            &mut connection,
            &retained_grandchild_facts,
        )
        .await
        .expect("the restored root-child-grandchild chain retains its exact source");
        assert!(retained_grandchild.internal.is_some());
        assert!(
            retained_grandchild
                .internal
                .as_ref()
                .is_some_and(|internal| {
                    let proofs = internal.generated_receipt_proofs();
                    proofs.iter().any(|proof| proof.matches_run(&child_run))
                        && proofs.iter().any(|proof| proof.matches_run(&root_run))
                }),
            "retention keeps exact receipt proofs for both ancestors for projection recheck",
        );
        let grandchild_binding = TerminalBinding::from_data(
            retained_grandchild.facts.clone(),
            retained_grandchild.witness.metadata()["id"].clone(),
        )
        .unwrap();
        let grandchild_finished_at_ms = retained_grandchild.source.scheduled_at_ms() + 100;
        let grandchild_finished_at =
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(grandchild_finished_at_ms)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let lifecycle_event_count =
            serde_json::from_str::<Vec<Value>>(retained_grandchild.witness.events())
                .expect("the retained witness has a canonical event list")
                .len();
        let lifecycle_ids = (0..lifecycle_event_count)
            .map(|index| native_step_state::terminal::PinnedEventIdentityV1 {
                external_id: ulid::Ulid::from_parts(
                    grandchild_finished_at_ms as u64,
                    900 + u128::try_from(index).expect("lifecycle index fits u128"),
                )
                .to_string(),
                internal_id: ulid::Ulid::from_parts(
                    grandchild_finished_at_ms as u64,
                    1_000 + u128::try_from(index).expect("lifecycle index fits u128"),
                )
                .to_string(),
            })
            .collect();
        let grandchild_terminal = TerminalPayloadView::new_compact_v2(
            &grandchild_binding,
            native_step_state::terminal::CompactTerminalInputV2 {
                status: TerminalStatus::Completed,
                finished_at_ms: grandchild_finished_at_ms,
                finished_at: grandchild_finished_at,
                output: TerminalOutputV1::RawJson("null".into()),
                error_json: None,
                lifecycle_ids,
                deferred_events: vec![],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();
        let grandchild_generated_ids = (0..grandchild_terminal.generated_count())
            .map(|index| {
                grandchild_terminal
                    .generated_at(u16::try_from(index).expect("generated index fits u16"))
                    .unwrap()
                    .unwrap()
                    .external_id
            })
            .collect::<Vec<_>>();

        // The pre-retained proof cache can skip decoding generated views only
        // after every current row, link, evidence blob, source, and witness has
        // been compared inside the projection transaction.
        let child_generated_rowid = child_evidence.generated_events[0].rowid;
        let child_generated_event_data: String =
            sqlx::query_scalar("SELECT event_data FROM events WHERE rowid=?")
                .bind(child_generated_rowid)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let event_triggers = drop_sqlite_table_triggers(&pool, "events").await;
        sqlx::query("UPDATE events SET event_data=event_data || ' ' WHERE rowid=?")
            .bind(child_generated_rowid)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &pool,
                &grandchild_terminal,
                Some(&retained_grandchild),
            )
            .await
            .is_err(),
            "a changed immediate-parent generated row invalidates the cached proof",
        );
        sqlx::query("UPDATE events SET event_data=? WHERE rowid=?")
            .bind(&child_generated_event_data)
            .bind(child_generated_rowid)
            .execute(&pool)
            .await
            .unwrap();
        restore_sqlite_table_triggers(&pool, event_triggers).await;

        let (child_generated_link_rowid, child_generated_link_id): (Option<i64>, Option<Vec<u8>>) =
            sqlx::query_as(
                "SELECT target_rowid,target_id FROM native_terminal_links
                 WHERE receipt_run_id=? AND kind='event' AND role='generated:0'",
            )
            .bind(child_run.as_slice())
            .fetch_one(&pool)
            .await
            .unwrap();
        let link_triggers = drop_sqlite_table_triggers(&pool, "native_terminal_links").await;
        sqlx::query(
            "UPDATE native_terminal_links SET target_rowid=?
             WHERE receipt_run_id=? AND kind='event' AND role='generated:0'",
        )
        .bind(child_generated_link_rowid.unwrap() + 100_000)
        .bind(child_run.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &pool,
                &grandchild_terminal,
                Some(&retained_grandchild),
            )
            .await
            .is_err(),
            "a changed immediate-parent terminal link invalidates the cached proof",
        );
        sqlx::query(
            "UPDATE native_terminal_links SET target_rowid=?,target_id=?
             WHERE receipt_run_id=? AND kind='event' AND role='generated:0'",
        )
        .bind(child_generated_link_rowid)
        .bind(child_generated_link_id)
        .bind(child_run.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        restore_sqlite_table_triggers(&pool, link_triggers).await;

        let child_evidence_before_cache_mutation: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(child_run.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut changed_child_evidence = CompactMatchEvidenceV2::from_bounded_bytes(
            child_evidence_before_cache_mutation.as_bytes(),
        )
        .unwrap();
        let grandchild_decision_index = changed_child_evidence
            .matches
            .iter()
            .position(|decision| {
                decision.function_id == grandchild_function && decision.generated_index == 0
            })
            .expect("the immediate parent's selected decision remains retained");
        changed_child_evidence.matches[grandchild_decision_index].configuration_sha256 =
            "0".repeat(64);
        let changed_child_evidence =
            String::from_utf8(changed_child_evidence.bounded_bytes().unwrap()).unwrap();
        let evidence_triggers =
            drop_sqlite_table_triggers(&pool, "native_terminal_evidence_v2").await;
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(&changed_child_evidence)
            .bind(child_run.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &pool,
                &grandchild_terminal,
                Some(&retained_grandchild),
            )
            .await
            .is_err(),
            "a changed immediate-parent match decision invalidates the cached proof",
        );
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(&child_evidence_before_cache_mutation)
            .bind(child_run.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        restore_sqlite_table_triggers(&pool, evidence_triggers).await;

        let outbox_triggers = drop_sqlite_table_triggers(&pool, "native_outbox").await;
        sqlx::query("UPDATE native_outbox SET payload=? WHERE id=?")
            .bind(format!("{child_payload} "))
            .bind(child_outbox_id)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &pool,
                &grandchild_terminal,
                Some(&retained_grandchild),
            )
            .await
            .is_err(),
            "a changed immediate-parent source invalidates the cached proof",
        );
        sqlx::query("UPDATE native_outbox SET payload=? WHERE id=?")
            .bind(&child_payload)
            .bind(child_outbox_id)
            .execute(&pool)
            .await
            .unwrap();
        restore_sqlite_table_triggers(&pool, outbox_triggers).await;

        let outbox_triggers = drop_sqlite_table_triggers(&pool, "native_outbox").await;
        sqlx::query("UPDATE native_outbox SET prepared_sha256=? WHERE id=?")
            .bind("0".repeat(64))
            .bind(child_outbox_id)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &pool,
                &grandchild_terminal,
                Some(&retained_grandchild),
            )
            .await
            .is_err(),
            "a changed immediate-parent witness invalidates the cached proof",
        );
        sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=? WHERE id=?")
            .bind(&child_prepared_payload)
            .bind(&child_prepared_sha256)
            .bind(child_outbox_id)
            .execute(&pool)
            .await
            .unwrap();
        restore_sqlite_table_triggers(&pool, outbox_triggers).await;

        let root_evidence_before_pending: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(root_run.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut changed_root_evidence =
            CompactMatchEvidenceV2::from_bounded_bytes(root_evidence_before_pending.as_bytes())
                .unwrap();
        changed_root_evidence.generated_events[256].rowid += 100_000;
        let changed_root_evidence =
            String::from_utf8(changed_root_evidence.bounded_bytes().unwrap()).unwrap();
        let evidence_triggers =
            drop_sqlite_table_triggers(&pool, "native_terminal_evidence_v2").await;
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(&changed_root_evidence)
            .bind(root_run.as_slice())
            .execute(&pool)
            .await
            .unwrap();

        let terminal_receipts_key = format!(
            "{{{}}}:direct:terminal:receipts",
            dispatch_queue_keys.prefix
        );
        let terminal_pending_key =
            format!("{{{}}}:direct:terminal:pending", dispatch_queue_keys.prefix);
        let mut terminal_queue_connection = dispatch_connection.clone();
        redis::cmd("HSET")
            .arg(&terminal_receipts_key)
            .arg(intake::ulid_string(&grandchild_run))
            .arg(grandchild_terminal.as_bytes())
            .query_async::<()>(&mut terminal_queue_connection)
            .await
            .unwrap();
        redis::cmd("ZADD")
            .arg(&terminal_pending_key)
            .arg(grandchild_finished_at_ms)
            .arg(intake::ulid_string(&grandchild_run))
            .query_async::<()>(&mut terminal_queue_connection)
            .await
            .unwrap();
        assert!(
            pending_finalizer
                .recover_v2_run_for_test(&intake::ulid_string(&grandchild_run))
                .await
                .is_err(),
            "single-run pending replay rechecks the full root-child-grandchild ancestry",
        );
        assert!(
            pending_finalizer
                .recover_pending_page_for_test(64)
                .await
                .is_err(),
            "page pending replay rechecks the full root-child-grandchild ancestry",
        );
        let pending_after_root_mutation: i64 = redis::cmd("ZCARD")
            .arg(&terminal_pending_key)
            .query_async(&mut terminal_queue_connection)
            .await
            .unwrap();
        assert_eq!(
            pending_after_root_mutation, 1,
            "failed ancestry preserves pending receipt"
        );
        assert_no_v2_terminal_projection(&pool, &grandchild_run, &grandchild_generated_ids).await;

        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(&root_evidence_before_pending)
            .bind(root_run.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        restore_sqlite_table_triggers(&pool, evidence_triggers).await;
        assert_eq!(
            pending_finalizer
                .recover_pending_page_for_test(64)
                .await
                .unwrap(),
            1,
            "restored root evidence allows exactly one pending replay",
        );
        assert_eq!(
            pending_finalizer
                .recover_pending_page_for_test(64)
                .await
                .unwrap(),
            0
        );
        let projected_receipt_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(grandchild_run.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let projected_evidence_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(grandchild_run.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(projected_receipt_count, 1);
        assert_eq!(projected_evidence_count, 1);
        let pending_after_restore: i64 = redis::cmd("ZCARD")
            .arg(&terminal_pending_key)
            .query_async(&mut terminal_queue_connection)
            .await
            .unwrap();
        assert_eq!(pending_after_restore, 0);

        sdk_server.abort();
    }

    #[tokio::test]
    async fn single_pass_terminal_match_persists_ordered_skip_and_dedup_decisions() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let now = 1_800_000_000_000;
        let (terminal, terminal_view, generated_ids) =
            terminal_v2_test_input(&pool, now, &["skip-dedup-0", "skip-dedup-1"]).await;
        let run_id = terminal.payload().source.run_id;
        assert_eq!(terminal_view.generated_count(), 4);
        crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
        let handler_app = "00000000-0000-4000-c000-000000000011";
        let handler_function = "11111111-1111-4111-a111-111111111111";
        let connect_app = "00000000-0000-4000-c000-000000000012";
        let connect_function = "22222222-2222-4222-a222-222222222222";
        insert_v2_test_function(
            &pool,
            handler_app,
            handler_function,
            "serve",
            "inngest/deferred.schedule",
            "handler",
            None,
        )
        .await;
        insert_v2_test_function(
            &pool,
            connect_app,
            connect_function,
            "connect",
            "inngest/deferred.schedule",
            "connect-handler",
            None,
        )
        .await;
        let existing_run = [9; 16];
        let parent =
            ScheduleSource::from_bytes(terminal.payload().source.source_payload.as_bytes())
                .unwrap();
        let identity = parent.identity();
        let deferred_ids = terminal
            .payload()
            .deferred_events
            .iter()
            .map(|event| event.external_id.as_str())
            .collect::<Vec<_>>();
        for external_id in &deferred_ids {
            sqlx::query(
                "INSERT INTO native_function_event_dedupe
                 (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
                 VALUES(?,?,?,?,?,?,?)",
            )
            .bind(&identity.account_id)
            .bind(&identity.env_id)
            .bind(handler_function)
            .bind(external_id)
            .bind(existing_run.as_slice())
            .bind(now - 100)
            .bind(now + 1000)
            .execute(&pool)
            .await
            .unwrap();
        }

        let schedule_outboxes_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&pool)
                .await
                .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
            &mut tx,
            &terminal_view,
            now,
            false,
        )
        .await
        .unwrap();
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let evidence =
            CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap();
        assert_eq!(evidence.generated_events.len(), 4);
        assert_eq!(evidence.matches.len(), 8);
        for decision in &evidence.matches[..4] {
            assert!(matches!(
                &decision.disposition,
                CompactMatchDispositionV2::Skipped { reason } if reason == "no_matching_trigger"
            ));
            assert!(decision.matching_trigger_indices.is_empty());
        }
        for base in [4, 6] {
            assert_eq!(
                evidence.matches[base].generated_index,
                u16::try_from(base / 2).unwrap()
            );
            assert_eq!(evidence.matches[base].function_id, handler_function);
            assert_eq!(evidence.matches[base].matching_trigger_indices, [0]);
            assert!(matches!(
                evidence.matches[base].disposition,
                CompactMatchDispositionV2::Deduplicated { .. }
            ));
            assert_eq!(evidence.matches[base + 1].function_id, connect_function);
            assert_eq!(evidence.matches[base + 1].matching_trigger_indices, [0]);
            assert!(matches!(
                &evidence.matches[base + 1].disposition,
                CompactMatchDispositionV2::Skipped { reason } if reason == "unsupported_connect"
            ));
        }
        assert_eq!(generated_event_row_count(&mut tx, &generated_ids).await, 4);
        let linked: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links
             WHERE receipt_run_id=? AND kind='event'
               AND role IN ('generated:0','generated:1','generated:2','generated:3')",
        )
        .bind(run_id.as_slice())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(linked, 4);
        let reservations: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe
             WHERE function_id=? AND event_id IN (?,?)",
        )
        .bind(handler_function)
        .bind(deferred_ids[0])
        .bind(deferred_ids[1])
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let schedule_outboxes_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            reservations, 2,
            "active duplicate reservations are retained"
        );
        assert_eq!(
            schedule_outboxes_after, schedule_outboxes_before,
            "duplicates do not publish child schedules"
        );
        let match_evidence: Option<String> =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let sealed: i64 =
            sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let invalid: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
        )
        .bind(run_id.as_slice())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(match_evidence.is_none());
        assert_eq!(
            sealed, 1,
            "sidecar insert seals the existing terminal anchor"
        );
        assert_eq!(
            invalid, 0,
            "the test-only V32 view accepts the real receipt"
        );
        tx.commit().await.unwrap();

        sqlx::query("UPDATE functions SET config='{}',archived_at=1 WHERE id IN (?,?)")
            .bind(handler_function)
            .bind(connect_function)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id=?")
            .bind(handler_function)
            .execute(&mut *connection)
            .await
            .unwrap();
        crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &terminal_view)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn single_pass_terminal_match_mixes_child_and_batch_without_rematching() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let now = 1_800_000_000_000;
        let (terminal, terminal_view, generated_ids) =
            terminal_v2_test_input(&pool, now, &["mixed-child-batch"]).await;
        let run_id = terminal.payload().source.run_id;
        crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
        let child_function = "11111111-1111-4111-a111-111111111111";
        let batch_function = "33333333-3333-4333-a333-333333333333";
        insert_v2_test_function(
            &pool,
            "00000000-0000-4000-c000-000000000011",
            child_function,
            "serve",
            "inngest/deferred.schedule",
            "mixed-single-child",
            None,
        )
        .await;
        insert_v2_test_function(
            &pool,
            "00000000-0000-4000-c000-000000000021",
            batch_function,
            "serve",
            "inngest/deferred.schedule",
            "mixed-versioned-batch",
            Some(json!({"maxSize": 1, "timeout": "10s"})),
        )
        .await;

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
            &mut transaction,
            &terminal_view,
            now,
            false,
        )
        .await
        .unwrap();
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        let evidence =
            CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap();
        assert_eq!(evidence.generated_events.len(), 3);
        assert_eq!(evidence.matches.len(), 6);
        for (position, decision) in evidence.matches.iter().enumerate() {
            assert_eq!(decision.generated_index, (position / 2) as u16);
        }
        for decision in &evidence.matches[..4] {
            assert!(matches!(
                &decision.disposition,
                CompactMatchDispositionV2::Skipped { reason } if reason == "no_matching_trigger"
            ));
        }
        let child_decision = &evidence.matches[4];
        assert_eq!(child_decision.function_id, child_function);
        assert_eq!(child_decision.matching_trigger_indices, [0]);
        let CompactMatchDispositionV2::Scheduled { scheduled } = &child_decision.disposition else {
            panic!("the single-child registration keeps its selected schedule disposition")
        };
        let batch_decision = &evidence.matches[5];
        assert_eq!(batch_decision.function_id, batch_function);
        assert_eq!(batch_decision.matching_trigger_indices, [0]);
        let CompactMatchDispositionV2::BatchScheduled { scheduled: batch } =
            &batch_decision.disposition
        else {
            panic!("the batch registration keeps its versioned schedule disposition")
        };
        assert_ne!(scheduled.run.run_id, batch.scheduled.run.run_id);
        crate::compact_terminal_evidence::verify_v32_receipt_in(&mut transaction, &terminal_view)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let children_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id IN (?,?)")
                .bind(child_function)
                .bind(batch_function)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let outboxes_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let generated_rows_before =
            generated_event_row_count(&mut connection, &generated_ids).await;
        sqlx::query("DELETE FROM functions WHERE id IN (?,?)")
            .bind(child_function)
            .bind(batch_function)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id=?")
            .bind(child_function)
            .execute(&mut *connection)
            .await
            .unwrap();
        crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &terminal_view)
            .await
            .expect("replay validates retained mixed decisions without registry matching");
        let children_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id IN (?,?)")
                .bind(child_function)
                .bind(batch_function)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let outboxes_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let generated_rows_after = generated_event_row_count(&mut connection, &generated_ids).await;
        assert_eq!(children_after, children_before);
        assert_eq!(outboxes_after, outboxes_before);
        assert_eq!(generated_rows_after, generated_rows_before);
    }

    #[tokio::test]
    async fn inactive_v2_terminal_journal_commits_atomic_t1_t2_and_replays_skip_dedup() {
        use native_step_state::operation_inspect::{OperationInspection, OperationInspector};
        use native_step_state::{
            queue::{QueueClient, QueueOutcome, ScanMode, ValidatedSource},
            schedule::{ClaimEnvelope, ScheduleClient, ScheduleOutcome},
        };

        let (_dir, pool) = super::super::super::tests::database().await;
        crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
        let valkey = TerminalJournalValkey::start().await;
        let mut scheduler = ScheduleClient::connect(&valkey.config).await.unwrap();
        let finished_at_ms = scheduler.server_time_ms().await.unwrap();
        let (facts, witness, terminal, generated_ids) =
            compact_terminal_v2_journal_input(&pool, finished_at_ms).await;
        let run_id = facts.run_id;
        let parent = ScheduleSource::from_bytes(facts.source_payload.as_bytes()).unwrap();
        let identity = parent.identity();
        let handler_app = "00000000-0000-4000-c000-000000000031";
        let handler_function = "33333333-3333-4333-a333-333333333333";
        insert_v2_test_function(
            &pool,
            handler_app,
            handler_function,
            "serve",
            "inngest/function.finished",
            "finished-handler",
            None,
        )
        .await;
        let child_app = "00000000-0000-4000-c000-000000000032";
        let child_function = "44444444-4444-4444-a444-444444444444";
        insert_v2_test_function(
            &pool,
            child_app,
            child_function,
            "serve",
            "inngest/function.finished",
            "finished-child",
            None,
        )
        .await;
        let generated_finished = terminal.generated_at(0).unwrap().unwrap();
        let existing_run = [9; 16];
        sqlx::query(
            "INSERT INTO native_function_event_dedupe
               (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
             VALUES(?,?,?,?,?,?,?)",
        )
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .bind(handler_function)
        .bind(&generated_finished.external_id)
        .bind(existing_run.as_slice())
        .bind(finished_at_ms - 100)
        .bind(finished_at_ms + 86_400_000)
        .execute(&pool)
        .await
        .unwrap();

        let mut policy = TerminalJournalPolicy;
        let envelope = ClaimEnvelope::new(
            uuid::Uuid::new_v4().to_string(),
            scheduler.server_time_ms().await.unwrap() + 30_000,
        )
        .unwrap();
        assert_eq!(
            scheduler.apply(&witness, &envelope, &mut policy).await,
            ScheduleOutcome::Applied
        );

        let validated = ValidatedSource::new(facts.clone(), &witness).unwrap();
        let mut queue = QueueClient::connect(&valkey.config).await.unwrap();
        let candidate = queue
            .scan(ScanMode::Ready)
            .await
            .unwrap()
            .into_iter()
            .find(|candidate| candidate.run_id() == intake::ulid_string(&run_id))
            .expect("the real Valkey queue exposes the scheduled run");
        let claim = queue.prepare_claim(&validated, candidate).await.unwrap();
        let claim_result = queue.apply(&claim, &mut policy).await;
        assert!(
            matches!(&claim_result, QueueOutcome::Applied(_)),
            "{claim_result:?}"
        );
        let owner = claim.owner(&claim_result).expect("claim proves its owner");
        let mut inspector = OperationInspector::connect(&valkey.config).await.unwrap();
        let wrong_proof = match inspector.inspect_operation(claim.stored()).await.unwrap() {
            OperationInspection::Proven(proof) => proof,
            other => panic!("the actual claim remains inspectable: {other:?}"),
        };

        let terminal_intent = queue.prepare_terminal_v2(&owner, &terminal).await.unwrap();
        let original = persist_terminal_intent_for_test(&pool, &terminal_intent).await;
        assert_eq!(
            original.state(),
            crate::operation_store::OperationState::Pending
        );
        let terminal_result = queue.apply(&terminal_intent, &mut policy).await;
        assert!(
            matches!(&terminal_result, QueueOutcome::Applied(_)),
            "{terminal_result:?}"
        );
        let proof = match inspector
            .inspect_operation(terminal_intent.stored())
            .await
            .unwrap()
        {
            OperationInspection::Proven(proof) => proof,
            other => panic!("the applied T1 is proven by the real inspector: {other:?}"),
        };

        assert!(matches!(
            crate::operation_store::terminal_store::commit_t2_v2_for_test(
                &pool,
                &original,
                &wrong_proof,
                &terminal,
            )
            .await,
            Err(StoreError::InvalidProof)
        ));
        let mut connection = pool.acquire().await.unwrap();
        let state_after_wrong_proof = crate::operation_store::load_snapshot(
            &mut connection,
            &original.operation().envelope().operation_id,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            state_after_wrong_proof.state(),
            crate::operation_store::OperationState::Pending
        );
        drop(connection);

        sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=?")
            .bind(intake::ulid_string(&run_id))
            .bind(match &facts.authority {
                native_step_state::operation::SourceAuthority::Schedule { outbox_id } => *outbox_id,
                _ => unreachable!(),
            })
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            crate::operation_store::terminal_store::commit_t2_v2_for_test(
                &pool, &original, &proof, &terminal,
            )
            .await,
            Err(StoreError::InvalidSource)
        ));
        sqlx::query("UPDATE native_run_owners SET owner='legacy' WHERE run_id=?")
            .bind(intake::ulid_string(&run_id))
            .execute(&pool)
            .await
            .unwrap();

        let schedule_rows_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&pool)
                .await
                .unwrap();
        sqlx::query(
            "CREATE TRIGGER reject_terminal_v2_journal_seal BEFORE INSERT ON native_terminal_evidence_v2
             BEGIN SELECT RAISE(ABORT,'injected V32 seal rejection'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            crate::operation_store::terminal_store::commit_t2_v2_for_test(
                &pool, &original, &proof, &terminal,
            )
            .await,
            Err(StoreError::Sqlite(_))
        ));
        assert_no_v2_terminal_projection(&pool, &run_id, &generated_ids).await;
        let late_reservations: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id=?",
        )
        .bind(child_function)
        .fetch_one(&pool)
        .await
        .unwrap();
        let late_child_runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id=?")
                .bind(child_function)
                .fetch_one(&pool)
                .await
                .unwrap();
        let late_schedule_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let late_child_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links
             WHERE receipt_run_id=? AND role LIKE ?",
        )
        .bind(run_id.as_slice())
        .bind(format!("child:%:{child_function}"))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            late_reservations, 0,
            "seal rejection rolls the reservation back"
        );
        assert_eq!(
            late_child_runs, 0,
            "seal rejection rolls the child run back"
        );
        assert_eq!(
            late_schedule_rows, schedule_rows_before,
            "seal rejection rolls the child outbox back"
        );
        assert_eq!(late_child_links, 0, "seal rejection rolls child links back");
        let mut connection = pool.acquire().await.unwrap();
        let pending = crate::operation_store::load_snapshot(
            &mut connection,
            &original.operation().envelope().operation_id,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            pending.state(),
            crate::operation_store::OperationState::Pending
        );
        assert_eq!(pending.revision(), 0);
        drop(connection);

        sqlx::query("DROP TRIGGER reject_terminal_v2_journal_seal")
            .execute(&pool)
            .await
            .unwrap();
        crate::operation_store::terminal_store::commit_t2_v2_for_test(
            &pool, &original, &proof, &terminal,
        )
        .await
        .unwrap();
        crate::operation_store::terminal_store::verify_t2_v2_for_test(
            &pool, &original, &proof, &terminal,
        )
        .await
        .unwrap();

        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence =
            CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap();
        assert_eq!(evidence.generated_events.len(), 2);
        assert_eq!(evidence.matches.len(), 4);
        let handler_dedup = evidence
            .matches
            .iter()
            .find(|decision| {
                decision.generated_index == 0 && decision.function_id == handler_function
            })
            .expect("the existing handler records the deduplicated event");
        assert!(matches!(
            &handler_dedup.disposition,
            CompactMatchDispositionV2::Deduplicated { .. }
        ));
        for function_id in [handler_function, child_function] {
            let skipped = evidence
                .matches
                .iter()
                .find(|decision| {
                    decision.generated_index == 1 && decision.function_id == function_id
                })
                .expect("the other generated event records a skip decision");
            assert!(matches!(
                &skipped.disposition,
                CompactMatchDispositionV2::Skipped { reason } if reason == "no_matching_trigger"
            ));
        }
        let scheduled_decision = evidence
            .matches
            .iter()
            .find(|decision| {
                decision.generated_index == 0 && decision.function_id == child_function
            })
            .expect("the matching generated event records the child");
        assert_eq!(scheduled_decision.matching_trigger_indices, [0]);
        let CompactMatchDispositionV2::Scheduled { scheduled: child } =
            &scheduled_decision.disposition
        else {
            panic!("the matching generated event schedules one child");
        };
        let child_reservation = child
            .reservation
            .as_ref()
            .expect("the child schedule carries its exact dedupe reservation");
        assert_eq!(child_reservation.account_id, identity.account_id);
        assert_eq!(child_reservation.workspace_id, identity.env_id);
        assert_eq!(child_reservation.function_id, child_function);
        assert_eq!(child_reservation.event_id, generated_finished.external_id);
        assert_eq!(child_reservation.run_id, child.run.run_id);
        assert!(child_reservation.created_at_ms >= terminal.finished_at_ms());
        assert_eq!(child.source_sha256, child.outbox.payload_sha256);

        let (outbox_id, outbox_account, outbox_workspace, outbox_dedupe_key, outbox_kind,
            source_payload, prepared_payload, prepared_sha256):
            (i64, String, String, String, String, String, String, String) = sqlx::query_as(
                "SELECT id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256
                 FROM native_outbox WHERE id=?",
            )
            .bind(child.outbox.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(outbox_id, child.outbox.id);
        assert_eq!(outbox_account, child.outbox.account_id);
        assert_eq!(outbox_account, identity.account_id);
        assert_eq!(outbox_workspace, child.outbox.workspace_id);
        assert_eq!(outbox_workspace, identity.env_id);
        assert_eq!(outbox_dedupe_key, child.outbox.dedupe_key);
        assert_eq!(
            outbox_dedupe_key,
            format!("schedule:{}", intake::ulid_string(&child.run.run_id))
        );
        assert_eq!(outbox_kind, child.outbox.kind);
        assert_eq!(outbox_kind, "schedule_run");
        assert_eq!(child.source_sha256, digest(source_payload.as_bytes()));

        let child_source =
            InternalSourceVersionedV2::from_bytes(source_payload.as_bytes(), &child.source_sha256)
                .unwrap();
        assert_eq!(
            child_source.to_bytes().unwrap().as_slice(),
            source_payload.as_bytes()
        );
        assert_eq!(
            child_source.identity.run_id,
            intake::ulid_string(&child.run.run_id)
        );
        assert_eq!(child_source.identity.function_id, child_function);
        assert_eq!(child_source.identity.app_id, child_app);
        assert_eq!(
            child_source.event_json,
            terminal
                .generated_at(0)
                .unwrap()
                .unwrap()
                .delivery_event_json
        );
        let TerminalProvenanceWire::V2(provenance) = &child_source.provenance else {
            panic!("the child source has authenticated V2 terminal provenance");
        };
        assert_eq!(provenance.parent_run_id, identity.run_id);
        assert_eq!(
            provenance.parent_outbox_id,
            match &facts.authority {
                native_step_state::operation::SourceAuthority::Schedule { outbox_id } => *outbox_id,
                _ => unreachable!(),
            }
        );
        assert_eq!(provenance.terminal_sha256, terminal.digest());
        assert_eq!(provenance.generated_index, 0);
        assert_eq!(provenance.event_rowid, evidence.generated_events[0].rowid);
        assert_eq!(provenance.external_event_id, generated_finished.external_id);
        assert_eq!(provenance.internal_event_id, generated_finished.internal_id);

        let child_witness =
            PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
                .unwrap();
        assert_eq!(child_witness.as_bytes(), prepared_payload.as_bytes());
        assert_eq!(child_witness.source_digest(), child.source_sha256);
        assert_eq!(child_witness.digest(), prepared_sha256);
        let child_witness_json: Value = serde_json::from_slice(child_witness.as_bytes()).unwrap();
        assert_eq!(
            child_witness_json["source"],
            serde_json::from_str::<Value>(&source_payload).unwrap()
        );

        let stored_reservation: (String, String, String, String, Vec<u8>, i64, i64) =
            sqlx::query_as(
                "SELECT account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms
                 FROM native_function_event_dedupe WHERE function_id=? AND event_id=?",
            )
            .bind(child_function)
            .bind(&generated_finished.external_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored_reservation.0, child_reservation.account_id);
        assert_eq!(stored_reservation.1, child_reservation.workspace_id);
        assert_eq!(stored_reservation.2, child_reservation.function_id);
        assert_eq!(stored_reservation.3, child_reservation.event_id);
        assert_eq!(
            stored_reservation.4.as_slice(),
            child_reservation.run_id.as_slice()
        );
        assert_eq!(stored_reservation.5, child_reservation.created_at_ms);
        assert_eq!(stored_reservation.6, child_reservation.expires_at_ms);
        let child_reservation_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id=? AND event_id=?",
        )
        .bind(child_function)
        .bind(&generated_finished.external_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_reservation_count, 1);

        let child_role = format!("child:0:{child_function}");
        let child_links = sqlx::query(
            "SELECT kind,target_rowid,target_id FROM native_terminal_links
             WHERE receipt_run_id=? AND role=? ORDER BY kind",
        )
        .bind(run_id.as_slice())
        .bind(&child_role)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(child_links.len(), 3);
        let mut saw_source = false;
        let mut saw_run = false;
        let mut saw_status = false;
        for link in child_links {
            let kind: String = link.try_get("kind").unwrap();
            match kind.as_str() {
                "source" => {
                    saw_source = true;
                    assert_eq!(
                        link.try_get::<Option<i64>, _>("target_rowid").unwrap(),
                        Some(child.outbox.id)
                    );
                    assert_eq!(
                        link.try_get::<Option<Vec<u8>>, _>("target_id").unwrap(),
                        None
                    );
                }
                "run" => {
                    saw_run = true;
                    assert_eq!(
                        link.try_get::<Option<i64>, _>("target_rowid").unwrap(),
                        Some(child.run.rowid)
                    );
                    assert_eq!(
                        link.try_get::<Option<Vec<u8>>, _>("target_id").unwrap(),
                        Some(child.run.run_id.to_vec())
                    );
                }
                "status" => {
                    saw_status = true;
                    assert_eq!(
                        link.try_get::<Option<i64>, _>("target_rowid").unwrap(),
                        None
                    );
                    assert_eq!(
                        link.try_get::<Option<Vec<u8>>, _>("target_id").unwrap(),
                        Some(child.run.run_id.to_vec())
                    );
                }
                other => panic!("unexpected terminal child link kind {other}"),
            }
        }
        assert!(saw_source && saw_run && saw_status);
        assert_eq!(
            schedule_rows_before + 1,
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM native_outbox WHERE kind='schedule_run'",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        );

        sqlx::query(
            "UPDATE functions SET config='{}',archived_at=CURRENT_TIMESTAMP WHERE id IN (?,?)",
        )
        .bind(handler_function)
        .bind(child_function)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id IN (?,?)")
            .bind(handler_function)
            .bind(child_function)
            .execute(&pool)
            .await
            .unwrap();
        let removed_reservations: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id IN (?,?)",
        )
        .bind(handler_function)
        .bind(child_function)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(removed_reservations, 0);
        crate::operation_store::terminal_store::verify_t2_v2_for_test(
            &pool, &original, &proof, &terminal,
        )
        .await
        .unwrap();
        let child_runs_after_replay: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id=?")
                .bind(child_function)
                .fetch_one(&pool)
                .await
                .unwrap();
        let child_outboxes_after_replay: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE id=?")
                .bind(child.outbox.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let child_links_after_replay: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links WHERE receipt_run_id=? AND role=?",
        )
        .bind(run_id.as_slice())
        .bind(&child_role)
        .fetch_one(&pool)
        .await
        .unwrap();
        let schedule_rows_after_replay: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let reservations_after_replay: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id=?",
        )
        .bind(child_function)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_runs_after_replay, 1);
        assert_eq!(child_outboxes_after_replay, 1);
        assert_eq!(child_links_after_replay, 3);
        assert_eq!(schedule_rows_after_replay, schedule_rows_before + 1);
        assert_eq!(reservations_after_replay, 0);
    }

    #[tokio::test]
    async fn single_pass_terminal_match_rolls_back_sidecar_rejection() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let now = 1_800_000_000_000;
        let (terminal, terminal_view, generated_ids) =
            terminal_v2_test_input(&pool, now, &["reject-sidecar"]).await;
        let run_id = terminal.payload().source.run_id;
        crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
        let child_function = "33333333-3333-4333-a333-333333333333";
        insert_v2_test_function(
            &pool,
            "00000000-0000-4000-c000-000000000022",
            child_function,
            "serve",
            "inngest/function.finished",
            "late-seal-child",
            None,
        )
        .await;
        sqlx::query(
            "CREATE TRIGGER reject_terminal_v2_test BEFORE INSERT ON native_terminal_evidence_v2
             WHEN EXISTS (
                 SELECT 1 FROM native_function_event_dedupe d
                 JOIN function_runs fr ON fr.run_id=d.run_id AND fr.function_id=d.function_id
                 WHERE d.function_id='33333333-3333-4333-a333-333333333333'
             )
             BEGIN SELECT RAISE(ABORT,'injected V32 seal rejection'); END",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let outbox_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert!(matches!(
            crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
                &mut tx,
                &terminal_view,
                now,
                false,
            )
            .await,
            Err(StoreError::Sqlite(_))
        ));
        let event_rows = generated_event_row_count(&mut tx, &generated_ids).await;
        let generated_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links
             WHERE receipt_run_id=? AND role LIKE 'generated:%'",
        )
        .bind(run_id.as_slice())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let sidecars: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let sealed: i64 =
            sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            event_rows, 0,
            "the savepoint rolls generated rows back after seal rejection"
        );
        assert_eq!(
            generated_links, 0,
            "the savepoint rolls generated links back after seal rejection"
        );
        assert_eq!(sidecars, 0);
        assert_eq!(sealed, 0, "a rejected insert leaves its anchor unsealed");
        let reservations: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id=?",
        )
        .bind(child_function)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let child_runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id=?")
                .bind(child_function)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let outbox_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let child_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links WHERE receipt_run_id=? AND role LIKE 'child:%'",
        )
        .bind(run_id.as_slice())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(
            reservations, 0,
            "late sidecar rejection rolls back the child reservation"
        );
        assert_eq!(
            child_runs, 0,
            "late sidecar rejection rolls back the child run"
        );
        assert_eq!(
            outbox_after, outbox_before,
            "late sidecar rejection rolls back the child outbox"
        );
        assert_eq!(
            child_links, 0,
            "late sidecar rejection rolls back child links"
        );
        tx.rollback().await.unwrap();
        assert_no_v2_terminal_projection(&pool, &run_id, &generated_ids).await;
    }

    #[tokio::test]
    async fn single_pass_terminal_match_rolls_back_child_sql_failure() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let now = 1_800_000_000_000;
        let (terminal, terminal_view, generated_ids) =
            terminal_v2_test_input(&pool, now, &["rollback-child"]).await;
        let run_id = terminal.payload().source.run_id;
        crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
        let child_function = "33333333-3333-4333-a333-333333333333";
        insert_v2_test_function(
            &pool,
            "00000000-0000-4000-c000-000000000021",
            child_function,
            "serve",
            "inngest/function.finished",
            "needs-child",
            None,
        )
        .await;
        sqlx::query(
            "CREATE TRIGGER fail_single_pass_child_run
             BEFORE INSERT ON function_runs
             WHEN NEW.function_id='33333333-3333-4333-a333-333333333333'
             BEGIN SELECT RAISE(FAIL,'injected child run failure'); END",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let outbox_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert!(matches!(
            crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
                &mut tx,
                &terminal_view,
                now,
                false,
            )
            .await,
            Err(StoreError::Sqlite(_))
        ));
        assert_eq!(generated_event_row_count(&mut tx, &generated_ids).await, 0);
        let generated_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links
             WHERE receipt_run_id=? AND role LIKE 'generated:%'",
        )
        .bind(run_id.as_slice())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let outbox_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let sealed: i64 =
            sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let reservations_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id=?",
        )
        .bind(child_function)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let child_runs_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id=?")
                .bind(child_function)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(generated_links, 0);
        assert_eq!(
            outbox_after, outbox_before,
            "child failure rolls back its outbox"
        );
        assert_eq!(
            reservations_after, 0,
            "child failure rolls back its reservation"
        );
        assert_eq!(child_runs_after, 0, "child failure rolls back its run row");
        assert_eq!(sealed, 0, "child failure leaves the anchor unsealed");
        tx.rollback().await.unwrap();
        assert_no_v2_terminal_projection(&pool, &run_id, &generated_ids).await;
    }

    #[tokio::test]
    async fn single_pass_terminal_match_rolls_back_batch_on_injected_seal_failure() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let now = 1_800_000_000_000;
        let (terminal, terminal_view, generated_ids) =
            terminal_v2_test_input(&pool, now, &["batch-seal-failure"]).await;
        let run_id = terminal.payload().source.run_id;
        crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
        let function_id = "33333333-3333-4333-a333-333333333333";
        insert_v2_test_function(
            &pool,
            "00000000-0000-4000-c000-000000000021",
            function_id,
            "serve",
            "inngest/deferred.schedule",
            "needs-batch",
            Some(json!({"maxSize": 5, "timeout": "10s"})),
        )
        .await;
        sqlx::query(
            "CREATE TRIGGER reject_batch_terminal_v2_test
             BEFORE INSERT ON native_terminal_evidence_v2
             BEGIN SELECT RAISE(ABORT,'injected batch V32 seal rejection'); END",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let outbox_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert!(matches!(
            crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
                &mut tx,
                &terminal_view,
                now,
                false,
            )
            .await,
            Err(StoreError::Sqlite(_))
        ));
        assert_eq!(generated_event_row_count(&mut tx, &generated_ids).await, 0);
        let generated_links: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_links
             WHERE receipt_run_id=? AND role LIKE 'generated:%'",
        )
        .bind(run_id.as_slice())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let outbox_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let sealed: i64 =
            sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let batch_items: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_batch_items WHERE event_id IN (?,?,?)")
                .bind(&generated_ids[0])
                .bind(&generated_ids[1])
                .bind(&generated_ids[2])
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let sidecars: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            outbox_after, outbox_before,
            "late seal rejection rolls back batch scheduling outbox rows"
        );
        assert_eq!(
            generated_links, 0,
            "batch failure rolls generated links back"
        );
        assert_eq!(batch_items, 0, "batch failure rolls held members back");
        assert_eq!(sidecars, 0, "a rejected batch seal writes no sidecar");
        assert_eq!(
            sealed, 0,
            "a rejected batch seal leaves the anchor unsealed"
        );
        tx.rollback().await.unwrap();
        assert_no_v2_terminal_projection(&pool, &run_id, &generated_ids).await;
    }
}
