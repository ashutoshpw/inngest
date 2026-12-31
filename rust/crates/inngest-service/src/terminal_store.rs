//! Sole C SQL writer. Private post-COMMIT tokens never arise from DATA enums.
use super::*;
use crate::history_store::HistoryTerminalRepository as _;
use crate::internal_source::{EventSnapshot, FinishSnapshot, MatchEvidenceV1, RunSnapshot};
use native_step_state::{
    finalizing::{TerminalReceiptBinding, TerminalReceiptBindingV1},
    operation_inspect::OperationProof as NativeProof,
    terminal::{TerminalBinding, TerminalPayload, TerminalStatus},
};
use serde_json::json;
use sha2::{Digest, Sha256};
#[path = "terminal_match.rs"]
#[cfg(test)]
pub(crate) mod matcher;
#[path = "terminal_match.rs"]
#[cfg(not(test))]
pub(crate) mod matcher;

pub(crate) struct ConfirmedT2 {
    terminal: TerminalPayload,
    binding: TerminalReceiptBinding,
}
impl ConfirmedT2 {
    pub(crate) fn binding(&self) -> &TerminalReceiptBinding {
        &self.binding
    }
    pub(crate) fn terminal(&self) -> &TerminalPayload {
        &self.terminal
    }
}
pub(crate) struct ConfirmedT4(());
pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub(crate) fn one(rows: u64) -> Result<(), StoreError> {
    if rows == 1 {
        Ok(())
    } else {
        Err(StoreError::InvariantConflict)
    }
}

enum TerminalMatchMode {
    Legacy,
    #[cfg(test)]
    CompactV2,
}

#[derive(Clone, Copy)]
struct TerminalProjection<'a> {
    source: &'a native_step_state::operation::SourceFacts,
    status: TerminalStatus,
    #[cfg(test)]
    completed_step_count: u32,
    finished_at_ms: i64,
    finished_at: &'a str,
    output: &'a native_step_state::terminal::TerminalOutputV1,
    error_json: Option<&'a str>,
    finish_output: &'a str,
    attempt: i64,
    group_id: Option<&'a str>,
    history_result: Option<&'a native_step_state::terminal::TerminalHistoryResultV1>,
    #[cfg(test)]
    generated_count: usize,
    bytes: &'a [u8],
    digest: &'a str,
    #[cfg(test)]
    view: Option<&'a native_step_state::terminal::TerminalPayloadView>,
}

impl<'a> TerminalProjection<'a> {
    fn from_payload(terminal: &'a TerminalPayload) -> Self {
        let payload = terminal.payload();
        Self {
            source: &payload.source,
            status: payload.status,
            #[cfg(test)]
            completed_step_count: payload.completed_step_count,
            finished_at_ms: payload.finished_at_ms,
            finished_at: &payload.finished_at,
            output: &payload.output,
            error_json: payload.error_json.as_deref(),
            finish_output: &payload.finish_output,
            attempt: payload.attempt,
            group_id: payload.group_id.as_deref(),
            history_result: payload.history_result.as_ref(),
            #[cfg(test)]
            generated_count: payload.all_generated_events().count(),
            bytes: terminal.as_bytes(),
            digest: terminal.digest(),
            #[cfg(test)]
            view: None,
        }
    }

    #[cfg(test)]
    fn from_view(terminal: &'a native_step_state::terminal::TerminalPayloadView) -> Self {
        Self {
            source: terminal.source(),
            status: terminal.status(),
            completed_step_count: terminal.completed_step_count(),
            finished_at_ms: terminal.finished_at_ms(),
            finished_at: terminal.finished_at(),
            output: terminal.output(),
            error_json: terminal.error_json(),
            finish_output: terminal.finish_output(),
            attempt: terminal.attempt(),
            group_id: terminal.group_id(),
            history_result: terminal.history_result(),
            generated_count: terminal.generated_count(),
            bytes: terminal.as_bytes(),
            digest: terminal.digest(),
            view: Some(terminal),
        }
    }
}

/// A first-write source proof. The mutable connection borrow keeps this token
/// inside the transaction that validated the source and parent event. Replay
/// paths never construct it and continue to reload those facts from SQLite.
struct ProjectedFirstWrite<'tx, 'db> {
    tx: &'tx mut sqlx::Transaction<'db, sqlx::Sqlite>,
    run_id: [u8; 16],
    terminal_sha256: String,
    retained: crate::operation_store::RetainedSource,
    parent_event: (i64, [u8; 16]),
}

impl ProjectedFirstWrite<'_, '_> {
    fn validate_binding(&self, terminal: &TerminalPayload) -> Result<(), StoreError> {
        if self.run_id != terminal.payload().source.run_id
            || self.retained.facts != terminal.payload().source
            || self.terminal_sha256 != terminal.digest()
        {
            return Err(StoreError::InvalidSource);
        }
        Ok(())
    }

    async fn prove(
        &mut self,
        original: &OperationSnapshot,
        proof: &NativeProof,
    ) -> Result<(), StoreError> {
        prove_in(self.tx, original, proof).await
    }

    async fn validate_storage(&mut self) -> Result<(), StoreError> {
        crate::terminal_retention::validate_storage(&mut *self.tx)
            .await
            .map_err(|_| StoreError::InvalidSnapshot)
    }

    async fn receipt(&mut self, terminal: &TerminalPayload) -> Result<ConfirmedT2, StoreError> {
        self.validate_binding(terminal)?;
        receipt_in_with_retained(self.tx, terminal, &self.retained, Some(self.parent_event)).await
    }
}

#[cfg(test)]
async fn source_event_matches_versioned(
    c: &mut SqliteConnection,
    snapshot: &EventSnapshot,
    source: &native_step_state::schedule::VersionedScheduleSource,
) -> Result<bool, StoreError> {
    let event = source.event().map_err(|_| StoreError::InvalidSource)?;
    let payload = source.to_bytes().map_err(|_| StoreError::InvalidSource)?;
    let generated_batch_primary =
        native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
            &payload,
            &digest(&payload),
        )
        .is_ok_and(|batch| {
            batch
                .members
                .first()
                .is_some_and(|member| member.provenance.is_some())
        }) && event
            .user
            .as_object()
            .is_some_and(serde_json::Map::is_empty);
    if generated_batch_primary {
        snapshot
            .matches_generated_primary_event(c, source.internal_event_id(), &event)
            .await
    } else {
        snapshot
            .matches_event(c, source.internal_event_id(), &event)
            .await
    }
}

async fn source_event_matches(
    c: &mut SqliteConnection,
    snapshot: &EventSnapshot,
    source: &native_step_state::schedule::ScheduleSource,
) -> Result<bool, StoreError> {
    let event = source.event().map_err(|_| StoreError::InvalidSource)?;
    let generated_batch_primary = source.internal_batch().is_some_and(|batch| {
        batch
            .members
            .first()
            .is_some_and(|member| member.provenance.is_some())
    }) && event
        .user
        .as_object()
        .is_some_and(serde_json::Map::is_empty);
    if generated_batch_primary {
        snapshot
            .matches_generated_primary_event(c, source.internal_event_id(), &event)
            .await
    } else {
        snapshot
            .matches_event(c, source.internal_event_id(), &event)
            .await
    }
}

pub(crate) fn terminal_from_operation(op: &StoredOperation) -> Result<TerminalPayload, StoreError> {
    if op.envelope().kind != OperationKind::TerminalIntent {
        return Err(StoreError::InvalidProof);
    }
    // StoredOperation already validates the entire closed native catalog.
    let m: serde_json::Value = serde_json::from_str(&op.envelope().semantic.mutation)
        .map_err(|_| StoreError::InvalidEnvelope)?;
    let t = &m["terminal"];
    let lineage: serde_json::Value =
        serde_json::from_str(&op.envelope().semantic.predecessor_lineage)
            .map_err(|_| StoreError::InvalidEnvelope)?;
    let witness = PreparedScheduleV1::from_bytes(
        lineage["schedule_witness"]
            .as_str()
            .ok_or(StoreError::InvalidSource)?
            .as_bytes(),
        &op.envelope().source.schedule_sha256,
    )
    .map_err(|_| StoreError::InvalidSource)?;
    let binding = TerminalBinding::from_data(
        op.envelope().source.clone(),
        witness
            .metadata()
            .get("id")
            .ok_or(StoreError::InvalidSource)?
            .clone(),
    )
    .map_err(|_| StoreError::InvalidSource)?;
    TerminalPayload::from_bytes(
        t["payload"]
            .as_str()
            .ok_or(StoreError::InvalidEnvelope)?
            .as_bytes(),
        t["sha256"].as_str().ok_or(StoreError::InvalidEnvelope)?,
        &binding,
    )
    .map_err(|_| StoreError::InvalidEnvelope)
}
fn proof_evidence(
    snapshot: &OperationSnapshot,
    proof: &NativeProof,
) -> Result<Vec<u8>, StoreError> {
    if snapshot.operation() != proof.operation()
        || snapshot.state() != OperationState::Pending
        || snapshot.revision() != 0
        || snapshot.recovery_halt().is_some()
    {
        return Err(StoreError::InvalidProof);
    }
    serde_json::to_vec(&json!({"v":1,"inspection":"proven","result":proof.result(),"observed_at_ms":proof.observed_at_ms(),"operation_sha256":proof.operation().sha256()})).map_err(|_|StoreError::InvalidProof)
}
async fn prove_in(
    c: &mut SqliteConnection,
    snapshot: &OperationSnapshot,
    proof: &NativeProof,
) -> Result<(), StoreError> {
    let bytes = proof_evidence(snapshot, proof)?;
    if load_snapshot(c, &snapshot.operation().envelope().operation_id)
        .await?
        .as_ref()
        != Some(snapshot)
    {
        return Err(StoreError::InvalidSnapshot);
    }
    if update(c, snapshot, OperationState::Proven, Some(&bytes), None).await? != CasResult::Written
    {
        return Err(StoreError::InvariantConflict);
    }
    let actual = load_snapshot(c, &snapshot.operation().envelope().operation_id)
        .await?
        .ok_or(StoreError::InvalidSnapshot)?;
    if actual.operation() != snapshot.operation()
        || actual.state() != OperationState::Proven
        || actual.revision() != 1
        || actual.evidence() != Some(bytes.as_slice())
        || actual.supersedes() != snapshot.supersedes()
        || actual.recovery_halt().is_some()
    {
        return Err(StoreError::InvalidSnapshot);
    }
    Ok(())
}
pub(crate) async fn execution_inventory(pool: &SqlitePool) -> Result<Vec<[u8; 16]>, StoreError> {
    let mut c = pool.acquire().await?;
    let mut tx = c.begin().await?;
    crate::terminal_retention::validate_storage(&mut tx)
        .await
        .map_err(|_| StoreError::InvariantConflict)?;
    let unsafe_anchor: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown=1 OR sealed=0)",
    )
    .fetch_one(&mut *tx)
    .await?;
    if unsafe_anchor != 0 {
        return Err(StoreError::InvariantConflict);
    }
    // A terminal journal cannot disappear from the unresolved inventory
    // before its atomic T2 exists, even if an external writer corrupted the
    // journal state. No native finalizing/finished locator may become invisible.
    let orphan: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_operation_intents o WHERE o.kind='terminal_intent' AND o.state<>'pending' AND NOT EXISTS(SELECT 1 FROM native_finalizations f WHERE f.run_id=o.run_id))").fetch_one(&mut *tx).await?;
    if orphan != 0 {
        return Err(StoreError::InvariantConflict);
    }
    let rows:Vec<Vec<u8>>=sqlx::query_scalar("SELECT run_id FROM native_finalizations WHERE reconciled_at IS NULL ORDER BY rowid LIMIT 33").fetch_all(&mut *tx).await?;
    if rows.len() > 32 {
        return Err(StoreError::PendingOverflow);
    }
    let ids = rows
        .into_iter()
        .map(|r| r.try_into().map_err(|_| StoreError::InvalidSource))
        .collect::<Result<_, _>>()?;
    tx.commit().await?;
    Ok(ids)
}
pub(crate) async fn original_t1(
    pool: &SqlitePool,
    run: [u8; 16],
) -> Result<OperationSnapshot, StoreError> {
    let mut c = pool.acquire().await?;
    let ids:Vec<String>=sqlx::query_scalar("SELECT operation_id FROM native_operation_intents WHERE run_id=? AND kind='terminal_intent' AND state IN ('pending','proven') LIMIT 2").bind(run.as_slice()).fetch_all(&mut *c).await?;
    if ids.len() != 1 {
        return Err(StoreError::InvalidSnapshot);
    }
    load_snapshot(&mut c, &ids[0])
        .await?
        .ok_or(StoreError::InvalidSnapshot)
}
async fn receipt_in(
    c: &mut SqliteConnection,
    terminal: &TerminalPayload,
) -> Result<ConfirmedT2, StoreError> {
    let retained = retained_source_in(c, terminal.payload().source.run_id).await?;
    receipt_in_with_retained(c, terminal, &retained, None).await
}

async fn receipt_in_with_retained(
    c: &mut SqliteConnection,
    terminal: &TerminalPayload,
    retained: &crate::operation_store::RetainedSource,
    projected_parent_event: Option<(i64, [u8; 16])>,
) -> Result<ConfirmedT2, StoreError> {
    let t = terminal.payload();
    let generated_events = t.all_generated_events().collect::<Vec<_>>();
    let run = t.source.run_id;
    let shape:(String,i64,String,i64)=sqlx::query_as("SELECT typeof(payload),octet_length(payload),typeof(match_evidence),coalesce(octet_length(match_evidence),0) FROM native_finalizations WHERE run_id=?").bind(run.as_slice()).fetch_one(&mut *c).await?;
    if shape.0 != "text"
        || shape.1 != terminal.as_bytes().len() as i64
        || shape.2 != "text"
        || !(1..=crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64).contains(&shape.3)
    {
        return Err(StoreError::InvalidSnapshot);
    }
    let r=sqlx::query("SELECT r.rowid,r.payload,r.match_evidence,a.sealed,a.legacy_unknown FROM native_finalizations r JOIN native_terminal_anchors a ON a.run_id=r.run_id AND a.receipt_rowid=r.rowid WHERE r.run_id=?").bind(run.as_slice()).fetch_one(&mut *c).await?;
    let evidence: String = r.try_get("match_evidence")?;
    if r.try_get::<String, _>("payload")?.as_bytes() != terminal.as_bytes()
        || r.try_get::<i64, _>("sealed")? != 1
        || r.try_get::<i64, _>("legacy_unknown")? != 0
    {
        return Err(StoreError::InvalidSnapshot);
    }
    let e = MatchEvidenceV1::from_bounded_bytes(evidence.as_bytes())?;
    if retained.facts != t.source
        || e.v != 1
        || e.terminal_sha256 != terminal.digest()
        || e.parent_run.run_id != run
        || e.parent_run.function_id != retained.source.identity().function_id
        || e.parent_run.function_version != i64::from(retained.source.function().version)
        || e.parent_run.workspace_id != retained.source.identity().env_id
        || e.parent_run.event_id != e.parent_event.internal_id
        || e.finish.run_id != run
        || e.finish.status != t.status.as_str()
        || e.finish.completed_step_count != 0
        || e.finish.created_at != t.finished_at
        || e.finish.output != t.finish_output
        || e.generated_events.len() != generated_events.len()
        || !e.matches.windows(2).all(|w| {
            (w[0].generated_index, &w[0].function_id) < (w[1].generated_index, &w[1].function_id)
        })
    {
        return Err(StoreError::InvalidSource);
    }
    if let Some((rowid, internal_id)) = projected_parent_event {
        // The first-write token is returned only after this row matched the
        // retained source. Match evidence is then built directly from that
        // snapshot while the same write transaction remains borrowed.
        if e.parent_event.rowid != rowid || e.parent_event.internal_id != internal_id {
            return Err(StoreError::InvalidSource);
        }
    } else {
        #[cfg(test)]
        let parent_event_matches = if let Some(source) = &retained.versioned {
            source_event_matches_versioned(c, &e.parent_event, source).await?
        } else {
            source_event_matches(c, &e.parent_event, &retained.source).await?
        };
        #[cfg(not(test))]
        let parent_event_matches =
            source_event_matches(c, &e.parent_event, &retained.source).await?;
        if !parent_event_matches {
            return Err(StoreError::InvalidSource);
        }
    }
    for (snapshot, g) in e.generated_events.iter().zip(&generated_events) {
        let ev = crate::internal_source::terminal_event(&g.delivery_event_json)?;
        if snapshot.generated_index != Some(g.generated_index)
            || snapshot.publication_json.as_deref() != Some(&g.publication_json)
            || snapshot.delivery_event_json.as_deref() != Some(&g.delivery_event_json)
            || snapshot.event_data != g.sql_data_json
            || snapshot.event_user != g.sql_user_json
            || !snapshot.matches_event(c, &g.internal_id, &ev).await?
        {
            return Err(StoreError::InvalidSource);
        }
    }
    for m in &e.matches {
        if usize::from(m.generated_index) >= generated_events.len() {
            return Err(StoreError::InvalidSource);
        }
        match &m.disposition {
            crate::internal_source::MatchDisposition::Scheduled {
                outbox,
                source_payload,
                ..
            } => {
                let source = native_step_state::terminal::InternalSourceV2::from_bytes(
                    source_payload.as_bytes(),
                    &digest(source_payload.as_bytes()),
                )
                .map_err(|_| StoreError::InvalidSource)?;
                crate::internal_source::load(c, &source, source_payload, outbox.id).await?;
            }
            crate::internal_source::MatchDisposition::BatchScheduled { scheduled }
            | crate::internal_source::MatchDisposition::BatchStartedAndHeld {
                scheduled: Some(scheduled),
                ..
            } => {
                crate::internal_source::validate_batch_schedule_receipt_in(c, scheduled).await?;
            }
            _ => {}
        }
    }
    let SourceAuthority::Schedule { outbox_id } = t.source.authority else {
        return Err(StoreError::InvalidSource);
    };
    let binding = TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
        v: 1,
        parent_run_id: crate::intake::ulid_string(&run),
        parent_outbox_id: outbox_id,
        source_sha256: t.source.source_sha256.clone(),
        schedule_sha256: t.source.schedule_sha256.clone(),
        terminal_sha256: terminal.digest().into(),
        finished_at_ms: t.finished_at_ms,
        receipt_rowid: r.try_get("rowid")?,
        evidence_sha256: digest(evidence.as_bytes()),
    })
    .map_err(|_| StoreError::InvalidSource)?;
    Ok(ConfirmedT2 {
        terminal: terminal.clone(),
        binding,
    })
}
pub(crate) async fn verify_t2(
    pool: &SqlitePool,
    original: &OperationSnapshot,
    proof: &NativeProof,
) -> Result<ConfirmedT2, StoreError> {
    if proof.operation() != original.operation()
        || original.state() != OperationState::Proven
        || original.revision() != 1
    {
        return Err(StoreError::InvalidProof);
    }
    let terminal = terminal_from_operation(original.operation())?;
    if proof.result().terminal.as_ref().is_none_or(|t| {
        t.sha256 != terminal.digest() || t.finished_at_ms != terminal.payload().finished_at_ms
    }) {
        return Err(StoreError::InvalidProof);
    }
    let mut c = pool.acquire().await?;
    let mut tx = c.begin().await?;
    crate::terminal_retention::validate_storage(&mut tx)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;
    if load_snapshot(&mut tx, &original.operation().envelope().operation_id)
        .await?
        .as_ref()
        != Some(original)
    {
        return Err(StoreError::InvalidSnapshot);
    }
    let result = receipt_in(&mut tx, &terminal).await?;
    tx.commit().await?;
    Ok(result)
}
pub(crate) async fn commit_t2(
    pool: &SqlitePool,
    original: &OperationSnapshot,
    proof: &NativeProof,
) -> Result<ConfirmedT2, StoreError> {
    proof_evidence(original, proof)?;
    let terminal = terminal_from_operation(original.operation())?;
    let t = terminal.payload();
    if proof
        .result()
        .terminal
        .as_ref()
        .is_none_or(|r| r.sha256 != terminal.digest() || r.finished_at_ms != t.finished_at_ms)
    {
        return Err(StoreError::InvalidProof);
    }
    let mut c = pool.acquire().await?;
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await?;
    // Reservation/event receive time follows intake: sample only after the write lock.
    // Native proof time and T1-pinned finish/output/event identities stay intact.
    let transaction_now_ms = crate::intake::now_millis().ok_or(StoreError::InvariantConflict)?;
    if load_snapshot(&mut tx, &original.operation().envelope().operation_id)
        .await?
        .as_ref()
        != Some(original)
    {
        return Err(StoreError::InvalidSnapshot);
    }
    let mut projection = Box::pin(project_terminal_in(
        &mut tx,
        &terminal,
        transaction_now_ms,
        false,
    ))
    .await?;
    projection.prove(original, proof).await?;
    projection.validate_storage().await?;
    let result = projection.receipt(&terminal).await?;
    drop(projection);
    tx.commit().await?;
    Ok(result)
}

#[cfg(test)]
fn terminal_view_from_operation(
    original: &OperationSnapshot,
) -> Result<native_step_state::terminal::TerminalPayloadView, StoreError> {
    if original.operation().envelope().kind != OperationKind::TerminalIntent {
        return Err(StoreError::InvalidProof);
    }
    let envelope = original.operation().envelope();
    let mutation: serde_json::Value = serde_json::from_str(&envelope.semantic.mutation)
        .map_err(|_| StoreError::InvalidEnvelope)?;
    let terminal = mutation
        .get("terminal")
        .ok_or(StoreError::InvalidEnvelope)?;
    if terminal["v"].as_u64() != Some(1) {
        return Err(StoreError::InvalidEnvelope);
    }
    let bytes = terminal["payload"]
        .as_str()
        .ok_or(StoreError::InvalidEnvelope)?
        .as_bytes();
    let sha256 = terminal["sha256"]
        .as_str()
        .ok_or(StoreError::InvalidEnvelope)?;
    let finished_at_ms = terminal["finished_at_ms"]
        .as_i64()
        .ok_or(StoreError::InvalidEnvelope)?;
    let lineage: serde_json::Value = serde_json::from_str(&envelope.semantic.predecessor_lineage)
        .map_err(|_| StoreError::InvalidEnvelope)?;
    let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes(
        lineage["schedule_witness"]
            .as_str()
            .ok_or(StoreError::InvalidSource)?
            .as_bytes(),
        &envelope.source.schedule_sha256,
    )
    .map_err(|_| StoreError::InvalidSource)?;
    native_step_state::queue::ValidatedSource::new(envelope.source.clone(), &witness)
        .map_err(|_| StoreError::InvalidSource)?;
    let metadata_identifier = witness
        .metadata()
        .get("id")
        .ok_or(StoreError::InvalidSource)?
        .clone();
    let binding = TerminalBinding::from_data(envelope.source.clone(), metadata_identifier)
        .map_err(|_| StoreError::InvalidSource)?;
    let view =
        native_step_state::terminal::TerminalPayloadView::from_bytes(bytes, sha256, &binding)
            .map_err(|_| StoreError::InvalidEnvelope)?;
    if view.version() != 2 || view.finished_at_ms() != finished_at_ms {
        return Err(StoreError::InvalidEnvelope);
    }
    Ok(view)
}

#[cfg(test)]
async fn validate_legacy_terminal_owner_in(
    c: &mut SqliteConnection,
    source: &native_step_state::operation::SourceFacts,
) -> Result<(), StoreError> {
    let native_step_state::operation::SourceAuthority::Schedule { outbox_id } = &source.authority
    else {
        return Err(StoreError::InvalidSource);
    };
    if *outbox_id <= 0 {
        return Err(StoreError::InvalidSource);
    }
    let owner: Option<String> =
        sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE run_id=? AND outbox_id=?")
            .bind(crate::intake::ulid_string(&source.run_id))
            .bind(*outbox_id)
            .fetch_optional(&mut *c)
            .await?;
    if owner.as_deref() != Some("legacy") {
        return Err(StoreError::InvalidSource);
    }
    Ok(())
}

/// Inactive journal T1 -> T2 path for authenticated compact V2 receipts. The
/// operation proof, legacy owner, source witness, SQL projection, V32 seal, and
/// T1 CAS all live in one immediate transaction.
#[cfg(test)]
pub(crate) async fn commit_t2_v2_for_test(
    pool: &SqlitePool,
    original: &OperationSnapshot,
    proof: &NativeProof,
    terminal: &native_step_state::terminal::TerminalPayloadView,
) -> Result<(), StoreError> {
    proof_evidence(original, proof)?;
    let pinned = terminal_view_from_operation(original)?;
    if proof.operation() != original.operation()
        || terminal.version() != 2
        || terminal.as_bytes() != pinned.as_bytes()
        || terminal.digest() != pinned.digest()
        || terminal.source() != &original.operation().envelope().source
        || proof.result().terminal.as_ref().is_none_or(|result| {
            result.sha256 != terminal.digest() || result.finished_at_ms != terminal.finished_at_ms()
        })
    {
        return Err(StoreError::InvalidProof);
    }

    let mut c = pool.acquire().await?;
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await?;
    crate::terminal_retention::validate_storage(&mut tx)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;
    if load_snapshot(&mut tx, &original.operation().envelope().operation_id)
        .await?
        .as_ref()
        != Some(original)
    {
        return Err(StoreError::InvalidSnapshot);
    }
    validate_legacy_terminal_owner_in(&mut tx, terminal.source()).await?;
    let transaction_now_ms = crate::intake::now_millis().ok_or(StoreError::InvariantConflict)?;

    let mut projection = project_terminal_data_in(
        &mut tx,
        TerminalProjection::from_view(terminal),
        transaction_now_ms,
        false,
        TerminalMatchMode::CompactV2,
        None,
    )
    .await?;
    projection.prove(original, proof).await?;
    projection.validate_storage().await?;
    drop(projection);

    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut tx, terminal).await?;
    crate::internal_source::verify_original_terminal_proof_v2_in(&mut tx, terminal).await?;
    tx.commit().await?;
    Ok(())
}

/// Read-only verification of the committed V2 T2 and its exact proven T1.
#[cfg(test)]
pub(crate) async fn verify_t2_v2_for_test(
    pool: &SqlitePool,
    original: &OperationSnapshot,
    proof: &NativeProof,
    terminal: &native_step_state::terminal::TerminalPayloadView,
) -> Result<(), StoreError> {
    let evidence = proof_evidence(original, proof)?;
    let pinned = terminal_view_from_operation(original)?;
    if terminal.version() != 2
        || terminal.as_bytes() != pinned.as_bytes()
        || terminal.digest() != pinned.digest()
        || terminal.source() != &original.operation().envelope().source
        || proof.result().terminal.as_ref().is_none_or(|result| {
            result.sha256 != terminal.digest() || result.finished_at_ms != terminal.finished_at_ms()
        })
    {
        return Err(StoreError::InvalidProof);
    }

    let mut c = pool.acquire().await?;
    let mut tx = c.begin().await?;
    crate::terminal_retention::validate_storage(&mut tx)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;
    let current = load_snapshot(&mut tx, &original.operation().envelope().operation_id)
        .await?
        .ok_or(StoreError::InvalidSnapshot)?;
    if current.operation() != original.operation()
        || current.state() != OperationState::Proven
        || current.revision() != 1
        || current.evidence() != Some(evidence.as_slice())
        || current.supersedes() != original.supersedes()
        || current.recovery_halt().is_some()
    {
        return Err(StoreError::InvalidSnapshot);
    }
    validate_legacy_terminal_owner_in(&mut tx, terminal.source()).await?;
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut tx, terminal).await?;
    crate::internal_source::verify_original_terminal_proof_v2_in(&mut tx, terminal).await?;
    tx.commit().await?;
    Ok(())
}

/// Direct-native terminal projection. The caller must first persist and read
/// back `terminal` from the queue-slot receipt under its current queue lease.
/// SQL then projects those exact immutable bytes. Replays verify the existing
/// projection instead of regenerating event IDs or generated-event matches.
pub(crate) async fn project_direct(
    pool: &SqlitePool,
    terminal: &TerminalPayload,
) -> Result<ConfirmedT2, StoreError> {
    let run = terminal.payload().source.run_id;
    let mut c = pool.acquire().await?;
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await?;
    crate::terminal_retention::validate_storage(&mut tx)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;
    let source = &terminal.payload().source;
    let run_id = crate::intake::ulid_string(&run);
    let outbox_id = match &source.authority {
        native_step_state::operation::SourceAuthority::Schedule { outbox_id } => *outbox_id,
        _ => return Err(StoreError::InvalidSource),
    };
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT owner FROM native_run_owners WHERE run_id = ? AND outbox_id = ?",
    )
    .bind(&run_id)
    .bind(outbox_id)
    .fetch_optional(&mut *tx)
    .await?;
    if owner.as_deref() != Some("direct") {
        return Err(StoreError::InvalidSource);
    }
    let unsafe_operation: i64 = sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM native_operation_intents
            WHERE run_id = ? AND (
                kind = 'terminal_intent'
                OR state NOT IN ('proven', 'no_effects', 'superseded')
                OR evidence IS NULL OR typeof(evidence) <> 'blob'
                OR length(evidence) NOT BETWEEN 1 AND 4194304
                OR recovery_halt IS NOT NULL OR revision <> 1
            )
        )",
    )
    .bind(run.as_slice())
    .fetch_one(&mut *tx)
    .await?;
    if unsafe_operation != 0 {
        return Err(StoreError::InvalidSource);
    }
    let existing: Option<String> =
        sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id = ?")
            .bind(run.as_slice())
            .fetch_optional(&mut *tx)
            .await?;
    let confirmed = if let Some(existing) = existing {
        if existing.as_bytes() != terminal.as_bytes() {
            return Err(StoreError::InvariantConflict);
        }
        let confirmed = receipt_in(&mut tx, terminal).await?;
        if terminal.payload().status == TerminalStatus::Cancelled {
            let retained = retained_source_in(&mut tx, run).await?;
            let identity = retained.source.identity();
            crate::run_trace::ensure_cancelled_run_trace_in(
                &mut tx,
                &crate::run_trace::RunIdentity {
                    run_id: identity.run_id.clone(),
                    account_id: identity.account_id.clone(),
                    workspace_id: identity.env_id.clone(),
                    app_id: identity.app_id.clone(),
                    function_id: identity.function_id.clone(),
                },
                retained.source.scheduled_at_ms(),
                terminal.payload().finished_at_ms,
                Some(terminal.payload().finish_output.as_bytes()),
            )
            .await?;
        }
        confirmed
    } else {
        let transaction_now_ms =
            crate::intake::now_millis().ok_or(StoreError::InvariantConflict)?;
        let mut first_write = Box::pin(project_terminal_in(
            &mut tx,
            terminal,
            transaction_now_ms,
            terminal.payload().status == TerminalStatus::Cancelled,
        ))
        .await?;
        let confirmed = first_write.receipt(terminal).await?;
        drop(first_write);
        confirmed
    };
    crate::terminal_retention::validate_receipt_storage(&mut tx, &run)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;
    tx.commit().await?;
    Ok(confirmed)
}

/// Revalidate a direct compact receipt's versioned source in the projection
/// transaction. V2 singles and V4 batches need their full-width witnesses and
/// nested ancestry; ordinary V1 schedule sources keep the retained-source path.
#[cfg(test)]
async fn retained_direct_versioned_source_for_test_in(
    connection: &mut SqliteConnection,
    terminal: &native_step_state::terminal::TerminalPayloadView,
    prevalidated_internal: Option<&crate::internal_source::InternalSourceSnapshot>,
) -> Result<crate::operation_store::RetainedSource, StoreError> {
    let source = terminal.source();
    if is_versioned_direct_source_for_test(source) {
        let cached_proofs = prevalidated_internal
            .map(crate::internal_source::InternalSourceSnapshot::generated_receipt_proofs)
            .unwrap_or(&[]);
        crate::operation_store::retained_source_versioned_v2_with_generated_proofs_for_test_in(
            connection,
            source,
            cached_proofs,
        )
        .await
    } else {
        retained_source_in(connection, source.run_id).await
    }
}

/// Re-read only the child's exact durable source and witness after projection.
/// The transaction already checked nested ancestry before writes, and these
/// writes cannot mutate any ancestor source or receipt.
#[cfg(test)]
async fn retained_direct_receipt_source_for_test_in(
    connection: &mut SqliteConnection,
    terminal: &native_step_state::terminal::TerminalPayloadView,
) -> Result<crate::operation_store::RetainedSource, StoreError> {
    let source = terminal.source();
    if is_versioned_direct_source_for_test(source) {
        crate::operation_store::retained_source_versioned_receipt_for_test_in(connection, source)
            .await
    } else {
        retained_source_in(connection, source.run_id).await
    }
}

#[cfg(test)]
fn is_versioned_direct_source_for_test(source: &native_step_state::operation::SourceFacts) -> bool {
    let version = serde_json::from_slice::<serde_json::Value>(source.source_payload.as_bytes())
        .ok()
        .and_then(|value| value.get("v").and_then(serde_json::Value::as_u64));
    match version {
        Some(2) => native_step_state::terminal::InternalSourceVersionedV2::from_bytes(
            source.source_payload.as_bytes(),
            &digest(source.source_payload.as_bytes()),
        )
        .is_ok_and(|versioned| {
            matches!(
                versioned.provenance,
                native_step_state::terminal::TerminalProvenanceWire::V2(_)
            )
        }),
        Some(4) => native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
            source.source_payload.as_bytes(),
            &digest(source.source_payload.as_bytes()),
        )
        .is_ok(),
        _ => false,
    }
}

/// Test-only direct-owner projection for an exact compact V2 receipt. The
/// source, witness, ownership, journal inventory, and first-write active-state
/// checks all stay inside the immediate SQLite transaction. Existing receipts
/// are verified from their sealed V32 evidence and never rematched.
#[cfg(test)]
pub(crate) async fn project_direct_v2_for_test(
    pool: &SqlitePool,
    terminal: &native_step_state::terminal::TerminalPayloadView,
    prevalidated: Option<&crate::operation_store::RetainedSource>,
) -> Result<(), StoreError> {
    if terminal.version() != 2 {
        return Err(StoreError::InvalidSource);
    }
    let run = terminal.source().run_id;
    let mut c = pool.acquire().await?;
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await?;
    crate::terminal_retention::validate_storage(&mut tx)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;

    let outbox_id = match &terminal.source().authority {
        native_step_state::operation::SourceAuthority::Schedule { outbox_id } => *outbox_id,
        _ => return Err(StoreError::InvalidSource),
    };
    let run_id = crate::intake::ulid_string(&run);
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT owner FROM native_run_owners WHERE run_id = ? AND outbox_id = ?",
    )
    .bind(&run_id)
    .bind(outbox_id)
    .fetch_optional(&mut *tx)
    .await?;
    if owner.as_deref() != Some("direct") {
        return Err(StoreError::InvalidSource);
    }

    let unsafe_operation: i64 = sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM native_operation_intents
            WHERE run_id = ? AND (
                kind = 'terminal_intent'
                OR state NOT IN ('proven', 'no_effects', 'superseded')
                OR evidence IS NULL OR typeof(evidence) <> 'blob'
                OR length(evidence) NOT BETWEEN 1 AND 4194304
                OR recovery_halt IS NOT NULL OR revision <> 1
            )
        )",
    )
    .bind(run.as_slice())
    .fetch_one(&mut *tx)
    .await?;
    if unsafe_operation != 0 {
        return Err(StoreError::InvalidSource);
    }

    let retained = match prevalidated {
        Some(prevalidated) => {
            if prevalidated.facts != *terminal.source()
                || prevalidated.internal.is_none()
                || prevalidated.versioned.is_none()
            {
                return Err(StoreError::InvalidSource);
            }
            let current = retained_direct_versioned_source_for_test_in(
                &mut tx,
                terminal,
                prevalidated.internal.as_ref(),
            )
            .await?;
            if current.facts != prevalidated.facts
                || current.witness.as_bytes() != prevalidated.witness.as_bytes()
                || current.witness.digest() != prevalidated.witness.digest()
                || current.versioned.is_none()
            {
                return Err(StoreError::InvalidSource);
            }
            current
        }
        None => retained_direct_versioned_source_for_test_in(&mut tx, terminal, None).await?,
    };
    if retained.facts != *terminal.source() {
        return Err(StoreError::InvalidSource);
    }
    let metadata_identifier = retained
        .witness
        .metadata()
        .get("id")
        .ok_or(StoreError::InvalidSource)?;
    if terminal.version() != 2 || terminal.metadata_identifier() != metadata_identifier.as_str() {
        return Err(StoreError::InvalidSource);
    }

    let existing: Option<String> =
        sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id = ?")
            .bind(run.as_slice())
            .fetch_optional(&mut *tx)
            .await?;
    if let Some(existing) = existing {
        if existing.as_bytes() != terminal.as_bytes() {
            return Err(StoreError::InvariantConflict);
        }
        crate::compact_terminal_evidence::verify_v32_receipt_direct_test_in(
            &mut tx, terminal, retained,
        )
        .await?;
        crate::terminal_retention::validate_receipt_storage(&mut tx, &run)
            .await
            .map_err(|_| StoreError::InvalidSnapshot)?;
        tx.commit().await?;
        return Ok(());
    }

    let transaction_now_ms = crate::intake::now_millis().ok_or(StoreError::InvariantConflict)?;
    let mut projection = project_terminal_data_with_retained_in(
        &mut tx,
        TerminalProjection::from_view(terminal),
        transaction_now_ms,
        false,
        TerminalMatchMode::CompactV2,
        None,
        retained,
    )
    .await?;
    projection.validate_storage().await?;
    drop(projection);
    let retained = retained_direct_receipt_source_for_test_in(&mut tx, terminal).await?;
    crate::compact_terminal_evidence::verify_v32_receipt_direct_test_in(
        &mut tx, terminal, retained,
    )
    .await?;
    crate::terminal_retention::validate_receipt_storage(&mut tx, &run)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;
    tx.commit().await?;
    Ok(())
}

/// Shared first-write projection used by journaled T2 and the isolated direct
/// receipt path. The SQL transaction owns every legacy row, match decision,
/// child outbox row, trace update, and retention seal as one unit.
async fn project_terminal_in<'tx, 'db>(
    tx: &'tx mut sqlx::Transaction<'db, sqlx::Sqlite>,
    terminal: &TerminalPayload,
    transaction_now_ms: i64,
    allow_blocked_cancel: bool,
) -> Result<ProjectedFirstWrite<'tx, 'db>, StoreError> {
    project_terminal_data_in(
        tx,
        TerminalProjection::from_payload(terminal),
        transaction_now_ms,
        allow_blocked_cancel,
        TerminalMatchMode::Legacy,
        Some(terminal),
    )
    .await
}

/// Test-only first-write projection for an authenticated compact V2 view. The
/// payload view is the sole terminal input; no V1 terminal is synthesized.
#[cfg(test)]
pub(crate) async fn project_terminal_v2_for_test_in<'tx, 'db>(
    tx: &'tx mut sqlx::Transaction<'db, sqlx::Sqlite>,
    terminal_view: &native_step_state::terminal::TerminalPayloadView,
    transaction_now_ms: i64,
    allow_blocked_cancel: bool,
) -> Result<(), StoreError> {
    let mut projection = project_terminal_data_in(
        tx,
        TerminalProjection::from_view(terminal_view),
        transaction_now_ms,
        allow_blocked_cancel,
        TerminalMatchMode::CompactV2,
        None,
    )
    .await?;
    projection.validate_storage().await?;
    drop(projection);
    Ok(())
}

async fn project_terminal_data_in<'tx, 'db>(
    tx: &'tx mut sqlx::Transaction<'db, sqlx::Sqlite>,
    terminal: TerminalProjection<'_>,
    transaction_now_ms: i64,
    allow_blocked_cancel: bool,
    matcher_mode: TerminalMatchMode,
    legacy_terminal: Option<&TerminalPayload>,
) -> Result<ProjectedFirstWrite<'tx, 'db>, StoreError> {
    let run = terminal.source.run_id;
    #[cfg(test)]
    let retained = {
        let source_version =
            serde_json::from_slice::<serde_json::Value>(terminal.source.source_payload.as_bytes())
                .ok()
                .and_then(|value| value.get("v").and_then(serde_json::Value::as_u64));
        let nested_internal = matches!(&matcher_mode, TerminalMatchMode::CompactV2)
            && match source_version {
                Some(2) => native_step_state::terminal::InternalSourceVersionedV2::from_bytes(
                    terminal.source.source_payload.as_bytes(),
                    &digest(terminal.source.source_payload.as_bytes()),
                )
                .is_ok_and(|source| {
                    matches!(
                        source.provenance,
                        native_step_state::terminal::TerminalProvenanceWire::V2(_)
                    )
                }),
                Some(4) => {
                    native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
                        terminal.source.source_payload.as_bytes(),
                        &digest(terminal.source.source_payload.as_bytes()),
                    )
                    .is_ok()
                }
                _ => false,
            };
        if nested_internal {
            crate::operation_store::retained_source_versioned_for_test_in(tx, terminal.source)
                .await?
        } else {
            retained_source_in(tx, run).await?
        }
    };
    #[cfg(not(test))]
    let retained = retained_source_in(tx, run).await?;

    project_terminal_data_with_retained_in(
        tx,
        terminal,
        transaction_now_ms,
        allow_blocked_cancel,
        matcher_mode,
        legacy_terminal,
        retained,
    )
    .await
}

async fn project_terminal_data_with_retained_in<'tx, 'db>(
    tx: &'tx mut sqlx::Transaction<'db, sqlx::Sqlite>,
    terminal: TerminalProjection<'_>,
    transaction_now_ms: i64,
    allow_blocked_cancel: bool,
    matcher_mode: TerminalMatchMode,
    legacy_terminal: Option<&TerminalPayload>,
    retained: crate::operation_store::RetainedSource,
) -> Result<ProjectedFirstWrite<'tx, 'db>, StoreError> {
    let t = terminal;
    let run = t.source.run_id;
    if retained.facts != *t.source {
        return Err(StoreError::InvalidSource);
    }
    let active: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_run_status
         WHERE run_id = ? AND status IN ('queued', 'running')
           AND (blocked_reason IS NULL OR ?)",
    )
    .bind(run.as_slice())
    .bind(allow_blocked_cancel)
    .fetch_one(&mut **tx)
    .await?;
    if active != 1 {
        return Err(StoreError::InvalidSource);
    }
    let parent_run = run_snapshot(tx, &run).await?;
    let parent_event = event_snapshot(tx, &parent_run.event_id).await?;
    #[cfg(test)]
    let parent_event_matches = if let Some(versioned_source) = &retained.versioned {
        source_event_matches_versioned(tx, &parent_event, versioned_source).await?
    } else {
        source_event_matches(tx, &parent_event, &retained.source).await?
    };
    #[cfg(not(test))]
    let parent_event_matches = source_event_matches(tx, &parent_event, &retained.source).await?;
    if !parent_event_matches {
        return Err(StoreError::InvalidSource);
    }
    one(
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
            .bind(run.as_slice())
            .bind(std::str::from_utf8(t.bytes).map_err(|_| StoreError::InvalidSource)?)
            .execute(&mut **tx)
            .await?
            .rows_affected(),
    )?;
    #[cfg(test)]
    let history_metadata = retained.witness.metadata();
    #[cfg(not(test))]
    let history_metadata = retained.witness.metadata();
    let history_identifier: native_step_state::run_state::Identifier = serde_json::from_str(
        history_metadata
            .get("id")
            .ok_or(StoreError::InvalidSource)?,
    )
    .map_err(|_| StoreError::InvalidSource)?;
    let history_type = match t.status {
        native_step_state::terminal::TerminalStatus::Completed => {
            crate::history_store::HistoryType::FunctionCompleted
        }
        native_step_state::terminal::TerminalStatus::Failed => {
            crate::history_store::HistoryType::FunctionFailed
        }
        native_step_state::terminal::TerminalStatus::Cancelled => {
            crate::history_store::HistoryType::FunctionCancelled
        }
    };
    #[cfg(test)]
    let fact = if let Some(versioned_source) = &retained.versioned {
        crate::history_store::fact_from_versioned_source_item(
            versioned_source,
            &history_identifier,
            t.attempt,
            t.group_id,
            history_type,
        )
    } else {
        crate::history_store::fact_from_source_item(
            &retained.source,
            &history_identifier,
            t.attempt,
            t.group_id,
            history_type,
        )
    }
    .map_err(|_| StoreError::InvalidSource)?;
    #[cfg(not(test))]
    let fact = crate::history_store::fact_from_source_item(
        &retained.source,
        &history_identifier,
        t.attempt,
        t.group_id,
        history_type,
    )
    .map_err(|_| StoreError::InvalidSource)?;
    let history_result = match t.status {
        native_step_state::terminal::TerminalStatus::Cancelled => None,
        native_step_state::terminal::TerminalStatus::Completed
        | native_step_state::terminal::TerminalStatus::Failed => {
            let (output, raw_output, size_bytes) = if let Some(history_result) = t.history_result {
                let size_bytes = history_result.raw_output.as_str().map_or_else(
                    || {
                        serde_json::to_vec(&history_result.raw_output)
                            .map_or(0, |value| value.len())
                    },
                    |value| value.len(),
                );
                (
                    history_result.output.clone(),
                    history_result.raw_output.clone(),
                    size_bytes,
                )
            } else {
                let raw_output = match t.output {
                    native_step_state::terminal::TerminalOutputV1::Object(raw)
                    | native_step_state::terminal::TerminalOutputV1::RawJson(raw) => {
                        serde_json::from_str(raw)
                            .unwrap_or_else(|_| serde_json::Value::String(raw.clone()))
                    }
                    native_step_state::terminal::TerminalOutputV1::Text(text) => {
                        serde_json::Value::String(text.clone())
                    }
                    native_step_state::terminal::TerminalOutputV1::Absent
                    | native_step_state::terminal::TerminalOutputV1::Empty => {
                        serde_json::Value::Null
                    }
                };
                let size_bytes = match t.output {
                    native_step_state::terminal::TerminalOutputV1::Object(raw)
                    | native_step_state::terminal::TerminalOutputV1::RawJson(raw) => raw.len(),
                    native_step_state::terminal::TerminalOutputV1::Text(text) => text.len(),
                    native_step_state::terminal::TerminalOutputV1::Absent
                    | native_step_state::terminal::TerminalOutputV1::Empty => 0,
                };
                (t.finish_output.to_owned(), raw_output, size_bytes)
            };
            Some(crate::history_store::HistoryResult {
                duration_ms: 0,
                error_code: None,
                framework: None,
                response_headers: None,
                output,
                raw_output,
                platform: None,
                sdk_language: String::new(),
                sdk_version: String::new(),
                size_bytes: i64::try_from(size_bytes).unwrap_or(i64::MAX),
                stack: None,
            })
        }
    };
    let mut fact = fact;
    fact.result = history_result;
    let terminal_write = crate::history_store::TerminalWrite {
        operation_key: format!(
            "function-terminal:{}:{}",
            crate::intake::ulid_string(&run),
            t.status.as_str()
        ),
        finish: crate::history_store::TerminalFinish {
            run_id: ulid::Ulid::from_bytes(run),
            status: t.status,
            completed_step_count: 0,
            created_at: t.finished_at.to_owned(),
            created_at_ms: t.finished_at_ms,
            output: t.finish_output.to_owned(),
        },
        history: fact,
    };
    let finish_reference = crate::history_store::SqliteHistoryTerminalRepository
        .write_terminal(&mut **tx, &terminal_write)
        .await?;
    one(sqlx::query(
        "UPDATE native_run_status
             SET status = ?, blocked_reason = CASE WHEN ? THEN NULL ELSE blocked_reason END
             WHERE run_id = ? AND status IN ('queued', 'running')
               AND (blocked_reason IS NULL OR ?)",
    )
    .bind(t.status.native_status())
    .bind(allow_blocked_cancel)
    .bind(run.as_slice())
    .bind(allow_blocked_cancel)
    .execute(&mut **tx)
    .await?
    .rows_affected())?;
    let identity = retained.source.identity();
    let trace_identity = crate::run_trace::RunIdentity {
        run_id: identity.run_id.clone(),
        account_id: identity.account_id.clone(),
        workspace_id: identity.env_id.clone(),
        app_id: identity.app_id.clone(),
        function_id: identity.function_id.clone(),
    };
    match t.status {
        native_step_state::terminal::TerminalStatus::Completed => {
            crate::run_trace::finish_run_with_error_in(
                tx,
                &trace_identity.run_id,
                crate::run_trace::RUN_COMPLETED,
                t.finished_at_ms,
                Some(t.finish_output.as_bytes()),
                t.error_json.map(str::as_bytes),
            )
            .await?;
        }
        native_step_state::terminal::TerminalStatus::Failed => {
            crate::run_trace::finish_run_with_error_in(
                tx,
                &trace_identity.run_id,
                crate::run_trace::RUN_FAILED,
                t.finished_at_ms,
                Some(t.finish_output.as_bytes()),
                t.error_json.map(str::as_bytes),
            )
            .await?;
        }
        native_step_state::terminal::TerminalStatus::Cancelled => {
            crate::run_trace::finish_run_with_error_in(
                tx,
                &trace_identity.run_id,
                crate::run_trace::RUN_CANCELLED,
                t.finished_at_ms,
                Some(t.finish_output.as_bytes()),
                t.error_json.map(str::as_bytes),
            )
            .await?;
            crate::run_trace::ensure_cancelled_run_trace_in(
                tx,
                &trace_identity,
                retained.source.scheduled_at_ms(),
                t.finished_at_ms,
                Some(t.finish_output.as_bytes()),
            )
            .await?;
        }
    }
    // The run's pauses end with it: its cancel pauses (Go deletes them when a
    // match finds the run gone) and, for a cancelled run, the waits/invokes
    // executor.Cancel consumes. A cancellation that matched while this run
    // finished is discarded here, so the run finalizes once.
    crate::pause::remove_run(
        tx,
        &crate::intake::ulid_string(&run),
        t.status.as_str() == "Cancelled",
    )
    .await?;
    let finish = FinishSnapshot {
        rowid: finish_reference.rowid,
        run_id: run,
        status: t.status.as_str().into(),
        completed_step_count: 0,
        created_at: t.finished_at.to_owned(),
        output: t.finish_output.to_owned(),
    };
    for (kind, role, row, target) in [
        (
            "source",
            "parent",
            Some(sql_schedule_id(&t.source.authority)?),
            None,
        ),
        ("status", "parent", None, Some(run)),
        ("run", "parent", Some(parent_run.rowid), Some(run)),
        (
            "event",
            "parent",
            Some(parent_event.rowid),
            Some(parent_event.internal_id),
        ),
        ("finish", "finish", Some(finish.rowid), Some(run)),
    ] {
        link(tx, &run, kind, role, row, target.as_ref()).await?;
    }
    let projected_parent_event = (parent_event.rowid, parent_event.internal_id);
    match matcher_mode {
        TerminalMatchMode::Legacy => {
            write_legacy_match_evidence(
                tx,
                legacy_terminal.ok_or(StoreError::InvalidSource)?,
                transaction_now_ms,
                parent_run,
                parent_event,
                finish,
            )
            .await?;
        }
        #[cfg(test)]
        TerminalMatchMode::CompactV2 => {
            let view = t.view.ok_or(StoreError::InvalidSource)?;
            if view.version() != 2
                || view.source() != t.source
                || view.status() != t.status
                || view.completed_step_count() != t.completed_step_count
                || view.finished_at_ms() != t.finished_at_ms
                || view.finished_at() != t.finished_at
                || view.output() != t.output
                || view.error_json() != t.error_json
                || view.finish_output() != t.finish_output
                || view.attempt() != t.attempt
                || view.group_id() != t.group_id
                || view.history_result() != t.history_result
                || view.generated_count() != t.generated_count
                || view.as_bytes() != t.bytes
                || view.digest() != t.digest
            {
                return Err(StoreError::InvalidSource);
            }
            let parent_event_facts =
                crate::compact_terminal_evidence::EventRowFactsV2::from_snapshot(&parent_event);
            Box::pin(matcher::match_terminal_v2(
                &mut *tx,
                view,
                transaction_now_ms,
                &parent_run,
                &parent_event_facts,
                &finish,
            ))
            .await?;
        }
    }
    Ok(ProjectedFirstWrite {
        tx,
        run_id: run,
        terminal_sha256: t.digest.to_owned(),
        retained,
        parent_event: projected_parent_event,
    })
}

async fn write_legacy_match_evidence(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayload,
    transaction_now_ms: i64,
    parent_run: crate::internal_source::RunSnapshot,
    parent_event: crate::internal_source::EventSnapshot,
    finish: FinishSnapshot,
) -> Result<(), StoreError> {
    let (generated_events, matches) =
        matcher::match_generated(connection, terminal, transaction_now_ms).await?;
    let evidence = MatchEvidenceV1 {
        v: 1,
        terminal_sha256: terminal.digest().into(),
        parent_run,
        parent_event,
        finish,
        generated_events,
        matches,
    };
    let bytes = evidence.bounded_bytes()?;
    let text = std::str::from_utf8(&bytes).map_err(|_| StoreError::InvalidSource)?;
    one(sqlx::query(
        "UPDATE native_finalizations SET match_evidence=?
             WHERE run_id=? AND match_evidence IS NULL AND reconciled_at IS NULL",
    )
    .bind(text)
    .bind(terminal.payload().source.run_id.as_slice())
    .execute(connection)
    .await?
    .rows_affected())?;
    Ok(())
}

/// Test-only entry point for the production V1 match-evidence writer.
#[cfg(test)]
pub(crate) async fn write_legacy_match_evidence_for_test_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayload,
    transaction_now_ms: i64,
) -> Result<(), StoreError> {
    let parent_run = run_snapshot(connection, &terminal.payload().source.run_id).await?;
    let parent_event = event_snapshot(connection, &parent_run.event_id).await?;
    let finish = FinishSnapshot {
        rowid: 0,
        run_id: terminal.payload().source.run_id,
        status: terminal.payload().status.as_str().into(),
        completed_step_count: terminal.payload().completed_step_count,
        created_at: terminal.payload().finished_at.clone(),
        output: terminal.payload().finish_output.clone(),
    };
    write_legacy_match_evidence(
        connection,
        terminal,
        transaction_now_ms,
        parent_run,
        parent_event,
        finish,
    )
    .await
}

pub(crate) async fn arm_finalizing(
    pool: &SqlitePool,
    op: &StoredOperation,
    confirmed: &ConfirmedT2,
    at: i64,
) -> Result<ArmResult, StoreError> {
    if op.envelope().source != confirmed.terminal.payload().source
        || !matches!(
            op.envelope().kind,
            OperationKind::Claim
                | OperationKind::Scavenge
                | OperationKind::Renew
                | OperationKind::FinalizeCleanup
        )
        || !(0..op.envelope().send_deadline_ms).contains(&at)
    {
        return Err(StoreError::InvalidProof);
    }
    let mut c = pool.acquire().await?;
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await?;
    crate::terminal_retention::validate_storage(&mut tx)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;
    let current = receipt_in(&mut tx, &confirmed.terminal).await?;
    if current.binding.as_bytes() != confirmed.binding.as_bytes() {
        return Err(StoreError::InvalidSnapshot);
    }
    if let Some(s) = load_snapshot(&mut tx, &op.envelope().operation_id).await? {
        if s.operation() != op {
            return Err(StoreError::InvalidSnapshot);
        }
        tx.commit().await?;
        return Ok(ArmResult::Existing(s));
    }
    if blocked(&mut tx).await? || !read_pending(&mut tx).await?.is_empty() {
        return Ok(ArmResult::Lost);
    }
    let reconciled: Option<String> =
        sqlx::query_scalar("SELECT reconciled_at FROM native_finalizations WHERE rowid=?")
            .bind(confirmed.binding.data().receipt_rowid)
            .fetch_one(&mut *tx)
            .await?;
    if reconciled.is_some() {
        return Err(StoreError::InvalidSnapshot);
    }
    let s = insert(&mut tx, op, None).await?;
    tx.commit().await?;
    Ok(ArmResult::Inserted(InsertedPermit { snapshot: s }))
}
pub(crate) async fn confirm_finalizing(
    pool: &SqlitePool,
    s: &OperationSnapshot,
    proof: &NativeProof,
    confirmed: &ConfirmedT2,
) -> Result<(), StoreError> {
    if s.operation().envelope().source != confirmed.terminal.payload().source
        || !matches!(
            s.operation().envelope().kind,
            OperationKind::Claim | OperationKind::Scavenge | OperationKind::Renew
        )
        || proof.result().state.phase != "finalizing"
        || proof
            .result()
            .terminal
            .as_ref()
            .is_none_or(|t| t.sha256 != confirmed.terminal.digest())
    {
        return Err(StoreError::InvalidProof);
    }
    let mut c = pool.acquire().await?;
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await?;
    let actual = receipt_in(&mut tx, &confirmed.terminal).await?;
    if actual.binding.as_bytes() != confirmed.binding.as_bytes() {
        return Err(StoreError::InvalidSnapshot);
    }
    prove_in(&mut tx, s, proof).await?;
    tx.commit().await?;
    Ok(())
}
pub(crate) async fn commit_t4(
    pool: &SqlitePool,
    s: &OperationSnapshot,
    proof: &NativeProof,
    confirmed: &ConfirmedT2,
) -> Result<ConfirmedT4, StoreError> {
    if s.operation().envelope().source != confirmed.terminal.payload().source
        || s.operation().envelope().kind != OperationKind::FinalizeCleanup
        || proof
            .result()
            .cleanup
            .as_ref()
            .is_none_or(|c| c.binding_sha256 != confirmed.binding.digest())
        || proof
            .result()
            .terminal
            .as_ref()
            .is_none_or(|t| t.sha256 != confirmed.terminal.digest())
    {
        return Err(StoreError::InvalidProof);
    }
    let mut c = pool.acquire().await?;
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await?;
    crate::terminal_retention::validate_storage(&mut tx)
        .await
        .map_err(|_| StoreError::InvalidSnapshot)?;
    let actual = receipt_in(&mut tx, &confirmed.terminal).await?;
    if actual.binding.as_bytes() != confirmed.binding.as_bytes() {
        return Err(StoreError::InvalidSnapshot);
    }
    let text = crate::intake::sqlite_timestamp(proof.observed_at_ms());
    let b = confirmed.binding.data();
    one(sqlx::query("UPDATE native_finalizations SET reconciled_at=? WHERE rowid=? AND run_id=? AND payload=? AND match_evidence IS NOT NULL AND reconciled_at IS NULL").bind(&text).bind(b.receipt_rowid).bind(confirmed.terminal.payload().source.run_id.as_slice()).bind(std::str::from_utf8(confirmed.terminal.as_bytes()).map_err(|_|StoreError::InvalidSource)?).execute(&mut *tx).await?.rows_affected())?;
    prove_in(&mut tx, s, proof).await?;
    let actual: Option<String> =
        sqlx::query_scalar("SELECT reconciled_at FROM native_finalizations WHERE rowid=?")
            .bind(b.receipt_rowid)
            .fetch_one(&mut *tx)
            .await?;
    if actual.as_deref() != Some(&text) {
        return Err(StoreError::InvalidSnapshot);
    }
    tx.commit().await?;
    Ok(ConfirmedT4(()))
}
async fn link(
    c: &mut SqliteConnection,
    parent: &[u8; 16],
    kind: &str,
    role: &str,
    row: Option<i64>,
    target: Option<&[u8; 16]>,
) -> Result<(), StoreError> {
    one(sqlx::query("INSERT INTO native_terminal_links(receipt_run_id,kind,role,target_rowid,target_id) VALUES(?,?,?,?,?)").bind(parent.as_slice()).bind(kind).bind(role).bind(row).bind(target.map(|v|v.as_slice())).execute(c).await?.rows_affected())
}
async fn run_snapshot(c: &mut SqliteConnection, id: &[u8; 16]) -> Result<RunSnapshot, StoreError> {
    let rows = sqlx::query("SELECT rowid,* FROM function_runs WHERE run_id=? LIMIT 2")
        .bind(id.as_slice())
        .fetch_all(c)
        .await?;
    if rows.len() != 1 {
        return Err(StoreError::InvalidSource);
    }
    let r = &rows[0];
    let event_id: Vec<u8> = r.try_get("event_id")?;
    let batch: Option<Vec<u8>> = r.try_get("batch_id")?;
    let original: Option<Vec<u8>> = r.try_get("original_run_id")?;
    let mut s = RunSnapshot {
        rowid: r.try_get("rowid")?,
        run_id: *id,
        run_started_at: r.try_get("run_started_at")?,
        function_id: r.try_get("function_id")?,
        function_version: r.try_get("function_version")?,
        trigger_type: r.try_get("trigger_type")?,
        event_id: event_id.try_into().map_err(|_| StoreError::InvalidSource)?,
        batch_id: batch
            .map(|v| v.try_into().map_err(|_| StoreError::InvalidSource))
            .transpose()?,
        original_run_id: original
            .map(|v| v.try_into().map_err(|_| StoreError::InvalidSource))
            .transpose()?,
        cron: r.try_get("cron")?,
        workspace_id: r.try_get("workspace_id")?,
        original_row_json: String::new(),
    };
    s.original_row_json = json!([
        s.run_id,
        s.run_started_at,
        s.function_id,
        s.function_version,
        s.trigger_type,
        s.event_id,
        s.batch_id,
        s.original_run_id,
        s.cron,
        s.workspace_id
    ])
    .to_string();
    Ok(s)
}
async fn event_snapshot(
    c: &mut SqliteConnection,
    id: &[u8; 16],
) -> Result<EventSnapshot, StoreError> {
    let rows = sqlx::query("SELECT rowid,* FROM events WHERE internal_id=? LIMIT 2")
        .bind(id.as_slice())
        .fetch_all(c)
        .await?;
    if rows.len() != 1 {
        return Err(StoreError::InvalidSource);
    }
    let r = &rows[0];
    let mut s = EventSnapshot {
        rowid: r.try_get("rowid")?,
        internal_id: *id,
        account_id: r.try_get("account_id")?,
        workspace_id: r.try_get("workspace_id")?,
        source: r.try_get("source")?,
        source_id: r.try_get("source_id")?,
        received_at: r.try_get("received_at")?,
        event_id: r.try_get("event_id")?,
        event_name: r.try_get("event_name")?,
        event_data: r.try_get("event_data")?,
        event_user: r.try_get("event_user")?,
        event_v: r.try_get("event_v")?,
        event_ts: r.try_get("event_ts")?,
        original_row_json: String::new(),
        generated_index: None,
        publication_json: None,
        delivery_event_json: None,
    };
    s.original_row_json = json!([
        s.internal_id,
        s.account_id,
        s.workspace_id,
        s.source,
        s.source_id,
        s.received_at,
        s.event_id,
        s.event_name,
        s.event_data,
        s.event_user,
        s.event_v,
        s.event_ts
    ])
    .to_string();
    Ok(s)
}
