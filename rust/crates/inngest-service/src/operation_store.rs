//! Inactive B storage foundation; this module never reads or mutates Valkey.
//!
//! The native codec owns `StorageEnvelopeV1` and its exact outer bytes/hash.
//! SQLite persists that identity verbatim. Deserializing the shared format
//! confers no native authority; source admission and SQL snapshots remain local.
//!
//! Proof/admission inputs below are storage attestations. The inactive shared
//! dispatcher privately pairs native proof with original snapshots and consumes
//! each confirmed-insert acknowledgement before its single send future. Cancellation or a lost COMMIT reply returns no permit;
//! reloading an equal row can only return Existing. No transaction spans native I/O.

use native_step_state::operation::OperationError;
pub use native_step_state::operation::{
    MAX_OPERATION_BYTES, OperationKind, SemanticFacts, SourceAuthority, SourceFacts,
    StorageEnvelopeV1, StoredOperation,
};
use native_step_state::schedule::{PreparedScheduleV1, ScheduleSource};
#[cfg(test)]
use native_step_state::schedule::{VersionedPreparedScheduleV1, VersionedScheduleSource};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool, sqlite::SqliteRow};
pub const PENDING_SCAN_LIMIT: i64 = 33;
const MAX_MS: i64 = (1_i64 << 53) - 1;
const QUEUE_KEY: &str = "{queue}:queue:item";

#[derive(Debug)]
pub enum StoreError {
    Sqlite(sqlx::Error),
    History(crate::history_store::HistoryRepositoryError),
    InvalidEnvelope,
    InvalidSource,
    UnsupportedSource,
    InvalidSnapshot,
    InvalidProof,
    InvariantConflict,
    PendingOverflow,
}
impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "operation storage: {self:?}")
    }
}
impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(error) => Some(error),
            Self::History(error) => Some(error),
            _ => None,
        }
    }
}
impl From<sqlx::Error> for StoreError {
    fn from(value: sqlx::Error) -> Self {
        Self::Sqlite(value)
    }
}
impl From<crate::history_store::HistoryRepositoryError> for StoreError {
    fn from(value: crate::history_store::HistoryRepositoryError) -> Self {
        Self::History(value)
    }
}

// Keep SQL labels closed here; native codec internals are not SQL APIs.
fn sql_kind(kind: OperationKind) -> &'static str {
    match kind {
        OperationKind::Claim => "claim",
        OperationKind::Renew => "renew",
        OperationKind::Scavenge => "scavenge",
        OperationKind::MarkStarted => "mark_started",
        OperationKind::Continue => "continue",
        OperationKind::Retry => "retry",
        OperationKind::TerminalIntent => "terminal_intent",
        OperationKind::FinalizeCleanup => "finalize_cleanup",
    }
}
fn sql_schedule_id(authority: &SourceAuthority) -> Result<i64, StoreError> {
    match authority {
        SourceAuthority::Schedule { outbox_id } if *outbox_id > 0 => Ok(*outbox_id),
        SourceAuthority::Schedule { .. } => Err(StoreError::InvalidSource),
        SourceAuthority::Adoption { .. } => Err(StoreError::UnsupportedSource),
    }
}
fn codec_error(error: OperationError) -> StoreError {
    match error {
        OperationError::InvalidEnvelope | OperationError::InvalidCatalog => {
            StoreError::InvalidEnvelope
        }
        OperationError::InvalidSource => StoreError::InvalidSource,
        OperationError::UnsupportedSource => StoreError::UnsupportedSource,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationState {
    Pending,
    Proven,
    NoEffects,
    Superseded,
    Halted,
}
impl OperationState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Proven => "proven",
            Self::NoEffects => "no_effects",
            Self::Superseded => "superseded",
            Self::Halted => "halted",
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationSnapshot {
    operation: StoredOperation,
    revision: i64,
    state: OperationState,
    evidence: Option<Vec<u8>>,
    supersedes: Option<String>,
    recovery_halt: Option<String>,
}
impl OperationSnapshot {
    pub fn operation(&self) -> &StoredOperation {
        &self.operation
    }
    pub fn revision(&self) -> i64 {
        self.revision
    }
    pub fn state(&self) -> OperationState {
        self.state
    }
    pub fn evidence(&self) -> Option<&[u8]> {
        self.evidence.as_deref()
    }
    pub fn supersedes(&self) -> Option<&str> {
        self.supersedes.as_deref()
    }
    pub fn recovery_halt(&self) -> Option<&str> {
        self.recovery_halt.as_deref()
    }
}

/// Storage acknowledgement of the original inserted snapshot, non-Clone.
/// It is not a native send capability. The future coordinator must wrap/consume
/// it privately before its one send.
#[derive(Debug)]
pub struct InsertedPermit {
    snapshot: OperationSnapshot,
}
impl InsertedPermit {
    pub fn operation(&self) -> &StoredOperation {
        self.snapshot.operation()
    }
    pub fn snapshot(&self) -> &OperationSnapshot {
        &self.snapshot
    }
    pub fn consume(self) -> ArmedOperation {
        ArmedOperation {
            snapshot: self.snapshot,
        }
    }
}
#[derive(Debug)]
pub struct ArmedOperation {
    snapshot: OperationSnapshot,
}
impl ArmedOperation {
    pub fn operation(&self) -> &StoredOperation {
        self.snapshot.operation()
    }
    pub fn snapshot(&self) -> &OperationSnapshot {
        &self.snapshot
    }
}
#[derive(Debug)]
pub enum ArmResult {
    Inserted(InsertedPermit),
    Existing(OperationSnapshot),
    Lost,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CasResult {
    Written,
    Lost,
}

/// Pending A is admissible only after the native owner has verified its matching
/// permanent applied receipt. Neither this enum nor SQL verifies that receipt.
#[derive(Debug)]
pub enum ScheduleAdmission {
    Applied,
    VerifiedPending {
        source_sha256: String,
        schedule_sha256: String,
        evidence: Vec<u8>,
    },
}
#[derive(Debug)]
pub struct AdmissionInput {
    pub observed_at_ms: i64,
    pub schedule: ScheduleAdmission,
}

/// Inputs from a VERIFIED native owner. Constructing this public storage value
/// does not verify its contents or grant HTTP/native mutation authority. The next
/// package must introduce opaque inspector proofs and keep this adapter private.
#[derive(Debug)]
pub struct NativeEvidenceInput {
    pub operation_id: String,
    pub operation_sha256: String,
    pub revision: i64,
    pub send_deadline_ms: i64,
    pub observed_at_ms: i64,
    pub evidence: Vec<u8>,
}
#[derive(Debug)]
pub struct OperationProof(pub NativeEvidenceInput);
#[derive(Debug)]
pub struct FreshNoEffectsProof(pub NativeEvidenceInput);
#[derive(Debug)]
pub struct UnchangedProof(pub NativeEvidenceInput);

/// The native owner must verify the selected route against the unchanged exact
/// snapshot. Retirement carries diagnostic output/successor facts but grants no
/// right to apply an expired owner's continuation on a new owner.
#[derive(Debug)]
pub enum ReplacementInput {
    CarryEquivalent {
        proof: UnchangedProof,
        replacement: StoredOperation,
    },
    RetireThroughScavenge {
        proof: UnchangedProof,
        replacement: StoredOperation,
    },
}

// Classification only: the genuine service invocation and original-snapshot
// proof/CAS gates remain mandatory.
pub(super) fn ordinary_continue_profile(operation: &StoredOperation) -> bool {
    let envelope = operation.envelope();
    // All outer kinds must match their complete native catalog and capture.
    let Ok(prepared) = native_step_state::queue::PreparedQueueOperation::from_bytes(
        operation.as_bytes(),
        operation.sha256(),
    ) else {
        return false;
    };
    // Go saveStep: a Continue saves either step data or a step error
    // (edge-error successor); both are ordinary continuations.
    envelope.kind != OperationKind::Continue || prepared.continuation_kind().is_some()
}

fn validate_evidence(
    snapshot: &OperationSnapshot,
    proof: &NativeEvidenceInput,
) -> Result<(), StoreError> {
    let e = snapshot.operation.envelope();
    if !ordinary_continue_profile(snapshot.operation())
        || proof.operation_id != e.operation_id
        || proof.operation_sha256 != snapshot.operation.sha256()
        || proof.revision != snapshot.revision
        || proof.send_deadline_ms != e.send_deadline_ms
        || !(0..=MAX_MS).contains(&proof.observed_at_ms)
        || proof.evidence.is_empty()
        || proof.evidence.len() > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES
    {
        return Err(StoreError::InvalidProof);
    }
    Ok(())
}

fn decode(row: SqliteRow) -> Result<OperationSnapshot, StoreError> {
    let bytes: Vec<u8> = row.try_get("operation_payload")?;
    let sha: String = row.try_get("operation_sha256")?;
    let operation = StoredOperation::from_bytes(&bytes, &sha).map_err(codec_error)?;
    let e = operation.envelope();
    let run: Vec<u8> = row.try_get("run_id")?;
    let state = match row.try_get::<String, _>("state")?.as_str() {
        "pending" => OperationState::Pending,
        "proven" => OperationState::Proven,
        "no_effects" => OperationState::NoEffects,
        "superseded" => OperationState::Superseded,
        "halted" => OperationState::Halted,
        _ => return Err(StoreError::InvalidSnapshot),
    };
    let revision: i64 = row.try_get("revision")?;
    let evidence: Option<Vec<u8>> = row.try_get("evidence")?;
    let halt: Option<String> = row.try_get("recovery_halt")?;
    let supersedes: Option<String> = row.try_get("supersedes")?;
    if row.try_get::<String, _>("operation_id")? != e.operation_id
        || row.try_get::<String, _>("kind")? != sql_kind(e.kind)
        || run != e.source.run_id
        || row.try_get::<Option<i64>, _>("source_outbox_id")?
            != Some(sql_schedule_id(&e.source.authority)?)
        || row.try_get::<String, _>("source_kind")? != "schedule"
        || row.try_get::<String, _>("source_reference")?
            != sql_schedule_id(&e.source.authority)?.to_string()
        || row.try_get::<String, _>("schedule_sha256")? != e.source.schedule_sha256
        || row.try_get::<i64, _>("send_deadline_ms")? != e.send_deadline_ms
        || revision < 0
        || supersedes.as_deref() == Some(e.operation_id.as_str())
        || match state {
            OperationState::Pending => revision != 0 || evidence.is_some() || halt.is_some(),
            OperationState::Halted => {
                revision != 1
                    || evidence.is_some()
                    || halt.as_ref().is_none_or(|h| h.is_empty() || h.len() > 4096)
            }
            _ => {
                revision != 1
                    || halt.is_some()
                    || evidence.as_ref().is_none_or(|v| {
                        v.is_empty() || v.len() > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES
                    })
            }
        }
    {
        return Err(StoreError::InvalidSnapshot);
    }
    Ok(OperationSnapshot {
        operation,
        revision,
        state,
        evidence,
        supersedes,
        recovery_halt: halt,
    })
}

/// Validate exact retained source/witness bytes and real BLOB associations. This
/// deliberately does not reread mutable registration configuration. Native owner
/// authorization and the exact metadata-key proof remain the inspector's job.
async fn validate_source(
    connection: &mut SqliteConnection,
    op: &StoredOperation,
) -> Result<Option<String>, StoreError> {
    Ok(validate_source_facts(connection, &op.envelope().source)
        .await?
        .outcome)
}

#[cfg(test)]
pub(crate) enum RetainedWitness {
    Legacy(PreparedScheduleV1),
    Versioned(VersionedPreparedScheduleV1),
}

#[cfg(test)]
impl RetainedWitness {
    pub(crate) fn legacy(&self) -> Option<&PreparedScheduleV1> {
        match self {
            Self::Legacy(witness) => Some(witness),
            Self::Versioned(_) => None,
        }
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Legacy(witness) => witness.as_bytes(),
            Self::Versioned(witness) => witness.as_bytes(),
        }
    }

    pub(crate) fn digest(&self) -> &str {
        match self {
            Self::Legacy(witness) => witness.digest(),
            Self::Versioned(witness) => witness.digest(),
        }
    }

    pub(crate) fn metadata(&self) -> &std::collections::BTreeMap<String, String> {
        match self {
            Self::Legacy(witness) => witness.metadata(),
            Self::Versioned(witness) => witness.metadata(),
        }
    }

    pub(crate) fn events(&self) -> &str {
        match self {
            Self::Legacy(witness) => witness.events(),
            Self::Versioned(witness) => witness.events(),
        }
    }

    pub(crate) fn keys(&self) -> &[String] {
        match self {
            Self::Legacy(witness) => witness.keys(),
            Self::Versioned(witness) => witness.keys(),
        }
    }

    pub(crate) fn queue_item(&self) -> &str {
        match self {
            Self::Legacy(witness) => witness.queue_item(),
            Self::Versioned(witness) => witness.queue_item(),
        }
    }
}

pub(crate) struct RetainedSource {
    pub(crate) internal: Option<crate::internal_source::InternalSourceSnapshot>,
    pub(crate) facts: SourceFacts,
    pub(crate) source: ScheduleSource,
    #[cfg(test)]
    pub(crate) witness: RetainedWitness,
    #[cfg(not(test))]
    pub(crate) witness: PreparedScheduleV1,
    pub(crate) outcome: Option<String>,
    #[cfg(test)]
    pub(crate) versioned: Option<VersionedScheduleSource>,
}

async fn validate_source_facts(
    connection: &mut SqliteConnection,
    facts: &SourceFacts,
) -> Result<RetainedSource, StoreError> {
    let source = ScheduleSource::from_bytes(facts.source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    let row = sqlx::query("SELECT account_id, workspace_id, kind, payload, prepared_payload, prepared_sha256, outcome, completed_at, recovery_halt FROM native_outbox WHERE id = ?")
        .bind(sql_schedule_id(&facts.authority)?).fetch_optional(&mut *connection).await?.ok_or(StoreError::InvalidSource)?;
    let prepared: Option<String> = row.try_get("prepared_payload")?;
    let hash: Option<String> = row.try_get("prepared_sha256")?;
    let outcome: Option<String> = row.try_get("outcome")?;
    let completed: Option<String> = row.try_get("completed_at")?;
    let accepted_outcome =
        matches!(
            (outcome.as_deref(), completed.is_some()),
            (Some("applied"), true) | (None, false)
        ) || (source.is_internal() && outcome.as_deref() == Some("skipped") && completed.is_some());
    if row.try_get::<String, _>("account_id")? != source.identity().account_id
        || row.try_get::<String, _>("workspace_id")? != source.identity().env_id
        || row.try_get::<String, _>("kind")? != "schedule_run"
        || row.try_get::<String, _>("payload")? != facts.source_payload
        || hash.as_deref() != Some(facts.schedule_sha256.as_str())
        || !accepted_outcome
    {
        return Err(StoreError::InvalidSource);
    }
    let witness = PreparedScheduleV1::from_bytes(
        prepared
            .as_deref()
            .ok_or(StoreError::InvalidSource)?
            .as_bytes(),
        &facts.schedule_sha256,
    )
    .map_err(|_| StoreError::InvalidSource)?;
    if witness.source_digest() != facts.source_sha256
        || witness.run_id() != source.identity().run_id
    {
        return Err(StoreError::InvalidSource);
    }
    // Require a unique real association, never an arbitrary matching duplicate.
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE run_id = ?")
        .bind(facts.run_id.as_slice())
        .fetch_one(&mut *connection)
        .await?;
    if count == 0 && source.is_internal() && outcome.as_deref() == Some("skipped") {
        let internal = crate::internal_source::load_source(
            connection,
            &source,
            &facts.source_payload,
            sql_schedule_id(&facts.authority)?,
        )
        .await?;
        return Ok(RetainedSource {
            internal: Some(internal),
            facts: facts.clone(),
            source,
            #[cfg(test)]
            witness: RetainedWitness::Legacy(witness),
            #[cfg(not(test))]
            witness,
            outcome,
            #[cfg(test)]
            versioned: None,
        });
    }
    if count != 1 {
        return Err(StoreError::InvalidSource);
    }
    let assoc = sqlx::query("SELECT f.run_id, f.function_id, f.function_version, f.event_id, f.workspace_id,
        n.run_id AS native_run, n.function_id AS native_function, n.event_internal_id,
        typeof(f.run_id) AS run_type, typeof(f.event_id) AS event_type,
        typeof(n.run_id) AS native_run_type, typeof(n.event_internal_id) AS native_event_type
        FROM function_runs f LEFT JOIN native_run_status n ON n.run_id = f.run_id WHERE f.run_id = ?")
        .bind(facts.run_id.as_slice()).fetch_one(&mut *connection).await?;
    let event: Vec<u8> = assoc.try_get("event_id")?;
    let native_event: Vec<u8> = assoc.try_get("event_internal_id")?;
    if [
        "run_type",
        "event_type",
        "native_run_type",
        "native_event_type",
    ]
    .iter()
    .any(|key| {
        assoc
            .try_get::<String, _>(*key)
            .map_or(true, |value| value != "blob")
    }) || assoc.try_get::<Vec<u8>, _>("run_id")? != facts.run_id
        || assoc.try_get::<Vec<u8>, _>("native_run")? != facts.run_id
        || event.len() != 16
        || event != native_event
        || crate::intake::ulid_string(
            event
                .as_slice()
                .try_into()
                .map_err(|_| StoreError::InvalidSource)?,
        ) != *source.internal_event_id()
        || assoc.try_get::<String, _>("function_id")? != source.identity().function_id
        || assoc.try_get::<String, _>("native_function")? != source.identity().function_id
        || assoc.try_get::<i64, _>("function_version")? != i64::from(source.function().version)
        || assoc.try_get::<String, _>("workspace_id")? != source.identity().env_id
    {
        return Err(StoreError::InvalidSource);
    }
    let internal = if source.is_internal() {
        Some(
            crate::internal_source::load_source(
                connection,
                &source,
                &facts.source_payload,
                sql_schedule_id(&facts.authority)?,
            )
            .await?,
        )
    } else {
        None
    };
    Ok(RetainedSource {
        internal,
        facts: facts.clone(),
        source,
        #[cfg(test)]
        witness: RetainedWitness::Legacy(witness),
        #[cfg(not(test))]
        witness,
        outcome,
        #[cfg(test)]
        versioned: None,
    })
}

/// Test-only retained-source adapter for a versioned V2 child schedule. The
/// compact-V2 fixture keeps exact versioned source and witness bytes; a legacy
/// shell carries only fields needed by older helpers and never validates lineage.
#[cfg(test)]
pub(crate) async fn retained_source_versioned_for_test_in(
    connection: &mut SqliteConnection,
    facts: &SourceFacts,
) -> Result<RetainedSource, StoreError> {
    retained_source_versioned_v2_with_generated_proofs_for_test_in(connection, facts, &[]).await
}

#[cfg(test)]
pub(crate) async fn retained_source_versioned_v2_with_generated_proofs_for_test_in(
    connection: &mut SqliteConnection,
    facts: &SourceFacts,
    cached_proofs: &[crate::compact_terminal_evidence::GeneratedReceiptProofV2],
) -> Result<RetainedSource, StoreError> {
    let internal = Box::pin(
        crate::internal_source::load_source_versioned_nested_with_generated_proofs_for_test(
            connection,
            &facts.source_payload,
            sql_schedule_id(&facts.authority)?,
            cached_proofs,
        ),
    )
    .await?;
    retained_source_versioned_inner_for_test(connection, facts, Some(internal)).await
}

#[cfg(test)]
pub(crate) async fn retained_source_versioned_receipt_for_test_in(
    connection: &mut SqliteConnection,
    facts: &SourceFacts,
) -> Result<RetainedSource, StoreError> {
    retained_source_versioned_inner_for_test(connection, facts, None).await
}

#[cfg(test)]
pub(crate) async fn retained_source_versioned_v2_for_test_in(
    connection: &mut SqliteConnection,
    facts: &SourceFacts,
) -> Result<RetainedSource, StoreError> {
    retained_source_versioned_for_test_in(connection, facts).await
}

#[cfg(test)]
pub(crate) async fn retained_source_versioned_v2_receipt_for_test_in(
    connection: &mut SqliteConnection,
    facts: &SourceFacts,
) -> Result<RetainedSource, StoreError> {
    retained_source_versioned_receipt_for_test_in(connection, facts).await
}

#[cfg(test)]
async fn retained_source_versioned_inner_for_test(
    connection: &mut SqliteConnection,
    facts: &SourceFacts,
    internal: Option<crate::internal_source::InternalSourceSnapshot>,
) -> Result<RetainedSource, StoreError> {
    use native_step_state::terminal::{
        InternalScheduleBatchVersionedV4, InternalSourceV2, InternalSourceVersionedV2,
        TerminalProvenanceV1, TerminalProvenanceWire,
    };
    use sha2::{Digest, Sha256};

    let bad = || StoreError::InvalidSource;
    let versioned =
        VersionedScheduleSource::from_bytes(facts.source_payload.as_bytes()).map_err(|_| bad())?;
    if versioned.to_bytes().map_err(|_| bad())?.as_slice() != facts.source_payload.as_bytes()
        || versioned.identity().run_id != crate::intake::ulid_string(&facts.run_id)
        || facts.source_sha256 != format!("{:x}", Sha256::digest(facts.source_payload.as_bytes()))
    {
        return Err(bad());
    }
    let version = serde_json::from_slice::<serde_json::Value>(facts.source_payload.as_bytes())
        .map_err(|_| bad())?
        .get("v")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(bad)?;
    if !matches!(version, 2 | 4) {
        return Err(StoreError::UnsupportedSource);
    }
    let outbox_id = sql_schedule_id(&facts.authority)?;
    let row = sqlx::query(
        "SELECT account_id,workspace_id,kind,payload,prepared_payload,prepared_sha256,
                outcome,completed_at,recovery_halt
         FROM native_outbox WHERE id=? LIMIT 2",
    )
    .bind(outbox_id)
    .fetch_all(&mut *connection)
    .await?;
    if row.len() != 1
        || row[0].try_get::<String, _>("account_id")? != versioned.identity().account_id
        || row[0].try_get::<String, _>("workspace_id")? != versioned.identity().env_id
        || row[0].try_get::<String, _>("kind")? != "schedule_run"
        || row[0].try_get::<String, _>("payload")? != facts.source_payload
        || row[0]
            .try_get::<Option<String>, _>("prepared_sha256")?
            .as_deref()
            != Some(facts.schedule_sha256.as_str())
        || row[0]
            .try_get::<Option<String>, _>("recovery_halt")?
            .is_some()
    {
        return Err(bad());
    }
    let outcome: Option<String> = row[0].try_get("outcome")?;
    let completed: Option<String> = row[0].try_get("completed_at")?;
    if !matches!(
        (outcome.as_deref(), completed.is_some()),
        (Some("applied"), true) | (None, false)
    ) {
        return Err(bad());
    }
    let prepared_payload: String = row[0]
        .try_get::<Option<String>, _>("prepared_payload")?
        .ok_or_else(bad)?;
    let versioned_witness = PreparedScheduleV1::from_bytes_versioned(
        prepared_payload.as_bytes(),
        &facts.schedule_sha256,
    )
    .map_err(|_| bad())?;
    if versioned_witness.source_digest() != facts.source_sha256
        || versioned_witness.run_id() != versioned.identity().run_id
    {
        return Err(bad());
    }
    if version == 4 {
        let queue_item: native_step_state::queue_item::QueueItem =
            serde_json::from_str(versioned_witness.queue_item()).map_err(|_| bad())?;
        if queue_item.data.identifier.event_ids != versioned.internal_event_ids() {
            return Err(bad());
        }
    }
    let association = sqlx::query(
        "SELECT f.run_id,f.function_id,f.function_version,f.event_id,f.batch_id,f.workspace_id,
                n.run_id AS native_run,n.event_internal_id,n.function_id AS native_function
         FROM function_runs f JOIN native_run_status n ON n.run_id=f.run_id
         WHERE f.run_id=? LIMIT 2",
    )
    .bind(facts.run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    let expected_batch_id = versioned
        .batch_id()
        .map(|id| crate::run_status::ulid_bytes(id).ok_or_else(bad))
        .transpose()?;
    if association.len() != 1
        || association[0].try_get::<Vec<u8>, _>("run_id")? != facts.run_id.as_slice()
        || association[0].try_get::<Vec<u8>, _>("native_run")? != facts.run_id.as_slice()
        || association[0].try_get::<String, _>("function_id")? != versioned.identity().function_id
        || association[0].try_get::<String, _>("native_function")?
            != versioned.identity().function_id
        || association[0].try_get::<i64, _>("function_version")?
            != i64::from(versioned.function().version)
        || association[0].try_get::<String, _>("workspace_id")? != versioned.identity().env_id
        || association[0].try_get::<Vec<u8>, _>("event_id")?
            != crate::run_status::ulid_bytes(versioned.internal_event_id()).ok_or_else(bad)?
        || association[0].try_get::<Vec<u8>, _>("event_internal_id")?
            != crate::run_status::ulid_bytes(versioned.internal_event_id()).ok_or_else(bad)?
        || association[0].try_get::<Option<Vec<u8>>, _>("batch_id")?
            != expected_batch_id.map(|id| id.to_vec())
    {
        return Err(bad());
    }

    // These compatibility values only support old APIs that read common
    // identity/event fields. Versioned source bytes and provenance remain the
    // authority for every V2/V4 receipt and ancestry check.
    let compatibility_source = match version {
        2 => {
            let versioned_source = InternalSourceVersionedV2::from_bytes(
                facts.source_payload.as_bytes(),
                &facts.source_sha256,
            )
            .map_err(|_| bad())?;
            let TerminalProvenanceWire::V2(provenance) = &versioned_source.provenance else {
                return Err(bad());
            };
            ScheduleSource::InternalV2(InternalSourceV2 {
                v: versioned_source.v,
                identity: versioned_source.identity.clone(),
                internal_event_id: versioned_source.internal_event_id.clone(),
                function: versioned_source.function.clone(),
                event_json: versioned_source.event_json.clone(),
                received_at_ms: versioned_source.received_at_ms,
                scheduled_at_ms: versioned_source.scheduled_at_ms,
                provenance: TerminalProvenanceV1 {
                    v: 1,
                    parent_run_id: provenance.parent_run_id.clone(),
                    parent_outbox_id: provenance.parent_outbox_id,
                    parent_source_sha256: provenance.parent_source_sha256.clone(),
                    parent_schedule_sha256: provenance.parent_schedule_sha256.clone(),
                    terminal_sha256: provenance.terminal_sha256.clone(),
                    status: provenance.status,
                    generated_index: 0,
                    event_rowid: provenance.event_rowid,
                    external_event_id: provenance.external_event_id.clone(),
                    internal_event_id: provenance.internal_event_id.clone(),
                },
            })
        }
        4 => {
            let batch = InternalScheduleBatchVersionedV4::from_bytes(
                facts.source_payload.as_bytes(),
                &facts.source_sha256,
            )
            .map_err(|_| bad())?;
            ScheduleSource::PublicV1(batch.schedule)
        }
        _ => return Err(StoreError::UnsupportedSource),
    };
    Ok(RetainedSource {
        internal,
        facts: facts.clone(),
        source: compatibility_source,
        witness: RetainedWitness::Versioned(versioned_witness),
        outcome,
        versioned: Some(versioned),
    })
}

/// Resolve the actual intake locator using its UNIQUE index, then reuse the
/// storage source/association validator. No mutable registration or event search
/// supplies replacement pinned facts.
pub(crate) async fn retained_source(
    pool: &SqlitePool,
    run: [u8; 16],
) -> Result<RetainedSource, StoreError> {
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin().await?;
    let retained = retained_source_in(&mut tx, run).await?;
    tx.commit().await?;
    Ok(retained)
}

/// Test-only pending recovery adapter that keeps a validated immediate-parent
/// receipt proof available to the projection transaction. The transaction still
/// rechecks that proof against current source, witness, rows, links, evidence,
/// and match decisions before it accepts a receipt.
#[cfg(test)]
pub(crate) async fn retained_source_for_pending_recovery_with_proofs_for_test(
    pool: &SqlitePool,
    run: [u8; 16],
) -> Result<RetainedSource, StoreError> {
    let retained = retained_source_for_pending_recovery_for_test(pool, run).await?;
    let version =
        serde_json::from_slice::<serde_json::Value>(retained.facts.source_payload.as_bytes())
            .map_err(|_| StoreError::InvalidSource)?
            .get("v")
            .and_then(serde_json::Value::as_u64);
    if matches!(version, Some(2 | 4)) {
        let mut connection = pool.acquire().await?;
        retained_source_versioned_v2_for_test_in(&mut connection, &retained.facts).await
    } else {
        Ok(retained)
    }
}

/// Version-aware source binding for test-only pending-receipt recovery. V2
/// and V4 receipt parsing need their exact versioned source and witness, while
/// the direct projection transaction performs the authoritative nested-lineage
/// check.
#[cfg(test)]
pub(crate) async fn retained_source_for_pending_recovery_for_test(
    pool: &SqlitePool,
    run: [u8; 16],
) -> Result<RetainedSource, StoreError> {
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin().await?;
    let locator = format!("schedule:{}", crate::intake::ulid_string(&run));
    let rows = sqlx::query(
        "SELECT id,payload,prepared_sha256 FROM native_outbox WHERE dedupe_key=? LIMIT 2",
    )
    .bind(locator)
    .fetch_all(&mut *tx)
    .await?;
    if rows.len() != 1 {
        return Err(StoreError::InvalidSource);
    }
    let payload: String = rows[0].try_get("payload")?;
    let source_version = serde_json::from_slice::<serde_json::Value>(payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?
        .get("v")
        .and_then(serde_json::Value::as_u64);
    let retained = if matches!(source_version, Some(2 | 4)) {
        let facts = SourceFacts {
            authority: SourceAuthority::Schedule {
                outbox_id: rows[0].try_get("id")?,
            },
            run_id: run,
            source_sha256: crate::operation_store::terminal_store::digest(payload.as_bytes()),
            source_payload: payload,
            schedule_sha256: rows[0]
                .try_get::<Option<String>, _>("prepared_sha256")?
                .ok_or(StoreError::InvalidSource)?,
        };
        retained_source_versioned_receipt_for_test_in(&mut tx, &facts).await?
    } else {
        retained_source_in(&mut tx, run).await?
    };
    tx.commit().await?;
    Ok(retained)
}
/// Fresh source/association and lifecycle admission for HTTP. This is SQL data
/// validation only; the private coordinator still scans and authorizes native
/// ownership. No transaction spans native or SDK I/O.
pub(crate) async fn retained_http_source(
    pool: &SqlitePool,
    run: [u8; 16],
) -> Result<Option<(RetainedSource, bool)>, StoreError> {
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin().await?;
    let retained = retained_source_in(&mut tx, run).await?;
    let status: Option<String> = sqlx::query_scalar(
        "SELECT n.status FROM native_run_status n WHERE n.run_id = ?
        AND n.status IN ('queued','running') AND n.blocked_reason IS NULL
        AND NOT EXISTS(SELECT 1 FROM native_finalizations f WHERE f.run_id = n.run_id)
        AND NOT EXISTS(SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id)",
    )
    .bind(run.as_slice())
    .fetch_optional(&mut *tx)
    .await?;
    let fenced = blocked(&mut tx).await?;
    tx.commit().await?;
    Ok(status
        .filter(|_| !fenced)
        .map(|status| (retained, status == "running")))
}

pub(crate) async fn retained_source_in(
    connection: &mut SqliteConnection,
    run: [u8; 16],
) -> Result<RetainedSource, StoreError> {
    use futures_util::TryStreamExt;
    use sha2::{Digest, Sha256};
    let locator = format!("schedule:{}", crate::intake::ulid_string(&run));
    let row = sqlx::query("SELECT id, payload, prepared_payload, prepared_sha256 FROM native_outbox WHERE dedupe_key = ?")
        .bind(locator).fetch_optional(&mut *connection).await?.ok_or(StoreError::InvalidSource)?;
    let payload: String = row.try_get("payload")?;
    let facts = SourceFacts {
        authority: SourceAuthority::Schedule {
            outbox_id: row.try_get("id")?,
        },
        run_id: run,
        source_sha256: format!("{:x}", Sha256::digest(payload.as_bytes())),
        source_payload: payload,
        schedule_sha256: row
            .try_get::<Option<String>, _>("prepared_sha256")?
            .ok_or(StoreError::InvalidSource)?,
    };
    let retained = validate_source_facts(connection, &facts).await?;
    if retained.source.identity().run_id != crate::intake::ulid_string(&run) {
        return Err(StoreError::InvalidSource);
    }
    let pinned = &retained
        .source
        .event()
        .map_err(|_| StoreError::InvalidSource)?;
    let expected_time: String =
        sqlx::query_scalar("SELECT strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0, 'unixepoch')")
            .bind(pinned.ts)
            .fetch_one(&mut *connection)
            .await?;
    // The legacy events table permits retries to append the same seeded
    // internal ID more than once. Bind this run to a row matching its immutable
    // source, rather than rejecting every replay or choosing an arbitrary row.
    // Stream candidate rows so storage and replay count do not affect memory
    // use. A conflicting retry may appear before or after the pinned row.
    let mut candidates = sqlx::query(
        "SELECT event_data, event_user FROM events
         WHERE internal_id = (SELECT event_internal_id FROM native_run_status WHERE run_id = ?)
           AND typeof(internal_id) = 'blob' AND length(internal_id) = 16
           AND event_id = ? AND event_name = ? AND event_v IS ?
           AND strftime('%Y-%m-%dT%H:%M:%fZ', event_ts) = ?
         ORDER BY rowid",
    )
    .bind(run.as_slice())
    .bind(&pinned.id)
    .bind(&pinned.name)
    .bind(&pinned.v)
    .bind(&expected_time)
    .fetch(&mut *connection);
    let mut matched = false;
    let generated_batch_primary = retained.source.internal_batch().is_some_and(|batch| {
        batch
            .members
            .first()
            .is_some_and(|member| member.provenance.is_some())
    });
    while let Some(candidate) = candidates.try_next().await? {
        let data: String = candidate.try_get("event_data")?;
        let user: String = candidate.try_get("event_user")?;
        let data_matches = crate::internal_source::stored_event_json_matches(&data, &pinned.data)?;
        let user_matches =
            retained_event_user_matches(&user, &pinned.user, generated_batch_primary)?;
        if data_matches && user_matches {
            matched = true;
        }
    }
    if !matched {
        return Err(StoreError::InvalidSource);
    }
    Ok(retained)
}

fn retained_event_user_matches(
    stored: &str,
    expected: &serde_json::Value,
    generated_batch_primary: bool,
) -> Result<bool, StoreError> {
    // Go Event.Map turns a nil EventUser into an empty map. A V4 batch can
    // therefore pin `{}` for a generated primary event whose terminal SQL row
    // intentionally stores the original nil user as JSON `null`. `load_batch`
    // already proves that raw SQL value against the parent terminal receipt;
    // keep the exception exact and leave every other source on JSON-byte proof.
    if generated_batch_primary && expected.as_object().is_some_and(serde_json::Map::is_empty) {
        return Ok(stored == "null");
    }
    crate::internal_source::stored_event_json_matches(stored, expected)
}

// Include illegal terminal combinations so corruption cannot conceal an
// unresolved obligation by changing its state label. Startup validates all rows.
const PENDING_SQL: &str = "SELECT operation_id FROM native_operation_intents
    WHERE state NOT IN ('proven', 'no_effects', 'superseded') OR evidence IS NULL
      OR typeof(evidence) <> 'blob' OR length(evidence) NOT BETWEEN 1 AND 4194304
      OR recovery_halt IS NOT NULL OR revision <> 1
    ORDER BY operation_id LIMIT 33";
async fn read_pending(
    connection: &mut SqliteConnection,
) -> Result<Vec<OperationSnapshot>, StoreError> {
    let rows = sqlx::query(PENDING_SQL).fetch_all(&mut *connection).await?;
    if rows.len() >= PENDING_SCAN_LIMIT as usize {
        return Err(StoreError::PendingOverflow);
    }
    // Check the small ID inventory before loading a possibly large payload.
    if rows.len() > 1 {
        return Err(StoreError::InvalidSnapshot);
    }
    let mut snapshots = Vec::with_capacity(rows.len());
    for row in rows {
        let id: String = row.try_get("operation_id")?;
        let snapshot = load_snapshot(connection, &id)
            .await?
            .ok_or(StoreError::InvalidSnapshot)?;
        if !ordinary_continue_profile(&snapshot.operation) {
            return Err(StoreError::InvalidSnapshot);
        }
        validate_source(connection, &snapshot.operation).await?;
        if !matches!(
            snapshot.state,
            OperationState::Pending | OperationState::Halted
        ) {
            return Err(StoreError::InvalidSnapshot);
        }
        snapshots.push(snapshot);
    }
    Ok(snapshots)
}
/// Reads 33 including halts, refusing overflow/malformed rows. No queue index is
/// involved, so an unindexed partial native operation remains discoverable.
pub async fn pending_operations(pool: &SqlitePool) -> Result<Vec<OperationSnapshot>, StoreError> {
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin().await?;
    let pending = read_pending(&mut tx).await?;
    tx.commit().await?;
    Ok(pending)
}

pub(crate) async fn load_snapshot(
    connection: &mut SqliteConnection,
    id: &str,
) -> Result<Option<OperationSnapshot>, StoreError> {
    let shape: Option<(String, i64, String, Option<i64>)> = sqlx::query_as("SELECT typeof(operation_payload), length(operation_payload), typeof(evidence), length(evidence) FROM native_operation_intents WHERE operation_id = ?")
        .bind(id).fetch_optional(&mut *connection).await?;
    let Some((kind, len, evidence_kind, evidence_len)) = shape else {
        return Ok(None);
    };
    if kind != "blob"
        || !(1..=MAX_OPERATION_BYTES as i64).contains(&len)
        || !matches!(evidence_kind.as_str(), "blob" | "null")
        || evidence_len.is_some_and(|n| {
            !(1..=crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64).contains(&n)
        })
    {
        return Err(StoreError::InvalidSnapshot);
    }
    let row = sqlx::query("SELECT * FROM native_operation_intents WHERE operation_id = ?")
        .bind(id)
        .fetch_one(connection)
        .await?;
    decode(row).map(Some)
}

pub(crate) async fn validate_stored_operations(
    connection: &mut SqliteConnection,
) -> Result<(), StoreError> {
    let mut after: Option<String> = None;
    loop {
        let row = sqlx::query("SELECT operation_id FROM native_operation_intents WHERE (? IS NULL OR operation_id > ?) ORDER BY operation_id LIMIT 1")
            .bind(&after).bind(&after).fetch_optional(&mut *connection).await?;
        let Some(row) = row else {
            break;
        };
        let id: String = row.try_get("operation_id")?;
        let snapshot = load_snapshot(connection, &id)
            .await?
            .ok_or(StoreError::InvalidSnapshot)?;
        validate_source(connection, &snapshot.operation).await?;
        if let Some(old_id) = &snapshot.supersedes {
            let old = load_snapshot(connection, old_id)
                .await?
                .ok_or(StoreError::InvalidSnapshot)?;
            if old.state != OperationState::Superseded
                || !replacement_storage_matches(&old.operation, &snapshot.operation, false)
                    && !replacement_storage_matches(&old.operation, &snapshot.operation, true)
            {
                return Err(StoreError::InvalidSnapshot);
            }
        }
        if snapshot.state == OperationState::Superseded {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM native_operation_intents WHERE supersedes = ?",
            )
            .bind(&snapshot.operation.envelope().operation_id)
            .fetch_one(&mut *connection)
            .await?;
            if count != 1 {
                return Err(StoreError::InvalidSnapshot);
            }
        }
        after = Some(snapshot.operation.envelope().operation_id.clone());
    }
    Ok(())
}

async fn blocked(connection: &mut SqliteConnection) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar::<_, i64>(
        "SELECT EXISTS(SELECT 1 FROM native_recovery_blocks)
        OR EXISTS(SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)
        OR EXISTS(SELECT 1 FROM native_run_status WHERE blocked_reason IS NOT NULL)",
    )
    .fetch_one(connection)
    .await?
        != 0)
}
async fn admit(
    connection: &mut SqliteConnection,
    op: &StoredOperation,
    admission: &AdmissionInput,
) -> Result<bool, StoreError> {
    let e = op.envelope();
    if !(0..e.send_deadline_ms).contains(&admission.observed_at_ms) {
        return Err(StoreError::InvalidProof);
    }
    let outcome = validate_source(connection, op).await?;
    match (&admission.schedule, outcome.as_deref()) {
        (ScheduleAdmission::Applied, Some("applied")) => {}
        (
            ScheduleAdmission::VerifiedPending {
                source_sha256,
                schedule_sha256,
                evidence,
            },
            None,
        ) if source_sha256 == &e.source.source_sha256
            && schedule_sha256 == &e.source.schedule_sha256
            && !evidence.is_empty()
            && evidence.len() <= crate::internal_source::MAX_MATCH_EVIDENCE_BYTES => {}
        _ => return Err(StoreError::InvalidProof),
    }
    let active: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM native_run_status n WHERE n.run_id = ?
        AND n.status IN ('queued', 'running') AND n.blocked_reason IS NULL
        AND NOT EXISTS(SELECT 1 FROM native_finalizations f WHERE f.run_id = n.run_id)
        AND NOT EXISTS(SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id))",
    )
    .bind(e.source.run_id.as_slice())
    .fetch_one(&mut *connection)
    .await?;
    Ok(active == 1 && !blocked(connection).await?)
}
async fn insert(
    connection: &mut SqliteConnection,
    op: &StoredOperation,
    supersedes: Option<&str>,
) -> Result<OperationSnapshot, StoreError> {
    let e = op.envelope();
    let rows = sqlx::query("INSERT INTO native_operation_intents (operation_id, kind, run_id, source_kind, source_reference, source_outbox_id, schedule_sha256,
        operation_payload, operation_sha256, send_deadline_ms, supersedes) VALUES (?, ?, ?, 'schedule', ?, ?, ?, ?, ?, ?, ?)")
        .bind(&e.operation_id).bind(sql_kind(e.kind)).bind(e.source.run_id.as_slice()).bind(sql_schedule_id(&e.source.authority)?.to_string()).bind(sql_schedule_id(&e.source.authority)?)
        .bind(&e.source.schedule_sha256).bind(op.as_bytes()).bind(op.sha256()).bind(e.send_deadline_ms).bind(supersedes)
        .execute(&mut *connection).await?.rows_affected();
    // SQLite RAISE(IGNORE) is successful execution, not a confirmed insertion.
    if rows != 1 {
        return Err(StoreError::InvariantConflict);
    }
    // Read inside the insertion transaction: AFTER INSERT triggers may already
    // have changed the row. Only its exact initial state can be acknowledged.
    let snapshot = load_snapshot(connection, &e.operation_id)
        .await?
        .ok_or(StoreError::InvalidSnapshot)?;
    if snapshot.operation != *op
        || snapshot.state != OperationState::Pending
        || snapshot.revision != 0
        || snapshot.evidence.is_some()
        || snapshot.recovery_halt.is_some()
        || snapshot.supersedes.as_deref() != supersedes
    {
        return Err(StoreError::InvalidSnapshot);
    }
    Ok(snapshot)
}
pub async fn arm(
    pool: &SqlitePool,
    operation: &StoredOperation,
    admission: &AdmissionInput,
) -> Result<ArmResult, StoreError> {
    arm_inner(pool, operation, admission, false).await
}
pub(crate) async fn arm_trusted(
    pool: &SqlitePool,
    operation: &StoredOperation,
    admission: &AdmissionInput,
) -> Result<ArmResult, StoreError> {
    arm_inner(pool, operation, admission, true).await
}
async fn arm_inner(
    pool: &SqlitePool,
    operation: &StoredOperation,
    admission: &AdmissionInput,
    trusted: bool,
) -> Result<ArmResult, StoreError> {
    if !ordinary_continue_profile(operation) {
        return Err(StoreError::InvalidProof);
    }
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    if let Some(snapshot) = load_snapshot(&mut tx, &operation.envelope().operation_id).await? {
        if snapshot.operation != *operation {
            return Err(StoreError::InvariantConflict);
        }
        validate_source(&mut tx, operation).await?;
        tx.commit().await?;
        return Ok(ArmResult::Existing(snapshot));
    }
    if !admit(&mut tx, operation, admission).await? || !read_pending(&mut tx).await?.is_empty() {
        tx.rollback().await?;
        return Ok(ArmResult::Lost);
    }
    if trusted
        && retained_source_in(&mut tx, operation.envelope().source.run_id)
            .await?
            .facts
            != operation.envelope().source
    {
        return Err(StoreError::InvalidSource);
    }
    let snapshot = insert(&mut tx, operation, None).await?;
    tx.commit().await?;
    Ok(ArmResult::Inserted(InsertedPermit { snapshot }))
}

async fn update(
    connection: &mut SqliteConnection,
    snapshot: &OperationSnapshot,
    state: OperationState,
    evidence: Option<&[u8]>,
    halt: Option<&str>,
) -> Result<CasResult, StoreError> {
    let op = &snapshot.operation;
    let e = op.envelope();
    let rows = sqlx::query("UPDATE native_operation_intents SET state = ?, evidence = ?, recovery_halt = ?, revision = revision + 1
        WHERE operation_id = ? AND kind = ? AND run_id = ? AND source_kind = 'schedule' AND source_reference = ? AND source_outbox_id IS ? AND schedule_sha256 = ?
          AND operation_payload = ? AND operation_sha256 = ? AND send_deadline_ms = ? AND revision = ?
          AND state = ? AND evidence IS ? AND recovery_halt IS ? AND supersedes IS ?")
        .bind(state.as_str()).bind(evidence).bind(halt).bind(&e.operation_id).bind(sql_kind(e.kind))
        .bind(e.source.run_id.as_slice()).bind(sql_schedule_id(&e.source.authority)?.to_string()).bind(sql_schedule_id(&e.source.authority)?).bind(&e.source.schedule_sha256)
        .bind(op.as_bytes()).bind(op.sha256()).bind(e.send_deadline_ms).bind(snapshot.revision)
        .bind(snapshot.state.as_str()).bind(&snapshot.evidence).bind(&snapshot.recovery_halt).bind(&snapshot.supersedes)
        .execute(connection).await?.rows_affected();
    Ok(if rows == 1 {
        CasResult::Written
    } else {
        CasResult::Lost
    })
}
async fn reconcile(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    proof: &NativeEvidenceInput,
    state: OperationState,
) -> Result<CasResult, StoreError> {
    validate_evidence(snapshot, proof)?;
    if snapshot.state != OperationState::Pending {
        return Ok(CasResult::Lost);
    }
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    validate_source(&mut tx, &snapshot.operation).await?;
    let result = update(&mut tx, snapshot, state, Some(&proof.evidence), None).await?;
    tx.commit().await?;
    Ok(result)
}
pub async fn reconcile_proven(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    proof: &OperationProof,
) -> Result<CasResult, StoreError> {
    if !matches!(
        snapshot.operation.envelope().kind,
        OperationKind::Claim
            | OperationKind::Renew
            | OperationKind::Scavenge
            | OperationKind::MarkStarted
            | OperationKind::Retry
    ) {
        return Err(StoreError::InvalidProof);
    }
    reconcile(pool, snapshot, &proof.0, OperationState::Proven).await
}

/// Only independently inspected native Continue proof can reconcile its journal
/// together with the corresponding lifecycle projection.
pub(crate) async fn reconcile_continue(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    proof: &native_step_state::operation_inspect::OperationProof,
    evidence: &OperationProof,
) -> Result<CasResult, StoreError> {
    let result = proof.result();
    let continuation = result
        .continuation
        .as_ref()
        .ok_or(StoreError::InvalidProof)?;
    if snapshot.operation() != proof.operation()
        || proof.operation().envelope().kind != OperationKind::Continue
        || evidence.0.observed_at_ms != proof.observed_at_ms()
        || snapshot.revision != 0
    {
        return Err(StoreError::InvalidProof);
    }
    let reason = match continuation.successor.as_str() {
        // "planned" / "pending": a parallel batch was enqueued, or one of its
        // steps was saved while others are outstanding (no discovery yet).
        "new" | "preserved" | "planned" | "pending"
            if continuation.go_effects && continuation.blocked_reason.is_none() =>
        {
            None
        }
        "none"
            if continuation.go_effects
                && continuation.blocked_reason.as_deref()
                    == Some("duplicate_no_viable_successor") =>
        {
            continuation.blocked_reason.as_deref()
        }
        "not_applied" if !continuation.go_effects => Some(
            continuation
                .blocked_reason
                .as_deref()
                .filter(|r| !r.is_empty() && r.len() <= 4096)
                .ok_or(StoreError::InvalidProof)?,
        ),
        _ => return Err(StoreError::InvalidProof),
    };
    validate_evidence(snapshot, &evidence.0)?;
    if snapshot.state != OperationState::Pending {
        return Ok(CasResult::Lost);
    }
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    let run = snapshot.operation().envelope().source.run_id;
    if retained_source_in(&mut tx, run).await?.facts != snapshot.operation().envelope().source {
        return Err(StoreError::InvalidSource);
    }
    let active: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_run_status n WHERE n.run_id = ? AND n.status = 'running' AND n.blocked_reason IS NULL AND NOT EXISTS(SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id) AND NOT EXISTS(SELECT 1 FROM native_finalizations f WHERE f.run_id = n.run_id))")
        .bind(run.as_slice()).fetch_one(&mut *tx).await?;
    if active != 1 || (reason.is_none() && blocked(&mut tx).await?) {
        return Err(StoreError::InvariantConflict);
    }
    if update(
        &mut tx,
        snapshot,
        OperationState::Proven,
        Some(&evidence.0.evidence),
        None,
    )
    .await?
        != CasResult::Written
    {
        tx.rollback().await?;
        return Ok(CasResult::Lost);
    }
    if let Some(reason) = reason {
        let changed = sqlx::query("UPDATE native_run_status SET blocked_reason = ?, updated_at = CURRENT_TIMESTAMP WHERE run_id = ? AND status = 'running' AND blocked_reason IS NULL")
            .bind(reason).bind(run.as_slice()).execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            return Err(StoreError::InvariantConflict);
        }
    }
    tx.commit().await?;
    Ok(CasResult::Written)
}
/// Closed first-start projection: only an exact native mark-started proof can
/// update queued -> running, in the same transaction as its original journal CAS.
/// Later lifecycle progress is never reset by reconciliation.
pub(crate) async fn reconcile_started(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    proof: &native_step_state::operation_inspect::OperationProof,
    evidence: &OperationProof,
) -> Result<CasResult, StoreError> {
    if snapshot.operation() != proof.operation()
        || proof.operation().envelope().kind != OperationKind::MarkStarted
        || proof.result().started_at_ms <= 0
        || evidence.0.observed_at_ms != proof.observed_at_ms()
    {
        return Err(StoreError::InvalidProof);
    }
    validate_evidence(snapshot, &evidence.0)?;
    if snapshot.state != OperationState::Pending {
        return Ok(CasResult::Lost);
    }
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    let run = snapshot.operation().envelope().source.run_id;
    if retained_source_in(&mut tx, run).await?.facts != snapshot.operation().envelope().source {
        return Err(StoreError::InvalidSource);
    }
    let active: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM native_run_status n WHERE n.run_id = ?
        AND n.status IN ('queued', 'running') AND n.blocked_reason IS NULL
        AND NOT EXISTS(SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id)
        AND NOT EXISTS(SELECT 1 FROM native_finalizations f WHERE f.run_id = n.run_id))",
    )
    .bind(run.as_slice())
    .fetch_one(&mut *tx)
    .await?;
    if active != 1 || blocked(&mut tx).await? {
        return Err(StoreError::InvariantConflict);
    }
    if update(
        &mut tx,
        snapshot,
        OperationState::Proven,
        Some(&evidence.0.evidence),
        None,
    )
    .await?
        != CasResult::Written
    {
        tx.rollback().await?;
        return Ok(CasResult::Lost);
    }
    sqlx::query("UPDATE native_run_status SET status = 'running', updated_at = CURRENT_TIMESTAMP WHERE run_id = ? AND status = 'queued'")
        .bind(run.as_slice()).execute(&mut *tx).await?;
    let status: String =
        sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id = ?")
            .bind(run.as_slice())
            .fetch_one(&mut *tx)
            .await?;
    if status != "running" {
        return Err(StoreError::InvariantConflict);
    }
    tx.commit().await?;
    Ok(CasResult::Written)
}

pub async fn resolve_fresh_no_effects(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    proof: &FreshNoEffectsProof,
) -> Result<CasResult, StoreError> {
    if proof.0.observed_at_ms >= snapshot.operation.envelope().send_deadline_ms {
        return Err(StoreError::InvalidProof);
    }
    reconcile(pool, snapshot, &proof.0, OperationState::NoEffects).await
}
fn replacement_matches(old: &StoredOperation, new: &StoredOperation, retirement: bool) -> bool {
    ordinary_continue_profile(old)
        && ordinary_continue_profile(new)
        && replacement_storage_matches(old, new, retirement)
}

// Archival link integrity does not confer native execution authority.
fn replacement_storage_matches(
    old: &StoredOperation,
    new: &StoredOperation,
    retirement: bool,
) -> bool {
    let a = old.envelope();
    let b = new.envelope();
    a.operation_id != b.operation_id
        && b.send_deadline_ms > a.send_deadline_ms
        && a.source == b.source
        && if retirement {
            matches!(
                a.kind,
                OperationKind::Renew | OperationKind::MarkStarted | OperationKind::Continue
            ) && b.kind == OperationKind::Scavenge
                && b.semantic.saved_output.is_none()
                && b.semantic.prepared_successor.is_none()
        } else {
            matches!(a.kind, OperationKind::Claim | OperationKind::Scavenge)
                && a.kind == b.kind
                && a.prestate == b.prestate
                && a.semantic == b.semantic
        }
}
/// Exact unchanged-prestate proof is supplied by the VERIFIED native owner.
/// Old bytes never change. Expired owner work can only retire through scavenge;
/// the next factory must validate eligibility, never transplant its saved result.
pub async fn replace_expired(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    replacement_input: &ReplacementInput,
    admission: &AdmissionInput,
) -> Result<ArmResult, StoreError> {
    replace_inner(pool, snapshot, replacement_input, admission, false).await
}
pub(crate) async fn replace_expired_trusted(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    replacement_input: &ReplacementInput,
    admission: &AdmissionInput,
) -> Result<ArmResult, StoreError> {
    replace_inner(pool, snapshot, replacement_input, admission, true).await
}
async fn replace_inner(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    replacement_input: &ReplacementInput,
    admission: &AdmissionInput,
    trusted: bool,
) -> Result<ArmResult, StoreError> {
    let (proof, replacement, retirement) = match replacement_input {
        ReplacementInput::CarryEquivalent { proof, replacement } => (proof, replacement, false),
        ReplacementInput::RetireThroughScavenge { proof, replacement } => {
            (proof, replacement, true)
        }
    };
    validate_evidence(snapshot, &proof.0)?;
    if proof.0.observed_at_ms < snapshot.operation.envelope().send_deadline_ms
        || admission.observed_at_ms < proof.0.observed_at_ms
        || !replacement_matches(&snapshot.operation, replacement, retirement)
    {
        return Err(StoreError::InvalidProof);
    }
    if snapshot.state != OperationState::Pending {
        return Ok(ArmResult::Lost);
    }
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    if !admit(&mut tx, replacement, admission).await? {
        tx.rollback().await?;
        return Ok(ArmResult::Lost);
    }
    if trusted
        && retained_source_in(&mut tx, replacement.envelope().source.run_id)
            .await?
            .facts
            != replacement.envelope().source
    {
        return Err(StoreError::InvalidSource);
    }
    if update(
        &mut tx,
        snapshot,
        OperationState::Superseded,
        Some(&proof.0.evidence),
        None,
    )
    .await?
        != CasResult::Written
    {
        tx.rollback().await?;
        return Ok(ArmResult::Lost);
    }
    // A duplicate ID or any insertion/COMMIT failure rolls the old transition
    // back too. No COALESCE or conflict path can manufacture a fresh permit.
    let inserted = insert(
        &mut tx,
        replacement,
        Some(&snapshot.operation.envelope().operation_id),
    )
    .await?;
    tx.commit().await?;
    Ok(ArmResult::Inserted(InsertedPermit { snapshot: inserted }))
}

/// Atomically retain the halt and use the existing recovery-block table for both
/// resources. The coordinator must close memory before calling; SQL failure still
/// leaves the precommitted pending row discoverable on restart.
pub async fn halt_operation(
    pool: &SqlitePool,
    snapshot: &OperationSnapshot,
    reason: &str,
) -> Result<CasResult, StoreError> {
    if !ordinary_continue_profile(snapshot.operation()) || reason.is_empty() || reason.len() > 4096
    {
        return Err(StoreError::InvalidProof);
    }
    if snapshot.state != OperationState::Pending {
        return Ok(CasResult::Lost);
    }
    let source = ScheduleSource::from_bytes(
        snapshot
            .operation
            .envelope()
            .source
            .source_payload
            .as_bytes(),
    )
    .map_err(|_| StoreError::InvalidSource)?;
    let run_key = format!("{{estate:{0}}}:native:run:{0}", source.identity().run_id);
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    validate_source(&mut tx, &snapshot.operation).await?;
    let result = update(
        &mut tx,
        snapshot,
        OperationState::Halted,
        None,
        Some(reason),
    )
    .await?;
    if result == CasResult::Written {
        for key in [run_key.as_str(), QUEUE_KEY] {
            sqlx::query("INSERT INTO native_recovery_blocks (resource_key, reason) VALUES (?, ?) ON CONFLICT(resource_key) DO NOTHING")
                .bind(key).bind(reason).execute(&mut *tx).await?;
        }
        sqlx::query("UPDATE native_run_status SET blocked_reason = ? WHERE run_id = ? AND blocked_reason IS NULL")
            .bind(reason).bind(snapshot.operation.envelope().source.run_id.as_slice()).execute(&mut *tx).await?;
        // Conflict preservation is allowed only when the actual durable block
        // already exists. A successful-but-ignored insertion proves nothing.
        let block_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_recovery_blocks WHERE resource_key IN (?, ?)",
        )
        .bind(&run_key)
        .bind(QUEUE_KEY)
        .fetch_one(&mut *tx)
        .await?;
        let run_blocked: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_run_status WHERE run_id = ? AND blocked_reason IS NOT NULL)")
            .bind(snapshot.operation.envelope().source.run_id.as_slice()).fetch_one(&mut *tx).await?;
        if block_count != 2 || run_blocked != 1 {
            return Err(StoreError::InvariantConflict);
        }
    }
    tx.commit().await?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use native_step_state::schedule::ScheduleSourceV1;
    use native_step_state::{
        RunIdentity,
        schedule::{ScheduleEvent, ScheduleFunction},
    };
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use uuid::Uuid;

    fn digest(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    #[test]
    fn generated_v4_primary_user_map_matches_only_sql_null() {
        assert!(retained_event_user_matches("null", &json!({}), true).unwrap());
        assert!(!retained_event_user_matches("{}", &json!({}), true).unwrap());
        assert!(!retained_event_user_matches("null ", &json!({}), true).unwrap());
        assert!(!retained_event_user_matches("null", &json!({}), false).unwrap());
        assert!(retained_event_user_matches("{}", &json!({}), false).unwrap());
        assert!(retained_event_user_matches("{\"id\":\"u\"}", &json!({"id":"u"}), true).unwrap());
        assert!(!retained_event_user_matches("null", &json!({"id":"u"}), true).unwrap());
    }

    use sqlx::sqlite::{
        SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous,
    };
    use std::{path::Path, time::Duration};
    use tempfile::TempDir;

    const NOW: i64 = 1_800_000_000_000;
    // Deliberately storage attestations: these fixtures prove no native effects.
    const EVIDENCE: &[u8] = b"SQL test fixture: native verification is outside this test";

    async fn open(path: &Path) -> SqlitePool {
        SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .foreign_keys(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Full)
                    .busy_timeout(Duration::from_secs(5)),
            )
            .await
            .unwrap()
    }
    pub(super) async fn database() -> (TempDir, SqlitePool) {
        let dir = tempfile::tempdir().unwrap();
        let pool = open(&dir.path().join("operations.sqlite")).await;
        crate::migrations::migrate(&pool).await.unwrap();
        (dir, pool)
    }
    pub(super) async fn fixture(pool: &SqlitePool, number: u8, applied: bool) -> StoredOperation {
        let mut run = [1; 16];
        run[15] = number;
        let mut event = [1; 16];
        event[15] = 100;
        let source = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: crate::intake::ulid_string(&run),
                function_id: "00000000-0000-0000-0000-000000000001".into(),
                account_id: "00000000-0000-4000-a000-000000000000".into(),
                env_id: "00000000-0000-4000-b000-000000000000".into(),
                app_id: "00000000-0000-4000-c000-000000000000".into(),
            },
            internal_event_id: crate::intake::ulid_string(&event),
            function: ScheduleFunction {
                version: 1,
                name: "function".into(),
                slug: "test/function".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://127.0.0.1:9999/step".into(),
                retries: 3,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "external".into(),
                name: "test/operation".into(),
                data: json!({}),
                ts: NOW,
                v: None,
                user: json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: NOW,
            scheduled_at_ms: NOW,
            batch: None,
        };
        let payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let prepared = native_step_state::schedule::prepare(&source, NOW).unwrap();
        sqlx::query("INSERT INTO function_runs (run_id, function_id, function_version, event_id, workspace_id) VALUES (?, ?, 1, ?, ?)")
            .bind(run.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).bind(&source.identity.env_id).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO native_run_status (run_id, function_id, event_internal_id, status) VALUES (?, ?, ?, 'queued')")
            .bind(run.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).execute(pool).await.unwrap();
        let id = sqlx::query("INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload, prepared_payload, prepared_sha256, outcome, completed_at)
            VALUES (?, ?, ?, 'schedule_run', ?, ?, ?, ?, ?)")
            .bind(&source.identity.account_id).bind(&source.identity.env_id).bind(format!("schedule-{number}"))
            .bind(&payload).bind(std::str::from_utf8(prepared.as_bytes()).unwrap()).bind(prepared.digest())
            .bind(applied.then_some("applied")).bind(applied.then_some("2027-01-15 08:00:00"))
            .execute(pool).await.unwrap().last_insert_rowid();
        // SQL-only fixture: a catalog-valid claim shape, not a native receipt
        // or an attestation that any queue mutation happened.
        let item_id = prepared.item_id();
        let raw = prepared.queue_item();
        let run_id = &source.identity.run_id;
        let function_id = &source.identity.function_id;
        let account_id = &source.identity.account_id;
        let keys = vec![
            format!("{{estate:{run_id}}}:native:run:{run_id}"),
            "{queue}:queue:item".into(),
            "{queue}:partition:item".into(),
            format!("{{queue}}:queue:sorted:{function_id}"),
            "{queue}:concurrency:sorted".into(),
            format!("{{queue}}:scavenger:{function_id}:sorted"),
            "{queue}:partition:sorted".into(),
            "{queue}:accounts:sorted".into(),
            format!("{{queue}}:accounts:{account_id}:partition:sorted"),
            format!("{{queue}}:idx:run:{run_id}"),
            format!("{{queue}}:queue:status:{function_id}:start"),
            format!("{{queue}}:queue:item:peek:{item_id}"),
            format!("{{estate:{run_id}}}:metadata:{run_id}"),
        ];
        let mutation = json!({"expected":{"phase":"scheduled","cur":item_id,"epoch":0,"tok":"","exp":0,"lease":""},"raw":raw,"item_id":item_id,"item_kind":"start","next_token":Uuid::new_v4().to_string(),"entropy":"0123456789ABCDEF"}).to_string();
        let prestate = json!([
            1, false, false, false, raw, false, false, false, false, false, false
        ])
        .to_string();
        let operation = StoredOperation::new(StorageEnvelopeV1 {
            storage_version: 1,
            operation_id: Uuid::new_v4().to_string(),
            kind: OperationKind::Claim,
            source: SourceFacts {
                authority: SourceAuthority::Schedule { outbox_id: id },
                run_id: run,
                source_sha256: digest(payload.as_bytes()),
                source_payload: payload,
                schedule_sha256: prepared.digest().into(),
            },
            send_deadline_ms: NOW + 30_000,
            prestate,
            semantic: SemanticFacts {
                expected_owner: None,
                owner_expiry_ms: None,
                predecessor_lineage:
                    json!({"schedule_witness":std::str::from_utf8(prepared.as_bytes()).unwrap()})
                        .to_string(),
                explicit_keys: keys,
                mutation,
                saved_output: None,
                prepared_successor: None,
            },
        })
        .unwrap();
        assert!(
            native_step_state::queue::PreparedQueueOperation::from_bytes(
                operation.as_bytes(),
                operation.sha256()
            )
            .is_ok(),
            "SQL fixture must satisfy native catalog"
        );
        operation
    }
    fn admission(now: i64) -> AdmissionInput {
        AdmissionInput {
            observed_at_ms: now,
            schedule: ScheduleAdmission::Applied,
        }
    }
    fn proof(snapshot: &OperationSnapshot, observed_at_ms: i64) -> NativeEvidenceInput {
        NativeEvidenceInput {
            operation_id: snapshot.operation.envelope().operation_id.clone(),
            operation_sha256: snapshot.operation.sha256().to_owned(),
            revision: snapshot.revision,
            send_deadline_ms: snapshot.operation.envelope().send_deadline_ms,
            observed_at_ms,
            evidence: EVIDENCE.to_vec(),
        }
    }
    fn successor(op: &StoredOperation) -> StoredOperation {
        let mut e = op.envelope().clone();
        e.operation_id = Uuid::new_v4().to_string();
        e.send_deadline_ms += 30_000;
        StoredOperation::new(e).unwrap()
    }
    async fn snapshot(pool: &SqlitePool) -> OperationSnapshot {
        pending_operations(pool).await.unwrap().remove(0)
    }
    async fn all(pool: &SqlitePool) -> Vec<OperationSnapshot> {
        sqlx::query("SELECT * FROM native_operation_intents ORDER BY operation_id")
            .fetch_all(pool)
            .await
            .unwrap()
            .into_iter()
            .map(|row| decode(row).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn independent_pools_only_confirm_one_new_insert_and_never_rearm_equal_rows() {
        let (dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        let other = open(&dir.path().join("operations.sqlite")).await;
        let input = admission(NOW);
        let (a, b) = tokio::join!(arm(&pool, &op, &input), arm(&other, &op, &input));
        let results = [a.unwrap(), b.unwrap()];
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, ArmResult::Inserted(_)))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, ArmResult::Existing(_)))
                .count(),
            1
        );
        let mut changed = op.envelope().clone();
        let mut mutation: serde_json::Value =
            serde_json::from_str(&changed.semantic.mutation).unwrap();
        mutation["next_token"] = json!(Uuid::new_v4().to_string());
        changed.semantic.mutation = mutation.to_string();
        let changed = StoredOperation::new(changed).unwrap();
        assert!(
            native_step_state::queue::PreparedQueueOperation::from_bytes(
                changed.as_bytes(),
                changed.sha256()
            )
            .is_ok()
        );
        assert!(matches!(
            arm(&pool, &changed, &input).await,
            Err(StoreError::InvariantConflict)
        ));
        let expected = OperationSnapshot {
            operation: op.clone(),
            revision: 0,
            state: OperationState::Pending,
            evidence: None,
            supersedes: None,
            recovery_halt: None,
        };
        assert_eq!(snapshot(&pool).await, expected);
        let permit = results
            .into_iter()
            .find_map(|result| match result {
                ArmResult::Inserted(permit) => Some(permit),
                _ => None,
            })
            .unwrap();
        assert_eq!(permit.operation(), &op);
        assert_eq!(permit.snapshot(), &expected);
        // Restart does not rearm even while the original acknowledgement is
        // retained. This is reload proof, not injected COMMIT-reply loss.
        other.close().await;
        pool.close().await;
        let reopened = open(&dir.path().join("operations.sqlite")).await;
        crate::migrations::migrate(&reopened).await.unwrap();
        assert!(matches!(
            arm(&reopened, &op, &input).await.unwrap(),
            ArmResult::Existing(_)
        ));
        let snap = snapshot(&reopened).await;
        assert_eq!(
            reconcile_proven(
                &reopened,
                &snap,
                &OperationProof(proof(&snap, NOW + 100_000))
            )
            .await
            .unwrap(),
            CasResult::Written
        );
        assert!(pending_operations(&reopened).await.unwrap().is_empty());
        assert!(
            matches!(arm(&reopened, &op, &input).await.unwrap(), ArmResult::Existing(s) if s.state == OperationState::Proven)
        );
        assert_eq!(all(&reopened).await[0].evidence(), Some(EVIDENCE));
        // Reconciliation by another pool cannot refresh the original authority.
        assert_eq!(permit.snapshot(), &expected);
        let armed = permit.consume();
        assert_eq!(armed.operation(), &op);
        assert_eq!(armed.snapshot(), &expected);
        assert_ne!(armed.snapshot(), &all(&reopened).await[0]);
        reopened.close().await;
    }

    #[tokio::test]
    async fn shared_queue_uniqueness_arbitrates_distinct_ids_and_runs() {
        let (dir, pool) = database().await;
        let a = fixture(&pool, 1, true).await;
        let b = fixture(&pool, 2, true).await;
        let other = open(&dir.path().join("operations.sqlite")).await;
        let input = admission(NOW);
        let (a, b) = tokio::join!(arm(&pool, &a, &input), arm(&other, &b, &input));
        let results = [a.unwrap(), b.unwrap()];
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, ArmResult::Inserted(_)))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, ArmResult::Lost))
                .count(),
            1
        );
        assert_eq!(pending_operations(&pool).await.unwrap().len(), 1);
        other.close().await;
        pool.close().await;
    }

    #[tokio::test]
    async fn reconciliation_races_preserve_one_revision_and_insert_once_evidence() {
        let (dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        arm(&pool, &op, &admission(NOW)).await.unwrap();
        let old = snapshot(&pool).await;
        for field in ["id", "hash", "revision", "deadline", "evidence", "time"] {
            let mut p = proof(&old, NOW);
            match field {
                "id" => p.operation_id = Uuid::new_v4().to_string(),
                "hash" => p.operation_sha256 = "0".repeat(64),
                "revision" => p.revision += 1,
                "deadline" => p.send_deadline_ms += 1,
                "evidence" => p.evidence.clear(),
                _ => p.observed_at_ms = -1,
            }
            assert!(
                matches!(
                    reconcile_proven(&pool, &old, &OperationProof(p)).await,
                    Err(StoreError::InvalidProof)
                ),
                "{field}"
            );
        }
        assert!(matches!(
            resolve_fresh_no_effects(
                &pool,
                &old,
                &FreshNoEffectsProof(proof(&old, op.envelope().send_deadline_ms))
            )
            .await,
            Err(StoreError::InvalidProof)
        ));
        // A stale complete snapshot cannot match merely because its ID matches.
        for field in ["revision", "deadline", "bytes", "state"] {
            let mut stale = old.clone();
            match field {
                "revision" => stale.revision += 1,
                "deadline" => {
                    let mut e = stale.operation.envelope().clone();
                    e.send_deadline_ms += 1;
                    stale.operation = StoredOperation::new(e).unwrap();
                }
                "bytes" => {
                    let mut e = stale.operation.envelope().clone();
                    let mut capture: serde_json::Value = serde_json::from_str(&e.prestate).unwrap();
                    capture[2] = json!("changed snapshot");
                    e.prestate = capture.to_string();
                    stale.operation = StoredOperation::new(e).unwrap();
                    assert!(
                        native_step_state::queue::PreparedQueueOperation::from_bytes(
                            stale.operation.as_bytes(),
                            stale.operation.sha256()
                        )
                        .is_ok()
                    );
                }
                _ => stale.state = OperationState::Proven,
            }
            assert_eq!(
                reconcile_proven(&pool, &stale, &OperationProof(proof(&stale, NOW)))
                    .await
                    .unwrap(),
                CasResult::Lost,
                "{field}"
            );
        }
        let other = open(&dir.path().join("operations.sqlite")).await;
        let positive = OperationProof(proof(&old, NOW));
        let negative = FreshNoEffectsProof(proof(&old, NOW));
        let (a, b) = tokio::join!(
            reconcile_proven(&pool, &old, &positive),
            resolve_fresh_no_effects(&other, &old, &negative)
        );
        let results = [a.unwrap(), b.unwrap()];
        assert_eq!(
            results.iter().filter(|r| **r == CasResult::Written).count(),
            1
        );
        assert_eq!(results.iter().filter(|r| **r == CasResult::Lost).count(), 1);
        assert_eq!(
            reconcile_proven(&pool, &old, &positive).await.unwrap(),
            CasResult::Lost
        );
        let stored = all(&pool).await.remove(0);
        assert_eq!(stored.revision, 1);
        assert_eq!(stored.operation, op);
        assert_eq!(stored.evidence(), Some(EVIDENCE));
        other.close().await;
        pool.close().await;
    }

    #[tokio::test]
    async fn supersession_race_links_one_replacement_without_mutating_old_bytes() {
        let (dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        arm(&pool, &op, &admission(NOW)).await.unwrap();
        let old = snapshot(&pool).await;
        let deadline = op.envelope().send_deadline_ms;
        let a = successor(&op);
        let b = successor(&op);
        let ia = ReplacementInput::CarryEquivalent {
            proof: UnchangedProof(proof(&old, deadline)),
            replacement: a.clone(),
        };
        let ib = ReplacementInput::CarryEquivalent {
            proof: UnchangedProof(proof(&old, deadline)),
            replacement: b.clone(),
        };
        let other = open(&dir.path().join("operations.sqlite")).await;
        let input = admission(deadline);
        let (result_a, result_b) = tokio::join!(
            replace_expired(&pool, &old, &ia, &input),
            replace_expired(&other, &old, &ib, &input)
        );
        let results = [result_a.unwrap(), result_b.unwrap()];
        let expected = OperationSnapshot {
            operation: if matches!(&results[0], ArmResult::Inserted(_)) {
                a
            } else {
                b
            },
            revision: 0,
            state: OperationState::Pending,
            evidence: None,
            supersedes: Some(op.envelope().operation_id.clone()),
            recovery_halt: None,
        };
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, ArmResult::Inserted(_)))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, ArmResult::Lost))
                .count(),
            1
        );
        let permit = results
            .into_iter()
            .find_map(|result| match result {
                ArmResult::Inserted(permit) => Some(permit),
                _ => None,
            })
            .unwrap();
        assert_eq!(permit.operation(), expected.operation());
        assert_eq!(permit.snapshot(), &expected);
        let pending = snapshot(&pool).await;
        assert_eq!(pending, expected);
        assert_eq!(
            pending.supersedes(),
            Some(op.envelope().operation_id.as_str())
        );
        let rows = all(&pool).await;
        assert_eq!(rows.len(), 2);
        let retired = rows.iter().find(|s| s.operation == op).unwrap();
        assert_eq!(retired.state, OperationState::Superseded);
        assert_eq!(retired.revision, 1);
        assert_eq!(retired.operation.as_bytes(), op.as_bytes());
        assert_eq!(
            pending.operation.envelope().semantic,
            op.envelope().semantic
        );
        assert_eq!(
            pending.operation.envelope().prestate,
            op.envelope().prestate
        );
        assert!(matches!(
            replace_expired(&pool, &old, &ia, &input).await.unwrap(),
            ArmResult::Lost
        ));
        let armed = permit.consume();
        assert_eq!(armed.snapshot(), &expected);
        assert_eq!(
            reconcile_proven(&other, &pending, &OperationProof(proof(&pending, deadline)))
                .await
                .unwrap(),
            CasResult::Written
        );
        assert_eq!(armed.operation(), expected.operation());
        assert_eq!(armed.snapshot(), &expected);
        let reconciled = all(&other)
            .await
            .into_iter()
            .find(|row| row.operation() == expected.operation())
            .unwrap();
        assert_eq!(reconciled.state(), OperationState::Proven);
        assert_eq!(reconciled.revision(), 1);
        assert_ne!(armed.snapshot(), &reconciled);
        crate::migrations::migrate(&pool).await.unwrap();
        other.close().await;
        pool.close().await;
    }

    #[tokio::test]
    async fn replacement_insert_failure_rolls_back_superseded_transition() {
        let (_dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        arm(&pool, &op, &admission(NOW)).await.unwrap();
        let old = snapshot(&pool).await;
        let deadline = op.envelope().send_deadline_ms;
        let replacement = successor(&op);
        let input = ReplacementInput::CarryEquivalent {
            proof: UnchangedProof(proof(&old, deadline)),
            replacement,
        };
        sqlx::raw_sql("CREATE TRIGGER fail_replacement BEFORE INSERT ON native_operation_intents WHEN NEW.supersedes IS NOT NULL BEGIN SELECT RAISE(ABORT, 'replacement fault'); END").execute(&pool).await.unwrap();
        assert!(matches!(
            replace_expired(&pool, &old, &input, &admission(deadline)).await,
            Err(StoreError::Sqlite(_))
        ));
        assert_eq!(snapshot(&pool).await, old);
        assert_eq!(all(&pool).await.len(), 1);
        sqlx::raw_sql("DROP TRIGGER fail_replacement")
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            replace_expired(&pool, &old, &input, &admission(deadline))
                .await
                .unwrap(),
            ArmResult::Inserted(_)
        ));
        pool.close().await;
    }

    // Adversarial storage only: these malformed payloads do not purport to be
    // native receipts. A stale snapshot must not let generic evidence consume
    // a row that current admission and pending load would refuse.
    #[tokio::test]
    async fn refused_catalog_stale_snapshots_cannot_resolve_or_replace() {
        for kind in [OperationKind::Continue, OperationKind::Claim] {
            let (_dir, pool) = database().await;
            let base = fixture(&pool, 1, true).await;
            let mut e = base.envelope().clone();
            e.kind = kind;
            if kind == OperationKind::Continue {
                e.semantic.expected_owner = Some("{\"epoch\":1}".into());
                e.semantic.owner_expiry_ms = Some(e.send_deadline_ms);
                e.semantic.mutation = "{\"continuation\":{\"v\":99}}".into();
            } else {
                e.semantic.mutation = "{\"item_kind\":\"edge-error\"}".into();
            }
            let op = StoredOperation::new(e).unwrap();
            let mut connection = pool.acquire().await.unwrap();
            let stale = insert(&mut connection, &op, None).await.unwrap();
            drop(connection);
            assert!(matches!(
                arm(&pool, &op, &admission(NOW)).await,
                Err(StoreError::InvalidProof)
            ));
            assert!(matches!(
                arm_trusted(&pool, &op, &admission(NOW)).await,
                Err(StoreError::InvalidProof)
            ));
            assert!(matches!(
                pending_operations(&pool).await,
                Err(StoreError::InvalidSnapshot)
            ));
            assert!(matches!(
                halt_operation(&pool, &stale, "adversarial stale snapshot").await,
                Err(StoreError::InvalidProof)
            ));
            let deadline = op.envelope().send_deadline_ms;
            let mut replacement = op.envelope().clone();
            replacement.operation_id = Uuid::new_v4().to_string();
            replacement.send_deadline_ms += 30_000;
            let replacement = if kind == OperationKind::Continue {
                replacement.kind = OperationKind::Scavenge;
                replacement.semantic.expected_owner = None;
                replacement.semantic.owner_expiry_ms = None;
                replacement.semantic.saved_output = None;
                replacement.semantic.prepared_successor = None;
                ReplacementInput::RetireThroughScavenge {
                    proof: UnchangedProof(proof(&stale, deadline)),
                    replacement: StoredOperation::new(replacement).unwrap(),
                }
            } else {
                ReplacementInput::CarryEquivalent {
                    proof: UnchangedProof(proof(&stale, deadline)),
                    replacement: StoredOperation::new(replacement).unwrap(),
                }
            };
            assert!(matches!(
                replace_expired(&pool, &stale, &replacement, &admission(deadline)).await,
                Err(StoreError::InvalidProof)
            ));
            assert!(matches!(
                replace_expired_trusted(&pool, &stale, &replacement, &admission(deadline)).await,
                Err(StoreError::InvalidProof)
            ));
            assert!(matches!(
                resolve_fresh_no_effects(&pool, &stale, &FreshNoEffectsProof(proof(&stale, NOW)))
                    .await,
                Err(StoreError::InvalidProof)
            ));
            if kind == OperationKind::Claim {
                assert!(matches!(
                    reconcile_proven(&pool, &stale, &OperationProof(proof(&stale, NOW))).await,
                    Err(StoreError::InvalidProof)
                ));
            }
            let mut connection = pool.acquire().await.unwrap();
            assert_eq!(
                load_snapshot(&mut connection, &op.envelope().operation_id)
                    .await
                    .unwrap(),
                Some(stale)
            );
            drop(connection);
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn owner_expiry_requires_explicit_scavenge_retirement_and_preserved_saved_facts() {
        for kind in [OperationKind::Renew, OperationKind::MarkStarted] {
            let (_dir, pool) = database().await;
            let base = fixture(&pool, 1, true).await;
            let mut e = base.envelope().clone();
            e.kind = kind;
            e.semantic.expected_owner = Some("{\"epoch\":1,\"token\":\"old\"}".into());
            e.semantic.owner_expiry_ms = Some(e.send_deadline_ms);
            let op = StoredOperation::new(e).unwrap();
            let deadline = op.envelope().send_deadline_ms;
            let mut next = op.envelope().clone();
            next.operation_id = Uuid::new_v4().to_string();
            next.send_deadline_ms += 30_000;
            next.kind = OperationKind::Scavenge;
            next.semantic.saved_output = None;
            next.semantic.prepared_successor = None;
            next.prestate = "{\"expired_owner\":true}".into();
            next.semantic.mutation = "{\"retire\":\"old-owner\"}".into();
            let replacement = StoredOperation::new(next).unwrap();
            assert!(!replacement_storage_matches(&op, &replacement, false));
            assert!(replacement_storage_matches(&op, &replacement, true));
            for field in ["output", "successor", "both"] {
                let mut bad = replacement.envelope().clone();
                if field != "successor" {
                    bad.semantic.saved_output = Some("{\"old\":1}".into());
                }
                if field != "output" {
                    bad.semantic.prepared_successor = Some("{\"old\":2}".into());
                }
                let bad = StoredOperation::new(bad).unwrap();
                assert!(!replacement_storage_matches(&op, &bad, true), "{field}");
            }
            assert!(matches!(
                arm(&pool, &op, &admission(NOW)).await,
                Err(StoreError::InvalidProof)
            ));
            assert!(deadline > NOW);
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn halt_and_both_existing_resource_blocks_commit_or_rollback_together() {
        let (dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        let unrelated = fixture(&pool, 2, true).await;
        arm(&pool, &op, &admission(NOW)).await.unwrap();
        let old = snapshot(&pool).await;
        let mut ddl_connection = pool.acquire().await.unwrap();
        for fault in ["RAISE(ABORT, 'block fault')", "RAISE(IGNORE)"] {
            let ddl = format!(
                "CREATE TRIGGER fail_queue_block BEFORE INSERT ON native_recovery_blocks WHEN NEW.resource_key = '{{queue}}:queue:item' BEGIN SELECT {fault}; END"
            );
            sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
                .execute(&mut *ddl_connection)
                .await
                .unwrap();
            assert!(
                halt_operation(&pool, &old, "partial native effect")
                    .await
                    .is_err(),
                "{fault}"
            );
            assert_eq!(snapshot(&pool).await, old);
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                0
            );
            sqlx::raw_sql("DROP TRIGGER fail_queue_block")
                .execute(&mut *ddl_connection)
                .await
                .unwrap();
        }
        drop(ddl_connection);
        assert_eq!(
            halt_operation(&pool, &old, "partial native effect")
                .await
                .unwrap(),
            CasResult::Written
        );
        assert_eq!(
            halt_operation(&pool, &old, "different").await.unwrap(),
            CasResult::Lost
        );
        pool.close().await;
        let reopened = open(&dir.path().join("operations.sqlite")).await;
        crate::migrations::migrate(&reopened).await.unwrap();
        let halted = snapshot(&reopened).await;
        assert_eq!(halted.state, OperationState::Halted);
        assert_eq!(halted.recovery_halt(), Some("partial native effect"));
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
                .fetch_one(&reopened)
                .await
                .unwrap(),
            2
        );
        assert!(matches!(
            arm(&reopened, &unrelated, &admission(NOW)).await.unwrap(),
            ArmResult::Lost
        ));
        assert!(
            crate::schedule_store::claim_next(&reopened, NOW)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            reconcile_proven(&reopened, &halted, &OperationProof(proof(&halted, NOW)))
                .await
                .unwrap(),
            CasResult::Lost
        );
        reopened.close().await;
    }

    #[tokio::test]
    async fn sql_guards_preserve_identity_deadline_evidence_and_retained_associations() {
        let (_dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        arm(&pool, &op, &admission(NOW)).await.unwrap();
        for sql in [
            "UPDATE native_operation_intents SET operation_id = 'new'",
            "UPDATE native_operation_intents SET kind = 'adopt'",
            "UPDATE native_operation_intents SET run_id = zeroblob(16)",
            "UPDATE native_operation_intents SET source_kind = 'adoption', source_reference = '00000000-0000-4000-a000-000000000000', source_outbox_id = NULL",
            "UPDATE native_operation_intents SET source_outbox_id = 99",
            "UPDATE native_operation_intents SET schedule_sha256 = printf('%064d', 0)",
            "UPDATE native_operation_intents SET operation_payload = x'7b7d'",
            "UPDATE native_operation_intents SET operation_sha256 = printf('%064d', 0)",
            "UPDATE native_operation_intents SET send_deadline_ms = send_deadline_ms + 1",
            "UPDATE native_operation_intents SET revision = revision + 1",
            "UPDATE native_operation_intents SET state = 'proven', revision = 1",
            "UPDATE native_operation_intents SET state = 'halted', revision = 1",
            "UPDATE native_operation_intents SET evidence = x'01'",
            "DELETE FROM native_operation_intents",
            "DELETE FROM native_outbox",
            "DELETE FROM native_run_status",
            "INSERT OR REPLACE INTO native_operation_intents SELECT * FROM native_operation_intents",
        ] {
            assert!(
                sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                    .execute(&pool)
                    .await
                    .is_err(),
                "{sql}"
            );
        }
        let old = snapshot(&pool).await;
        assert_eq!(old.operation, op);
        reconcile_proven(&pool, &old, &OperationProof(proof(&old, NOW)))
            .await
            .unwrap();
        for sql in [
            "UPDATE native_operation_intents SET evidence = x'02', revision = 2",
            "UPDATE native_operation_intents SET evidence = NULL, state = 'pending', revision = 2",
            "UPDATE native_operation_intents SET state = 'no_effects', revision = 2",
            "DELETE FROM native_operation_intents",
            "INSERT OR REPLACE INTO native_operation_intents SELECT operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms,0,'pending',NULL,supersedes,NULL FROM native_operation_intents",
        ] {
            assert!(
                sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                    .execute(&pool)
                    .await
                    .is_err(),
                "{sql}"
            );
        }
        assert_eq!(all(&pool).await[0].evidence(), Some(EVIDENCE));
        pool.close().await;
    }

    // Capture every column's SQLite storage value, including rowid and opaque
    // source/witness/evidence bytes. Expectations come from committed rows,
    // never from the operation encoder or source-validation helpers.
    async fn retention_bytes(connection: &mut SqliteConnection) -> Vec<(String, Vec<Vec<String>>)> {
        let mut result = Vec::new();
        for table in [
            "native_outbox",
            "native_run_status",
            "native_operation_intents",
            "native_recovery_blocks",
            "sqlite_sequence",
        ] {
            let columns: Vec<String> =
                sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA table_info({table})")))
                    .fetch_all(&mut *connection)
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| format!("quote(\"{}\")", row.get::<String, _>("name")))
                    .collect();
            let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT quote(rowid), {} FROM {table} ORDER BY rowid",
                columns.join(",")
            )))
            .fetch_all(&mut *connection)
            .await
            .unwrap()
            .iter()
            .map(|row| (0..=columns.len()).map(|i| row.get(i)).collect())
            .collect();
            result.push((table.to_owned(), rows));
        }
        result
    }

    async fn retained_fixture(pool: &SqlitePool, state: &str) {
        let op = fixture(pool, 1, true).await;
        fixture(pool, 2, true).await;
        arm(pool, &op, &admission(NOW)).await.unwrap();
        let old = snapshot(pool).await;
        match state {
            "proven" => {
                reconcile_proven(pool, &old, &OperationProof(proof(&old, NOW)))
                    .await
                    .unwrap();
            }
            "no_effects" => {
                resolve_fresh_no_effects(pool, &old, &FreshNoEffectsProof(proof(&old, NOW)))
                    .await
                    .unwrap();
            }
            "superseded" => {
                replace_expired(
                    pool,
                    &old,
                    &ReplacementInput::CarryEquivalent {
                        proof: UnchangedProof(proof(&old, op.envelope().send_deadline_ms)),
                        replacement: successor(&op),
                    },
                    &admission(op.envelope().send_deadline_ms),
                )
                .await
                .unwrap();
            }
            "halted" => {
                halt_operation(pool, &old, "retained native diagnostic")
                    .await
                    .unwrap();
            }
            "pending" => {}
            _ => unreachable!(),
        }
        let actual: String =
            sqlx::query_scalar("SELECT state FROM native_operation_intents WHERE operation_id = ?")
                .bind(&op.envelope().operation_id)
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(actual, state);
        // Pin diagnostic bytes even outside halted state, after admission.
        sqlx::query("UPDATE native_run_status SET blocked_reason=coalesce(blocked_reason, 'retained SQL diagnostic') WHERE rowid=1")
            .execute(pool).await.unwrap();
    }

    async fn assert_retention_replacements(cases: &[(&str, &str)], diagnostics: &[&str]) {
        let mut bypasses = Vec::new();
        for (foreign_keys, recursive_triggers) in
            [(true, false), (false, false), (true, true), (false, true)]
        {
            for state in ["pending", "proven", "no_effects", "superseded", "halted"] {
                let (_dir, pool) = database().await;
                retained_fixture(&pool, state).await;
                let mut connection = pool.acquire().await.unwrap();
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "PRAGMA foreign_keys = {}; PRAGMA recursive_triggers = {}",
                    i32::from(foreign_keys),
                    i32::from(recursive_triggers)
                )))
                .execute(&mut *connection)
                .await
                .unwrap();
                assert_eq!(
                    sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
                        .fetch_one(&mut *connection)
                        .await
                        .unwrap(),
                    i64::from(foreign_keys)
                );
                assert_eq!(
                    sqlx::query_scalar::<_, i64>("PRAGMA recursive_triggers")
                        .fetch_one(&mut *connection)
                        .await
                        .unwrap(),
                    i64::from(recursive_triggers)
                );
                let before = retention_bytes(&mut connection).await;
                for (name, sql) in cases {
                    let mut tx = connection.begin().await.unwrap();
                    match sqlx::raw_sql(sqlx::AssertSqlSafe(*sql))
                        .execute(&mut *tx)
                        .await
                    {
                        Ok(_) => {
                            // Keep running independent repro paths on the old owner.
                            // The repair must reject without committing erased victims.
                            let clean = sqlx::query("PRAGMA foreign_key_check")
                                .fetch_all(&mut *tx)
                                .await
                                .unwrap()
                                .is_empty();
                            let changed = retention_bytes(&mut tx).await != before;
                            eprintln!(
                                "replacement bypass: {name}, state={state}, foreign_keys={foreign_keys}, recursive_triggers={recursive_triggers}, foreign_key_check_clean={clean}, stored_bytes_changed={changed}"
                            );
                            bypasses.push(format!(
                                "{name}/{state}/fk={foreign_keys}/recursive={recursive_triggers}"
                            ));
                            tx.rollback().await.unwrap();
                        }
                        Err(error) => {
                            if !diagnostics
                                .iter()
                                .any(|diagnostic| error.to_string().contains(diagnostic))
                            {
                                bypasses.push(format!("{name}/{state}/fk={foreign_keys}/recursive={recursive_triggers}: rejected without retention guard: {error}"));
                            }
                            // ABORT must undo earlier allowed rows in the same
                            // statement, without relying on our transaction rollback.
                            assert_eq!(retention_bytes(&mut tx).await, before, "{name}/{state}");
                            tx.commit().await.unwrap();
                        }
                    }
                    assert_eq!(
                        retention_bytes(&mut connection).await,
                        before,
                        "{name}/{state}"
                    );
                    assert!(
                        sqlx::query("PRAGMA foreign_key_check")
                            .fetch_all(&mut *connection)
                            .await
                            .unwrap()
                            .is_empty()
                    );
                }
                drop(connection);
                pool.close().await;
            }
        }
        assert!(
            bypasses.is_empty(),
            "retention replacements were accepted: {bypasses:?}"
        );
    }

    #[tokio::test]
    async fn retained_outbox_replacements_abort_all_conflicts_and_preserve_exact_bytes() {
        assert_retention_replacements(&[
            ("primary id", "INSERT OR REPLACE INTO native_outbox (id,account_id,workspace_id,dedupe_key,kind,payload) VALUES (1,'a','w','changed','schedule_run','erased source and witness')"),
            ("unique dedupe auto id", "INSERT OR REPLACE INTO native_outbox (account_id,workspace_id,dedupe_key,kind,payload) VALUES ('a','w','schedule-1','schedule_run','erased source and witness')"),
            // INTEGER PRIMARY KEY aliases rowid on this table.
            ("explicit rowid", "INSERT OR REPLACE INTO native_outbox (rowid,account_id,workspace_id,dedupe_key,kind,payload) VALUES (1,'a','w','changed','schedule_run','erased source and witness')"),
            ("retained dedupe second victim", "INSERT OR REPLACE INTO native_outbox (id,account_id,workspace_id,dedupe_key,kind,payload) VALUES (2,'a','w','schedule-1','schedule_run','erased source and witness')"),
            ("retained id second victim", "INSERT OR REPLACE INTO native_outbox (id,account_id,workspace_id,dedupe_key,kind,payload) VALUES (1,'a','w','schedule-2','schedule_run','erased source and witness')"),
            ("multi-row statement rollback", "INSERT OR REPLACE INTO native_outbox (account_id,workspace_id,dedupe_key,kind,payload) VALUES ('a','w','ordinary-first','schedule_run','allowed first row'),('a','w','schedule-1','schedule_run','erased source and witness')"),
        ], &["native operation source must be retained", "native schedule owner must be retained: run status reference"]).await;
        // v3 immutability triggers run before UPDATE conflict resolution and
        // already reject both outbox keys, including the rowid alias.
        assert_retention_replacements(
            &[
                (
                    "update outbox id victim",
                    "UPDATE OR REPLACE native_outbox SET id=1 WHERE id=2",
                ),
                (
                    "update outbox rowid victim",
                    "UPDATE OR REPLACE native_outbox SET rowid=1 WHERE id=2",
                ),
                (
                    "update outbox dedupe victim",
                    "UPDATE OR REPLACE native_outbox SET dedupe_key='schedule-1' WHERE id=2",
                ),
            ],
            &["native outbox source is immutable"],
        )
        .await;
    }

    #[tokio::test]
    async fn retained_run_replacements_abort_all_conflicts_and_preserve_exact_bytes() {
        assert_retention_replacements(&[
            ("primary run id", "INSERT OR REPLACE INTO native_run_status (run_id,function_id,event_internal_id,status) SELECT run_id,'changed',zeroblob(16),'completed' FROM native_run_status WHERE rowid=1"),
            ("explicit rowid", "INSERT OR REPLACE INTO native_run_status (rowid,run_id,function_id,event_internal_id,status) VALUES (1,zeroblob(16),'changed',zeroblob(16),'completed')"),
            ("retained run id second victim", "INSERT OR REPLACE INTO native_run_status (rowid,run_id,function_id,event_internal_id,status) SELECT 2,run_id,'changed',zeroblob(16),'completed' FROM native_run_status WHERE rowid=1"),
            ("retained rowid second victim", "INSERT OR REPLACE INTO native_run_status (rowid,run_id,function_id,event_internal_id,status) SELECT 1,run_id,'changed',zeroblob(16),'completed' FROM native_run_status WHERE rowid=2"),
            ("multi-row statement rollback", "INSERT OR REPLACE INTO native_run_status (run_id,function_id,event_internal_id,status) SELECT zeroblob(16),'ordinary-first',zeroblob(16),'queued' UNION ALL SELECT run_id,'changed',zeroblob(16),'completed' FROM native_run_status WHERE rowid=1"),
        ], &["native operation run must be retained"]).await;
    }

    #[tokio::test]
    async fn retained_run_update_replacements_abort_all_conflicts_and_preserve_exact_bytes() {
        assert_retention_replacements(&[
            ("update run id victim", "UPDATE OR REPLACE native_run_status SET run_id=(SELECT run_id FROM native_run_status WHERE rowid=1) WHERE rowid=2"),
            ("update rowid victim", "UPDATE OR REPLACE native_run_status SET rowid=1 WHERE rowid=2"),
            ("update both conflict keys", "UPDATE OR REPLACE native_run_status SET rowid=1,run_id=(SELECT run_id FROM native_run_status WHERE rowid=1) WHERE rowid=2"),
            ("update retained association", "UPDATE OR REPLACE native_run_status SET run_id=zeroblob(16) WHERE rowid=1"),
            ("update retained into unreferenced run", "UPDATE OR REPLACE native_run_status SET run_id=(SELECT run_id FROM native_run_status WHERE rowid=2) WHERE rowid=1"),
            ("update retained into unreferenced rowid", "UPDATE OR REPLACE native_run_status SET rowid=2,run_id=zeroblob(16) WHERE rowid=1"),
            // First row progresses before the second row replaces it: ABORT
            // must restore both the earlier UPDATE and its conflict victim.
            ("multi-row update rollback", "UPDATE OR REPLACE native_run_status SET status='changed',run_id=(SELECT run_id FROM native_run_status WHERE rowid=1)"),
            ("upsert changes retained association", "INSERT INTO native_run_status (run_id,function_id,event_internal_id,status) SELECT run_id,'changed',event_internal_id,'completed' FROM native_run_status WHERE rowid=1 ON CONFLICT(run_id) DO UPDATE SET run_id=zeroblob(16)"),
        ], &["native operation run must be retained"]).await;
    }

    #[tokio::test]
    async fn retained_sources_allow_safe_conflicts_and_progress_without_changing_evidence() {
        // These must succeed on retained sources. BEFORE INSERT cannot tell
        // whether conflict resolution will ignore, update, or replace a row.
        let cases = [
            (
                "outbox ignore id",
                "INSERT OR IGNORE INTO native_outbox (id,account_id,workspace_id,dedupe_key,kind,payload) VALUES (1,'a','w','different','schedule_run','ignored')",
                false,
            ),
            (
                "outbox ignore rowid",
                "INSERT OR IGNORE INTO native_outbox (rowid,account_id,workspace_id,dedupe_key,kind,payload) VALUES (1,'a','w','different','schedule_run','ignored')",
                false,
            ),
            (
                "outbox ignore dedupe",
                "INSERT OR IGNORE INTO native_outbox (account_id,workspace_id,dedupe_key,kind,payload) VALUES ('a','w','schedule-1','schedule_run','ignored')",
                false,
            ),
            (
                "outbox do nothing id",
                "INSERT INTO native_outbox (id,account_id,workspace_id,dedupe_key,kind,payload) VALUES (1,'a','w','different','schedule_run','ignored') ON CONFLICT(id) DO NOTHING",
                false,
            ),
            (
                "outbox do nothing dedupe",
                "INSERT INTO native_outbox (account_id,workspace_id,dedupe_key,kind,payload) VALUES ('a','w','schedule-1','schedule_run','ignored') ON CONFLICT(dedupe_key) DO NOTHING",
                false,
            ),
            (
                "outbox progress id",
                "INSERT INTO native_outbox (id,account_id,workspace_id,dedupe_key,kind,payload) VALUES (1,'a','w','different','schedule_run','ignored') ON CONFLICT(id) DO UPDATE SET attempts=attempts+1",
                true,
            ),
            (
                "outbox progress dedupe",
                "INSERT INTO native_outbox (account_id,workspace_id,dedupe_key,kind,payload) VALUES ('a','w','schedule-1','schedule_run','ignored') ON CONFLICT(dedupe_key) DO UPDATE SET attempts=attempts+1",
                true,
            ),
            (
                "outbox update ignore",
                "UPDATE OR IGNORE native_outbox SET attempts=attempts+1 WHERE id=1",
                true,
            ),
            (
                "outbox update replace progress",
                "UPDATE OR REPLACE native_outbox SET attempts=attempts+1 WHERE id=1",
                true,
            ),
            (
                "run ignore id",
                "INSERT OR IGNORE INTO native_run_status (run_id,function_id,event_internal_id,status) SELECT run_id,'ignored',zeroblob(16),'completed' FROM native_run_status WHERE rowid=1",
                false,
            ),
            (
                "run ignore rowid",
                "INSERT OR IGNORE INTO native_run_status (rowid,run_id,function_id,event_internal_id,status) VALUES (1,zeroblob(16),'ignored',zeroblob(16),'completed')",
                false,
            ),
            (
                "run do nothing id",
                "INSERT INTO native_run_status (run_id,function_id,event_internal_id,status) SELECT run_id,'ignored',zeroblob(16),'completed' FROM native_run_status WHERE rowid=1 ON CONFLICT(run_id) DO NOTHING",
                false,
            ),
            (
                "run do nothing rowid",
                "INSERT INTO native_run_status (rowid,run_id,function_id,event_internal_id,status) VALUES (1,zeroblob(16),'ignored',zeroblob(16),'completed') ON CONFLICT(rowid) DO NOTHING",
                false,
            ),
            (
                "run progress upsert",
                "INSERT INTO native_run_status (run_id,function_id,event_internal_id,status) SELECT run_id,'ignored',zeroblob(16),'completed' FROM native_run_status WHERE rowid=1 ON CONFLICT(run_id) DO UPDATE SET status='running'",
                false,
            ),
            (
                "run update ignore conflict",
                "UPDATE OR IGNORE native_run_status SET run_id=(SELECT run_id FROM native_run_status WHERE rowid=1) WHERE rowid=2",
                false,
            ),
            (
                "run update ignore rowid conflict",
                "UPDATE OR IGNORE native_run_status SET rowid=1 WHERE rowid=2",
                false,
            ),
            (
                "run update replace progress",
                "UPDATE OR REPLACE native_run_status SET status='running' WHERE rowid=1",
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (foreign_keys, recursive_triggers) in
            [(true, false), (false, false), (true, true), (false, true)]
        {
            for state in ["pending", "proven", "no_effects", "superseded", "halted"] {
                let (_dir, pool) = database().await;
                retained_fixture(&pool, state).await;
                let mut connection = pool.acquire().await.unwrap();
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "PRAGMA foreign_keys={}; PRAGMA recursive_triggers={}",
                    i32::from(foreign_keys),
                    i32::from(recursive_triggers)
                )))
                .execute(&mut *connection)
                .await
                .unwrap();
                assert_eq!(
                    sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
                        .fetch_one(&mut *connection)
                        .await
                        .unwrap(),
                    i64::from(foreign_keys)
                );
                assert_eq!(
                    sqlx::query_scalar::<_, i64>("PRAGMA recursive_triggers")
                        .fetch_one(&mut *connection)
                        .await
                        .unwrap(),
                    i64::from(recursive_triggers)
                );
                let before = retention_bytes(&mut connection).await;
                // AUTOINCREMENT may advance on a safe ignored insert. Compare
                // all retained storage values, allowing only that bookkeeping
                // and the explicitly requested counter/status progress.
                let attempt_column: i64 = sqlx::query_scalar(
                    "SELECT cid+1 FROM pragma_table_info('native_outbox') WHERE name='attempts'",
                )
                .fetch_one(&mut *connection)
                .await
                .unwrap();
                let status_column: i64 = sqlx::query_scalar(
                    "SELECT cid+1 FROM pragma_table_info('native_run_status') WHERE name='status'",
                )
                .fetch_one(&mut *connection)
                .await
                .unwrap();
                for (name, sql, progress) in cases {
                    let mut tx = connection.begin().await.unwrap();
                    match sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&mut *tx).await {
                        Err(error) => failures.push(format!("{name}/{state}/fk={foreign_keys}/recursive={recursive_triggers}: {error}")),
                        Ok(_) => {
                            let mut expected = before.clone();
                            if progress {
                                let old: i64 = expected[0].1[0][attempt_column as usize].parse().unwrap();
                                expected[0].1[0][attempt_column as usize] = (old+1).to_string();
                            }
                            if name == "run progress upsert" || name == "run update replace progress" {
                                expected[1].1[0][status_column as usize] = "'running'".to_owned();
                            }
                            expected.retain(|(table, _)| table != "sqlite_sequence");
                            let mut after = retention_bytes(&mut tx).await;
                            after.retain(|(table, _)| table != "sqlite_sequence");
                            assert_eq!(after, expected, "{name}/{state}/fk={foreign_keys}/recursive={recursive_triggers}");
                            assert!(sqlx::query("PRAGMA foreign_key_check").fetch_all(&mut *tx).await.unwrap().is_empty());
                        }
                    }
                    tx.rollback().await.unwrap();
                    assert_eq!(retention_bytes(&mut connection).await, before);
                }
                drop(connection);
                pool.close().await;
            }
        }
        assert!(
            failures.is_empty(),
            "safe conflict paths rejected: {failures:?}"
        );
    }

    #[tokio::test]
    async fn retention_guards_allow_unreferenced_writes_and_in_place_progress() {
        let (_dir, pool) = database().await;
        retained_fixture(&pool, "pending").await;
        let mut connection = pool.acquire().await.unwrap();
        sqlx::raw_sql("PRAGMA recursive_triggers = OFF")
            .execute(&mut *connection)
            .await
            .unwrap();
        // An explicit negative rowid is legal. Omitted NEW.rowid is undefined
        // in BEFORE INSERT triggers (SQLite currently uses -1), so an ordinary
        // auto-rowid insert must not be confused with replacing this row.
        sqlx::raw_sql("UPDATE native_run_status SET rowid=-1 WHERE rowid=1")
            .execute(&mut *connection)
            .await
            .unwrap();
        // Ordinary in-place progress must remain possible on referenced rows.
        sqlx::raw_sql("UPDATE native_outbox SET attempts=attempts+1 WHERE id=1;
            UPDATE native_run_status SET status='running' WHERE rowid=-1;
            INSERT INTO native_outbox (account_id,workspace_id,dedupe_key,kind,payload) VALUES ('a','w','ordinary','schedule_run','new source');
            INSERT INTO native_run_status (run_id,function_id,event_internal_id,status) VALUES (zeroblob(16),'ordinary',zeroblob(16),'queued');
            INSERT OR REPLACE INTO native_outbox (id,account_id,workspace_id,dedupe_key,kind,payload) VALUES (2,'a','w','schedule-2','schedule_run','unreferenced replacement');
            INSERT OR REPLACE INTO native_run_status (rowid,run_id,function_id,event_internal_id,status) SELECT rowid,run_id,'unreferenced replacement',event_internal_id,'queued' FROM native_run_status WHERE rowid=2;")
            .execute(&mut *connection).await.unwrap();
        let unreferenced: (
            String,
            String,
            String,
            i64,
            Option<String>,
            Option<String>,
            Option<i64>,
        ) = sqlx::query_as(
            "SELECT owner.run_id, owner.owner, outbox.payload, outbox.attempts,
                    outbox.claim_token, outbox.claim_until, outbox.claim_until_ms
             FROM native_run_owners owner JOIN native_outbox outbox ON outbox.id = owner.outbox_id
             WHERE outbox.id = 2",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(
            unreferenced,
            (
                "outbox:2".into(),
                "legacy".into(),
                "unreferenced replacement".into(),
                0,
                None,
                None,
                None,
            )
        );
        let unreferenced_outcome: (Option<String>, Option<String>, Option<String>, i64) =
            sqlx::query_as(
                "SELECT outcome, completed_at, recovery_halt, had_unknown
                 FROM native_outbox WHERE id = 2",
            )
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(unreferenced_outcome, (None, None, None, 0));
        let prepared: (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT prepared_payload, prepared_sha256 FROM native_outbox WHERE id = 2",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(prepared, (None, None));
        let references: (i64, i64, i64) = sqlx::query_as(
            "SELECT
                (SELECT count(*) FROM native_operation_intents WHERE source_outbox_id = 2),
                (SELECT count(*) FROM native_runtime_windows WHERE source_outbox_id = 2),
                (SELECT count(*) FROM native_terminal_links WHERE kind = 'source' AND target_rowid = 2)",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(references, (0, 0, 0));
        sqlx::query("DELETE FROM native_outbox WHERE id = 2")
            .execute(&mut *connection)
            .await
            .expect("an unreferenced legacy schedule row remains cleanable");
        sqlx::query("DELETE FROM native_run_status WHERE rowid = 2")
            .execute(&mut *connection)
            .await
            .unwrap();
        let retained: (String, i64, String) = sqlx::query_as("SELECT o.payload,o.attempts,n.status FROM native_operation_intents i JOIN native_outbox o ON o.id=i.source_outbox_id JOIN native_run_status n ON n.run_id=i.run_id")
            .fetch_one(&mut *connection).await.unwrap();
        assert!(retained.0.contains("test/operation"));
        assert_eq!(retained.1, 1);
        assert_eq!(retained.2, "running");
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_outbox WHERE dedupe_key='ordinary' AND payload='new source'").fetch_one(&mut *connection).await.unwrap(), 1);
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_run_status WHERE run_id=zeroblob(16) AND function_id='ordinary'").fetch_one(&mut *connection).await.unwrap(), 1);
        sqlx::raw_sql("PRAGMA foreign_keys = OFF")
            .execute(&mut *connection)
            .await
            .unwrap();
        let before = retention_bytes(&mut connection).await;
        let error = sqlx::raw_sql("INSERT OR REPLACE INTO native_run_status (rowid,run_id,function_id,event_internal_id,status) VALUES (-1,zeroblob(16),'erased negative rowid',zeroblob(16),'completed')")
            .execute(&mut *connection).await.expect_err("retained explicit negative rowid replacement");
        assert!(
            error
                .to_string()
                .contains("native operation run must be retained"),
            "{error}"
        );
        assert_eq!(retention_bytes(&mut connection).await, before);
        drop(connection);
        pool.close().await;
    }

    #[tokio::test]
    async fn actual_sql_run_association_changes_fail_closed_before_insertion() {
        for damage in [
            "UPDATE function_runs SET function_id = 'other'",
            "UPDATE function_runs SET function_version = 2",
            "UPDATE function_runs SET workspace_id = 'other'",
            "UPDATE function_runs SET event_id = zeroblob(16)",
            "UPDATE function_runs SET event_id = x'01'",
            "UPDATE native_run_status SET function_id = 'other'",
            "UPDATE native_run_status SET event_internal_id = zeroblob(16)",
            "UPDATE native_run_status SET event_internal_id = x'01'",
            "UPDATE native_run_status SET event_internal_id = CAST(event_internal_id AS TEXT)",
            "UPDATE function_runs SET event_id = CAST(event_id AS TEXT)",
            "INSERT INTO function_runs SELECT * FROM function_runs",
            "DELETE FROM function_runs",
        ] {
            let (_dir, pool) = database().await;
            let op = fixture(&pool, 1, true).await;
            sqlx::raw_sql(sqlx::AssertSqlSafe(damage))
                .execute(&pool)
                .await
                .unwrap();
            assert!(arm(&pool, &op, &admission(NOW)).await.is_err(), "{damage}");
            assert_eq!(all(&pool).await.len(), 0);
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn pending_a_requires_explicit_bound_storage_attestation() {
        let (_dir, pool) = database().await;
        let op = fixture(&pool, 1, false).await;
        assert!(matches!(
            arm(&pool, &op, &admission(NOW)).await,
            Err(StoreError::InvalidProof)
        ));
        let mut input = AdmissionInput {
            observed_at_ms: NOW,
            schedule: ScheduleAdmission::VerifiedPending {
                source_sha256: op.envelope().source.source_sha256.clone(),
                schedule_sha256: "0".repeat(64),
                evidence: EVIDENCE.to_vec(),
            },
        };
        assert!(matches!(
            arm(&pool, &op, &input).await,
            Err(StoreError::InvalidProof)
        ));
        if let ScheduleAdmission::VerifiedPending {
            schedule_sha256, ..
        } = &mut input.schedule
        {
            *schedule_sha256 = op.envelope().source.schedule_sha256.clone();
        }
        assert!(matches!(
            arm(&pool, &op, &input).await.unwrap(),
            ArmResult::Inserted(_)
        ));
        assert_eq!(snapshot(&pool).await.operation, op);
        pool.close().await;
    }

    #[tokio::test]
    async fn corrupt_pending_inventory_cannot_hide_halts_or_overflow_behind_payloads() {
        for mode in ["hash", "terminal", "overflow", "two"] {
            let (_dir, pool) = database().await;
            let op = fixture(&pool, 1, true).await;
            arm(&pool, &op, &admission(NOW)).await.unwrap();
            // Explicit offline corruption fixture, never a production seam.
            sqlx::raw_sql("DROP TRIGGER native_operation_intents_immutable; DROP TRIGGER native_operation_intents_insert_guard; DROP INDEX native_operation_intents_unresolved").execute(&pool).await.unwrap();
            match mode {
                "hash" => {
                    sqlx::query("UPDATE native_operation_intents SET operation_sha256 = ?")
                        .bind("0".repeat(64))
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                "terminal" => {
                    let mut connection = pool.acquire().await.unwrap();
                    sqlx::raw_sql("PRAGMA ignore_check_constraints=ON; UPDATE native_operation_intents SET state='proven', revision=1").execute(&mut *connection).await.unwrap();
                }
                _ => {
                    let count = if mode == "overflow" { 33 } else { 2 };
                    let mut connection = pool.acquire().await.unwrap();
                    for _ in 1..count {
                        let mut e = op.envelope().clone();
                        e.operation_id = Uuid::new_v4().to_string();
                        insert(&mut connection, &StoredOperation::new(e).unwrap(), None)
                            .await
                            .unwrap();
                    }
                }
            }
            let result = pending_operations(&pool).await;
            if mode == "overflow" {
                assert!(matches!(result, Err(StoreError::PendingOverflow)));
            } else {
                assert!(result.is_err(), "{mode}");
            }
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn submitted_bytes_and_hash_survive_sql_reload_with_exact_source_association() {
        // Literal row submitted and persisted by the compiled prior SQL codec.
        // Provenance and the original file-backed database are in the re-export evidence.
        const PRIOR_BYTES: &[u8] = include_bytes!("../tests/fixtures/archival-operation-v1.json");
        const PRIOR_SHA: &str = "069aa87029b345baa1e05464b042ba3d973db904b1886f3053e177ffb7277643";
        // Preserve the same prior witness: prepare() generates random trace IDs.
        const PRIOR_WITNESS: &str = include_str!("../tests/fixtures/archival-witness-v1.json");
        let (dir, pool) = database().await;
        let op = StoredOperation::from_bytes(PRIOR_BYTES, PRIOR_SHA).unwrap();
        let facts = &op.envelope().source;
        let source = ScheduleSourceV1::from_bytes(facts.source_payload.as_bytes()).unwrap();
        let mut event = [1_u8; 16];
        event[15] = 100;
        sqlx::query("INSERT INTO function_runs (run_id, function_id, function_version, event_id, workspace_id) VALUES (?, ?, 1, ?, ?)")
            .bind(facts.run_id.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).bind(&source.identity.env_id).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO native_run_status (run_id, function_id, event_internal_id, status) VALUES (?, ?, ?, 'queued')")
            .bind(facts.run_id.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO native_outbox (id, account_id, workspace_id, dedupe_key, kind, payload, prepared_payload, prepared_sha256, outcome, completed_at)
            VALUES (1, ?, ?, 'prior-sql', 'schedule_run', ?, ?, ?, 'applied', '2027-01-15 08:00:00')")
            .bind(&source.identity.account_id).bind(&source.identity.env_id).bind(&facts.source_payload)
            .bind(PRIOR_WITNESS).bind(&facts.schedule_sha256).execute(&pool).await.unwrap();
        assert!(matches!(
            arm(&pool, &op, &admission(NOW)).await,
            Err(StoreError::InvalidProof)
        ));
        let mut connection = pool.acquire().await.unwrap();
        let original = insert(&mut connection, &op, None).await.unwrap();
        drop(connection);
        assert!(matches!(
            arm(&pool, &op, &admission(NOW)).await,
            Err(StoreError::InvalidProof)
        ));
        assert!(matches!(
            resolve_fresh_no_effects(
                &pool,
                &original,
                &FreshNoEffectsProof(proof(&original, NOW))
            )
            .await,
            Err(StoreError::InvalidProof)
        ));
        assert!(matches!(
            pending_operations(&pool).await,
            Err(StoreError::InvalidSnapshot)
        ));
        pool.close().await;
        let pool = open(&dir.path().join("operations.sqlite")).await;
        crate::migrations::migrate(&pool).await.unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let stored = load_snapshot(&mut connection, &op.envelope().operation_id)
            .await
            .unwrap()
            .unwrap();
        drop(connection);
        assert_eq!(stored, original);
        assert!(matches!(
            pending_operations(&pool).await,
            Err(StoreError::InvalidSnapshot)
        ));
        assert_eq!(stored.operation().as_bytes(), PRIOR_BYTES);
        assert_eq!(stored.operation().sha256(), PRIOR_SHA);
        let row = sqlx::query("SELECT kind, run_id, source_kind, source_reference, source_outbox_id, schedule_sha256, operation_payload, operation_sha256 FROM native_operation_intents")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<String, _>("kind"), "claim");
        assert_eq!(row.get::<Vec<u8>, _>("run_id"), [1; 16]);
        assert_eq!(row.get::<String, _>("source_kind"), "schedule");
        assert_eq!(row.get::<String, _>("source_reference"), "1");
        assert_eq!(row.get::<i64, _>("source_outbox_id"), 1);
        assert_eq!(
            row.get::<String, _>("schedule_sha256"),
            "a7cb1d4bea2a93c3baae72bcd7210420b3f3b8e5187ba7a2f8e44f21faebda6f"
        );
        assert_eq!(row.get::<Vec<u8>, _>("operation_payload"), PRIOR_BYTES);
        assert_eq!(row.get::<String, _>("operation_sha256"), PRIOR_SHA);

        // Canonical data alone is insufficient: the native fixed fixture has
        // no matching retained SQL source/witness and must not be admitted.
        let canonical_bytes: &[u8] =
            include_bytes!("../../native-step-state/tests/fixtures/operation-storage-v1.json");
        let canonical = StoredOperation::from_bytes(
            canonical_bytes,
            &format!("{:x}", sha2::Sha256::digest(canonical_bytes)),
        )
        .unwrap();
        let result = arm(&pool, &canonical, &admission(NOW - 1)).await;
        assert!(
            matches!(result, Err(StoreError::InvalidProof)),
            "{result:?}"
        );
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            load_snapshot(&mut connection, &op.envelope().operation_id)
                .await
                .unwrap(),
            Some(stored)
        );
        drop(connection);
        pool.close().await;

        // Retain SQL's large-BLOB round trip; native operation_codec owns the
        // encoded-envelope cap and opaque token syntax boundary.
        let (_dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        let mut large = op.envelope().clone();
        large.prestate = serde_json::to_string(&"x".repeat(2 * 1024 * 1024)).unwrap();
        let large = StoredOperation::new(large).unwrap();
        assert!(large.as_bytes().len() > 1024 * 1024);
        assert!(matches!(
            arm(&pool, &large, &admission(NOW)).await,
            Err(StoreError::InvalidProof)
        ));
        let mut connection = pool.acquire().await.unwrap();
        let archived = insert(&mut connection, &large, None).await.unwrap();
        assert_eq!(archived.operation, large);
        drop(connection);
        assert!(matches!(
            pending_operations(&pool).await,
            Err(StoreError::InvalidSnapshot)
        ));
        pool.close().await;
    }

    #[tokio::test]
    async fn cancellation_waiting_for_sql_lock_cannot_leave_a_permit_or_change_intent() {
        let (dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        let other = open(&dir.path().join("operations.sqlite")).await;
        let mut connection = pool.acquire().await.unwrap();
        let tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let input = admission(NOW);
        assert!(
            tokio::time::timeout(Duration::from_millis(40), arm(&other, &op, &input))
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        drop(connection);
        // SQLx queues cancellation rollback before this subsequent transaction.
        assert!(pending_operations(&other).await.unwrap().is_empty());
        assert!(matches!(
            arm(&other, &op, &input).await.unwrap(),
            ArmResult::Inserted(_)
        ));
        other.close().await;
        pool.close().await;
    }
    #[tokio::test]
    async fn reserved_adoption_is_rejected_by_sql_api_and_readiness_without_a_fake_outbox() {
        let (_dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        let manifest_id = Uuid::new_v4().to_string();
        let mut envelope = op.envelope().clone();
        envelope.source.authority = SourceAuthority::Adoption {
            manifest_id: manifest_id.clone(),
        };
        assert!(matches!(
            StoredOperation::new(envelope.clone()),
            Err(OperationError::UnsupportedSource)
        ));
        let bytes = serde_json::to_vec(&envelope).unwrap();
        let sha = digest(&bytes);
        let insert = "INSERT INTO native_operation_intents (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms)
            VALUES (?, 'claim', ?, 'adoption', ?, NULL, ?, ?, ?, ?)";
        assert!(
            sqlx::query(insert)
                .bind(&envelope.operation_id)
                .bind(envelope.source.run_id.as_slice())
                .bind(&manifest_id)
                .bind(&envelope.source.schedule_sha256)
                .bind(&bytes)
                .bind(&sha)
                .bind(envelope.send_deadline_ms)
                .execute(&pool)
                .await
                .is_err()
        );
        // Reproduce an experimental persisted adoption row, then restore the
        // exact real schema. Readiness must refuse DATA, not a missing trigger.
        let guard: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE name = 'native_operation_intents_insert_guard'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::raw_sql("DROP TRIGGER native_operation_intents_insert_guard")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(insert)
            .bind(&envelope.operation_id)
            .bind(envelope.source.run_id.as_slice())
            .bind(&manifest_id)
            .bind(&envelope.source.schedule_sha256)
            .bind(&bytes)
            .bind(&sha)
            .bind(envelope.send_deadline_ms)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(guard))
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            pending_operations(&pool).await,
            Err(StoreError::UnsupportedSource)
        ));
        let error = crate::migrations::migrate(&pool).await.unwrap_err();
        assert!(error.contains("UnsupportedSource"), "{error}");
        pool.close().await;
    }

    #[tokio::test]
    async fn source_payload_witness_and_active_status_are_checked_against_actual_sql() {
        for field in [
            "outbox",
            "witness",
            "pinned_source",
            "finish",
            "finalization",
            "status",
            "blocked",
        ] {
            let (_dir, pool) = database().await;
            let op = fixture(&pool, 1, true).await;
            let mut e = op.envelope().clone();
            match field {
                "outbox" => e.source.authority = SourceAuthority::Schedule { outbox_id: 999 },
                "witness" => e.source.schedule_sha256 = "0".repeat(64),
                "pinned_source" => {
                    let mut source =
                        ScheduleSourceV1::from_bytes(e.source.source_payload.as_bytes()).unwrap();
                    source.function.step_uri = "http://127.0.0.1:8888/changed".into();
                    e.source.source_payload =
                        String::from_utf8(source.to_bytes().unwrap()).unwrap();
                    e.source.source_sha256 = digest(e.source.source_payload.as_bytes());
                }
                "finish" => {
                    sqlx::query(
                        "INSERT INTO function_finishes (run_id,status) VALUES (?, 'Completed')",
                    )
                    .bind(e.source.run_id.as_slice())
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                "finalization" => {
                    sqlx::query(
                        "INSERT INTO native_finalizations (run_id,payload) VALUES (?, '{}')",
                    )
                    .bind(e.source.run_id.as_slice())
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                "status" => {
                    sqlx::query("UPDATE native_run_status SET status = 'completed'")
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                _ => {
                    sqlx::query("UPDATE native_run_status SET blocked_reason = 'native halt'")
                        .execute(&pool)
                        .await
                        .unwrap();
                }
            }
            let candidate = StoredOperation::new(e).unwrap();
            let result = arm(&pool, &candidate, &admission(NOW)).await;
            if ["outbox", "witness", "pinned_source"].contains(&field) {
                assert!(result.is_err(), "{field}");
            } else {
                assert!(matches!(result.unwrap(), ArmResult::Lost), "{field}");
            }
            assert!(all(&pool).await.is_empty());
            pool.close().await;
        }
    }
    #[tokio::test]
    async fn after_insert_terminal_transition_cannot_mint_acknowledgement_or_supersede() {
        let mut failures = Vec::new();
        for replacing in [false, true] {
            let (_dir, pool) = database().await;
            let op = fixture(&pool, 1, true).await;
            let old = if replacing {
                assert!(matches!(
                    arm(&pool, &op, &admission(NOW)).await.unwrap(),
                    ArmResult::Inserted(_)
                ));
                Some(snapshot(&pool).await)
            } else {
                None
            };
            // This is a legal terminal transition under the real schema, not a
            // corrupt row or an aborted INSERT. The insertion itself succeeds.
            sqlx::raw_sql("CREATE TRIGGER terminalize_operation AFTER INSERT ON native_operation_intents BEGIN UPDATE native_operation_intents SET state = 'proven', revision = 1, evidence = X'01' WHERE operation_id = NEW.operation_id; END")
                .execute(&pool).await.unwrap();
            let result = if let Some(old) = &old {
                let deadline = op.envelope().send_deadline_ms;
                let input = ReplacementInput::CarryEquivalent {
                    proof: UnchangedProof(proof(old, deadline)),
                    replacement: successor(&op),
                };
                replace_expired(&pool, old, &input, &admission(deadline)).await
            } else {
                arm(&pool, &op, &admission(NOW)).await
            };
            let rows = all(&pool).await;
            let rejected = matches!(result, Err(StoreError::InvalidSnapshot));
            let result_kind = match result {
                Ok(ArmResult::Inserted(_)) => "Inserted".to_string(),
                Ok(other) => format!("{other:?}"),
                Err(error) => format!("{error:?}"),
            };
            let observed: Vec<_> = rows
                .iter()
                .map(|row| (row.state(), row.revision()))
                .collect();
            if !rejected || rows != old.into_iter().collect::<Vec<_>>() {
                failures.push(format!("replacement={replacing}: expected InvalidSnapshot and full rollback, got {result_kind}, stored states/revisions={observed:?}"));
            }
            pool.close().await;
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[tokio::test]
    async fn ignored_sql_insert_cannot_mint_acknowledgement_or_supersede_an_obligation() {
        let (_dir, pool) = database().await;
        let op = fixture(&pool, 1, true).await;
        sqlx::raw_sql("CREATE TRIGGER ignore_operation_insert BEFORE INSERT ON native_operation_intents BEGIN SELECT RAISE(IGNORE); END").execute(&pool).await.unwrap();
        assert!(
            arm(&pool, &op, &admission(NOW)).await.is_err(),
            "successful SQL execution without an INSERT must not return a permit"
        );
        assert!(all(&pool).await.is_empty());
        sqlx::raw_sql("DROP TRIGGER ignore_operation_insert")
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            arm(&pool, &op, &admission(NOW)).await.unwrap(),
            ArmResult::Inserted(_)
        ));
        let old = snapshot(&pool).await;
        let deadline = op.envelope().send_deadline_ms;
        let input = ReplacementInput::CarryEquivalent {
            proof: UnchangedProof(proof(&old, deadline)),
            replacement: successor(&op),
        };
        sqlx::raw_sql("CREATE TRIGGER ignore_operation_insert BEFORE INSERT ON native_operation_intents BEGIN SELECT RAISE(IGNORE); END").execute(&pool).await.unwrap();
        assert!(
            replace_expired(&pool, &old, &input, &admission(deadline))
                .await
                .is_err()
        );
        assert_eq!(snapshot(&pool).await, old);
        assert_eq!(all(&pool).await.len(), 1);
        pool.close().await;
    }
}

#[path = "terminal_store.rs"]
pub(crate) mod terminal_store;
