//! Inactive, single-host queue ownership primitives. No scanner loop, HTTP
//! dispatch, adoption or service activation lives here. Ordinary-success
//! continuation owns its atomic acknowledgement and release.
//! Adapted selectively from the preserved native queue donor; expiry/fencing
//! and receipts follow r4 rather than the donor's client-clock lease protocol.
use crate::continuation::{ContinuationResultV1, ContinueMutationV2, OwnerLineageV1};
use crate::finalizing::{CleanupMutationV1, CleanupResultV1, TerminalReceiptBinding};
use crate::operation::{
    self, OperationError, OperationKind, SemanticFacts, SourceAuthority, SourceFacts,
    StorageEnvelopeV1, StoredOperation,
};
use crate::terminal::TerminalPayloadView;
use crate::terminal_effect::{TerminalMutationV1, TerminalResultV1};
use crate::{RunIdentity, enqueue::ulid_time, schedule::*};
use redis::FromRedisValue;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{future::Future, time::Duration};

const LUA: &str = concat!(
    include_str!("lua/owner_lineage.lua"),
    "\n",
    include_str!("lua/operation_snapshot.lua"),
    "\n",
    include_str!("lua/continuation.lua"),
    "\n",
    include_str!("lua/retry.lua"),
    "\n",
    include_str!("lua/terminal_intent.lua"),
    "\n",
    include_str!("lua/finalizing.lua"),
    "\n",
    include_str!("lua/queue_ownership.lua")
);
// Bound the complete terminal read in one read-only command. Separate client
// length checks would allow a field to grow between its check and retrieval.
const FINALIZING_TERMINAL_READ: &str = r"
if redis.call('TYPE',KEYS[1]).ok~='hash' then return {} end
local term_length=redis.call('HSTRLEN',KEYS[1],'term')
local digest_length=redis.call('HSTRLEN',KEYS[1],'term_sha')
local finish_length=redis.call('HSTRLEN',KEYS[1],'fin_at')
if term_length<1 or term_length>tonumber(ARGV[1]) or digest_length~=64 or finish_length<1 or finish_length>16 then return {} end
local finish=redis.call('HGET',KEYS[1],'fin_at')
if not finish:match('^[1-9]%d*$') then return {} end
return {redis.call('HGET',KEYS[1],'term'),redis.call('HGET',KEYS[1],'term_sha'),finish}
";
const FIELDS: [&str; 15] = [
    "v", "sched", "source", "run", "fn", "account", "env", "app", "phase", "cur", "epoch", "tok",
    "exp", "lease", "last_op",
];
const MAX: u64 = (1 << 53) - 1;
pub const SCAN_BATCH: usize = 32;
/// Most due items one gated scan examines before giving up until the next poll.
const MAX_GATED_INSPECTED: usize = 256;
const MAX_LEASED_FUNCTIONS: usize = 1024;
const MAX_LEASED_ITEMS: usize = 4096;

#[derive(Clone, Copy)]
pub enum ScanMode {
    Ready,
    Expired,
}

/// A leased queue item (Go: a member of a partition's in-progress index).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedItem {
    pub item_id: String,
    pub function_id: String,
    pub run_id: String,
}

/// Decides whether a due item may be leased now. `admits` runs once per due
/// item in queue order and may record that it let the item through (a throttle
/// consumes capacity), so the first admitted item must be the one claimed.
pub trait ClaimGate: Send {
    /// A gated scan pages through due items and stops at the first admitted.
    const GATED: bool = true;
    fn admits(
        &mut self,
        queue: &mut QueueClient,
        candidate: &QueueCandidate,
    ) -> impl Future<Output = Result<bool, ScheduleError>> + Send;
}

struct OpenGate;
impl ClaimGate for OpenGate {
    const GATED: bool = false;
    async fn admits(
        &mut self,
        _: &mut QueueClient,
        _: &QueueCandidate,
    ) -> Result<bool, ScheduleError> {
        Ok(true)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerState {
    pub phase: String,
    pub cur: String,
    pub epoch: u64,
    pub tok: String,
    pub exp: i64,
    pub lease: String,
}

/// A store snapshot, never authority to dispatch. Claim checks these source
/// bytes and the complete record again atomically before acquiring ownership.
#[derive(Clone)]
pub struct QueueCandidate {
    pub(crate) identity: RunIdentity,
    pub(crate) sched: String,
    pub(crate) source: String,
    pub(crate) state: OwnerState,
    pub(crate) raw: String,
    pub(crate) item_id: String,
    pub(crate) kind: String,
    pub(crate) scan_time_ms: i64,
    /// Attempt/group data copied from the exact item snapshot when a lease is
    /// confirmed. Kept separately because owner operations intentionally drop
    /// `raw`, which is only a pre-lease CAS witness and must never be reused.
    pub(crate) history_attempt: Option<i64>,
    pub(crate) history_group_id: Option<String>,
}
impl QueueCandidate {
    pub fn function_id(&self) -> &str {
        &self.identity.function_id
    }
    pub fn kind(&self) -> &str {
        &self.kind
    }
    pub fn item_id(&self) -> &str {
        &self.item_id
    }
    pub fn run_id(&self) -> &str {
        &self.identity.run_id
    }
    pub fn raw_item(&self) -> &str {
        &self.raw
    }
}

/// Carries a confirmed operation's tuple and source bytes. Even a matching
/// ALREADY receipt is historical evidence: use `authorize_http` immediately
/// before dispatch, alongside the SQL owner's independent admission checks.
#[derive(Clone)]
pub struct OwnerLease {
    pub(crate) candidate: QueueCandidate,
    pub(crate) state: OwnerState,
    pub(crate) source: ValidatedSource,
}
impl OwnerLease {
    pub fn state(&self) -> &OwnerState {
        &self.state
    }
    pub fn item_id(&self) -> &str {
        &self.candidate.item_id
    }
    /// Validated attempt/group facts from the exact leased queue snapshot.
    /// The raw item can include user event data, so it is not exposed here.
    pub fn history_item_fields(&self) -> Option<(i64, Option<String>)> {
        Some((
            self.candidate.history_attempt?,
            self.candidate.history_group_id.clone(),
        ))
    }
    pub fn run_id(&self) -> &str {
        &self.candidate.identity.run_id
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OperationResult {
    pub state: OwnerState,
    pub item_sha1: Option<String>,
    pub generation: Option<u64>,
    pub started_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<OwnerLineageV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<ContinuationResultV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<TerminalResultV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup: Option<CleanupResultV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finalizing_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueOutcome {
    Applied(OperationResult),
    Already(OperationResult),
    Stale,
    Busy,
    NoRecord,
    Foreign,
    NotDue,
    Conflict,
    Preflight,
    InvariantHalt,
    Blocked,
    NotSent,
    Deadline,
    Unknown { reason: UnknownReason },
}

/// Data validation only. This binds the retained schedule/source and its full
/// metadata identifier. SQL lifecycle/association admission remains service-owned.
#[derive(Clone)]
pub struct ValidatedSource {
    pub(crate) facts: SourceFacts,
    pub(crate) witness: String,
    pub(crate) identity: RunIdentity,
}
impl ValidatedSource {
    pub fn new(facts: SourceFacts, witness: &PreparedScheduleV1) -> Result<Self, OperationError> {
        match facts.authority {
            SourceAuthority::Adoption { .. } => return Err(OperationError::UnsupportedSource),
            SourceAuthority::Schedule { outbox_id } if outbox_id > 0 && outbox_id <= MAX as i64 => {
            }
            _ => return Err(OperationError::InvalidSource),
        }
        let source = ScheduleSource::from_bytes(facts.source_payload.as_bytes())
            .map_err(|_| OperationError::InvalidSource)?;
        if operation::digest(facts.source_payload.as_bytes()) != facts.source_sha256
            || operation::digest(
                &source
                    .to_bytes()
                    .map_err(|_| OperationError::InvalidSource)?,
            ) != witness.source_digest()
            || witness.source_digest() != facts.source_sha256
            || witness.digest() != facts.schedule_sha256
            || operation::run_bytes(&source.identity().run_id) != Some(facts.run_id)
            || witness.run_id() != source.identity().run_id
            || !witness.metadata().contains_key("id")
        {
            return Err(OperationError::InvalidSource);
        }
        Ok(Self {
            facts,
            witness: String::from_utf8(witness.as_bytes().to_vec())
                .map_err(|_| OperationError::InvalidSource)?,
            identity: source.identity().clone(),
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Mutation {
    expected: OwnerState,
    raw: String,
    item_id: String,
    item_kind: String,
    next_token: String,
    entropy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    continuation: Option<ContinueMutationV2>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry: Option<crate::retry::RetryMutationV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    terminal: Option<TerminalMutationV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    finalizing: Option<TerminalResultV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cleanup: Option<CleanupMutationV1>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Lineage {
    schedule_witness: String,
}

/// The only B wire identity is the exact complete StorageEnvelopeV1 vector.
/// Native construction and canonical reload grant no SQL send permit.
pub struct PreparedQueueOperation {
    operation: Mutation,
    candidate: QueueCandidate,
    source: ValidatedSource,
    stored: StoredOperation,
}
impl PreparedQueueOperation {
    fn draft(
        source: ValidatedSource,
        candidate: QueueCandidate,
        kind: OperationKind,
        deadline: i64,
    ) -> Result<Self, OperationError> {
        let a = &candidate.identity;
        let b = &source.identity;
        if a.run_id != b.run_id
            || a.function_id != b.function_id
            || a.account_id != b.account_id
            || a.env_id != b.env_id
            || a.app_id != b.app_id
            || candidate.sched != source.facts.schedule_sha256
            || candidate.source != source.facts.source_sha256
            || !(315_532_800_000..=4_102_444_800_000).contains(&deadline)
        {
            return Err(OperationError::InvalidSource);
        }
        let random = uuid::Uuid::new_v4().as_u128();
        let alphabet = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
        let entropy = (0..16)
            .map(|i| alphabet[((random >> (i * 5)) & 31) as usize] as char)
            .collect();
        let operation = Mutation {
            expected: candidate.state.clone(),
            raw: candidate.raw.clone(),
            item_id: candidate.item_id.clone(),
            item_kind: candidate.kind.clone(),
            next_token: uuid::Uuid::new_v4().to_string(),
            entropy,
            continuation: None,
            retry: None,
            terminal: None,
            finalizing: None,
            cleanup: None,
        };
        let semantic = SemanticFacts {
            expected_owner: kind
                .owner_bound()
                .then(|| serde_json::to_string(&operation.expected).expect("owner fields")),
            owner_expiry_ms: kind.owner_bound().then_some(operation.expected.exp),
            predecessor_lineage: serde_json::to_string(&Lineage {
                schedule_witness: source.witness.clone(),
            })
            .map_err(|_| OperationError::InvalidEnvelope)?,
            explicit_keys: keys(&candidate),
            mutation: serde_json::to_string(&operation)
                .map_err(|_| OperationError::InvalidEnvelope)?,
            saved_output: None,
            prepared_successor: None,
        };
        let stored = StoredOperation::new(StorageEnvelopeV1 {
            storage_version: 1,
            operation_id: uuid::Uuid::new_v4().to_string(),
            kind,
            source: source.facts.clone(),
            send_deadline_ms: deadline,
            prestate: "[]".into(),
            semantic,
        })?;
        Ok(Self {
            operation,
            candidate,
            source,
            stored,
        })
    }
    pub(crate) fn continue_draft(
        owner: &OwnerLease,
        continuation: ContinueMutationV2,
        output: String,
        successor: String,
    ) -> Result<Self, OperationError> {
        let mut draft = Self::draft(
            owner.source.clone(),
            owner.candidate.clone(),
            OperationKind::Continue,
            owner.state.exp,
        )?;
        let mut e = draft.stored.envelope().clone();
        crate::continuation::keys(
            &mut e.semantic.explicit_keys,
            &owner.candidate.identity.run_id,
            &owner.candidate.identity.function_id,
            &owner.candidate.identity.account_id,
            &owner.candidate.item_id,
            &owner.candidate.kind,
            &continuation.successor_id,
        );
        draft.operation.continuation = Some(continuation);
        e.semantic.mutation =
            serde_json::to_string(&draft.operation).map_err(|_| OperationError::InvalidEnvelope)?;
        e.semantic.saved_output = Some(output);
        e.semantic.prepared_successor = Some(successor);
        draft.stored = StoredOperation::new(e)?;
        Ok(draft)
    }
    /// Reload validates the native catalog as well as the frozen outer codec.
    /// It retains the input bytes; no new ID, deadline, token or entropy is made.
    pub fn from_bytes(bytes: &[u8], digest: &str) -> Result<Self, OperationError> {
        Self::from_stored(StoredOperation::from_bytes(bytes, digest)?)
    }
    pub(crate) fn from_stored(stored: StoredOperation) -> Result<Self, OperationError> {
        let e = stored.envelope();
        if !matches!(
            e.kind,
            OperationKind::Claim
                | OperationKind::Renew
                | OperationKind::Scavenge
                | OperationKind::MarkStarted
                | OperationKind::Continue
                | OperationKind::Retry
                | OperationKind::TerminalIntent
                | OperationKind::FinalizeCleanup
        ) || !(315_532_800_000..=4_102_444_800_000).contains(&e.send_deadline_ms)
            || (e.kind != OperationKind::Continue
                && (e.semantic.saved_output.is_some() || e.semantic.prepared_successor.is_some()))
        {
            return Err(OperationError::InvalidCatalog);
        }
        let lineage: Lineage = serde_json::from_str(&e.semantic.predecessor_lineage)
            .map_err(|_| OperationError::InvalidCatalog)?;
        let witness = PreparedScheduleV1::from_bytes(
            lineage.schedule_witness.as_bytes(),
            &e.source.schedule_sha256,
        )
        .map_err(|_| OperationError::InvalidSource)?;
        let source = ValidatedSource::new(e.source.clone(), &witness)?;
        let operation: Mutation = serde_json::from_str(&e.semantic.mutation)
            .map_err(|_| OperationError::InvalidCatalog)?;
        let snapshot: Vec<Value> =
            serde_json::from_str(&e.prestate).map_err(|_| OperationError::InvalidCatalog)?;
        let finalizing = operation.finalizing.is_some();
        let cleanup = e.kind == OperationKind::FinalizeCleanup;
        if finalizing {
            let owner = &operation.expected;
            let claimed = e.kind != OperationKind::Claim;
            if owner.epoch == 0
                || owner.epoch > MAX
                || owner.exp < 0
                || owner.exp > 4_102_444_800_000
                || claimed != (owner.exp > 0)
                || (owner.exp == 0 && (!owner.tok.is_empty() || !owner.lease.is_empty()))
                || (owner.exp > 0
                    && (!canonical_uuid(&owner.tok) || ulid_time(&owner.lease) != Some(owner.exp)))
            {
                return Err(OperationError::InvalidCatalog);
            }
            let item: Value =
                serde_json::from_str(&operation.raw).map_err(|_| OperationError::InvalidCatalog)?;
            let memberships = snapshot
                .get(7)
                .and_then(Value::as_array)
                .filter(|m| m.len() == 8)
                .ok_or(OperationError::InvalidCatalog)?;
            if claimed {
                if item.get("leaseID").and_then(Value::as_str) != Some(owner.lease.as_str())
                    || memberships[0] != false
                    || memberships[2].as_str() != Some(owner.exp.to_string().as_str())
                {
                    return Err(OperationError::InvalidCatalog);
                }
            } else if item.get("leaseID").is_some_and(|v| !v.is_null())
                || memberships[2] != false
                || memberships[0].as_str().is_none()
            {
                return Err(OperationError::InvalidCatalog);
            }
            if operation.expected.phase != "finalizing"
                || !matches!(
                    e.kind,
                    OperationKind::Claim
                        | OperationKind::Scavenge
                        | OperationKind::Renew
                        | OperationKind::FinalizeCleanup
                )
            {
                return Err(OperationError::InvalidCatalog);
            }
            let term = crate::finalizing::captured_terminal(
                &snapshot,
                &source.facts,
                &witness,
                operation.finalizing.as_ref().unwrap(),
            )?;
            if snapshot[0] != if cleanup { 5 } else { 4 }
                || snapshot
                    .get(1)
                    .and_then(Value::as_array)
                    .is_none_or(|v| v.len() != if cleanup { 37 } else { 13 })
            {
                return Err(OperationError::InvalidCatalog);
            }
            if cleanup {
                let m = operation
                    .cleanup
                    .as_ref()
                    .ok_or(OperationError::InvalidCatalog)?;
                let binding = TerminalReceiptBinding::from_bytes(m.binding.as_bytes(), &m.sha256)?;
                if m.v != 1 || operation.expected.exp == 0 || !binding.matches(&source.facts, &term)
                {
                    return Err(OperationError::InvalidCatalog);
                }
                if snapshot[11].as_array().is_none_or(|v| {
                    v.len() != 3
                        || v[1].as_array().is_none_or(|s| s.len() != 9)
                        || v[2].as_array().is_none_or(|s| s.len() != 19)
                }) {
                    return Err(OperationError::InvalidCatalog);
                }
            } else if operation.cleanup.is_some() {
                return Err(OperationError::InvalidCatalog);
            }
        } else if cleanup || operation.cleanup.is_some() || operation.expected.phase != "scheduled"
        {
            return Err(OperationError::InvalidCatalog);
        }
        let terminal = e.kind == OperationKind::TerminalIntent;
        if terminal {
            if operation.expected.phase != "scheduled" || operation.expected.exp == 0 {
                return Err(OperationError::InvalidCatalog);
            }
            let m = operation
                .terminal
                .as_ref()
                .ok_or(OperationError::InvalidCatalog)?;
            crate::terminal_effect::validate(m, &source.facts, &witness)?;
            if snapshot.len() != 12
                || snapshot[0] != 3
                || snapshot[11]
                    .as_array()
                    .is_none_or(|v| v.len() != 4 || v.iter().any(|x| x != &Value::Bool(false)))
            {
                return Err(OperationError::InvalidCatalog);
            }
        } else if operation.terminal.is_some() {
            return Err(OperationError::InvalidCatalog);
        }
        let retrying = e.kind == OperationKind::Retry;
        if retrying {
            let r = operation
                .retry
                .as_ref()
                .ok_or(OperationError::InvalidCatalog)?;
            if !crate::retry::validate_capture(&snapshot)
                || r.v != 1
                || r.prepared_at_ms >= e.send_deadline_ms
                || r.prepared_at_ms < operation.expected.exp.saturating_sub(30000)
            {
                return Err(OperationError::InvalidCatalog);
            }
            let reason = match r.reason.as_str() {
                "request" => crate::retry::RetryReason::Request,
                "step_error" => crate::retry::RetryReason::StepError,
                "infrastructure" => crate::retry::RetryReason::Infrastructure,
                _ => return Err(OperationError::InvalidCatalog),
            };
            let facts = crate::retry::RetryFacts {
                reason,
                requested_at_ms: r.requested_at_ms,
                negotiated_request_version: r.negotiated_rv,
            };
            let src = ScheduleSource::from_bytes(source.facts.source_payload.as_bytes())
                .map_err(|_| OperationError::InvalidSource)?;
            if crate::retry::build(&operation.raw, &src, facts, r.prepared_at_ms)? != *r {
                return Err(OperationError::InvalidCatalog);
            }
        } else if operation.retry.is_some() {
            return Err(OperationError::InvalidCatalog);
        }
        let continuing = e.kind == OperationKind::Continue;
        if continuing {
            if operation.expected.phase != "scheduled" {
                return Err(OperationError::InvalidCatalog);
            }
            if !crate::continuation::validate_capture(
                &snapshot,
                operation
                    .continuation
                    .as_ref()
                    .ok_or(OperationError::InvalidCatalog)?
                    .v,
            ) {
                return Err(OperationError::InvalidCatalog);
            }
            let metadata_id: Value = serde_json::from_str(
                witness
                    .metadata()
                    .get("id")
                    .ok_or(OperationError::InvalidSource)?,
            )
            .map_err(|_| OperationError::InvalidSource)?;
            let witness_facts: Value = serde_json::from_slice(witness.as_bytes())
                .map_err(|_| OperationError::InvalidSource)?;
            crate::continuation::validate(
                operation
                    .continuation
                    .as_ref()
                    .ok_or(OperationError::InvalidCatalog)?,
                e.semantic
                    .saved_output
                    .as_deref()
                    .ok_or(OperationError::InvalidCatalog)?,
                e.semantic
                    .prepared_successor
                    .as_deref()
                    .ok_or(OperationError::InvalidCatalog)?,
                &ScheduleSource::from_bytes(source.facts.source_payload.as_bytes())
                    .map_err(|_| OperationError::InvalidSource)?,
                metadata_id["key"]
                    .as_str()
                    .ok_or(OperationError::InvalidSource)?,
                witness_facts["generated"]["trace"]
                    .as_str()
                    .ok_or(OperationError::InvalidSource)?,
                &operation.raw,
            )?;
            if operation.continuation.as_ref().is_none_or(|c| {
                c.generated.prepared_at_ms >= e.send_deadline_ms
                    || c.generated.prepared_at_ms < operation.expected.exp.saturating_sub(30000)
            }) {
                return Err(OperationError::InvalidCatalog);
            }
        } else if operation.continuation.is_some() {
            return Err(OperationError::InvalidCatalog);
        }
        if snapshot.len()
            != if continuing || terminal || finalizing || retrying {
                12
            } else {
                11
            }
            || snapshot[0]
                != if finalizing {
                    if cleanup { 5 } else { 4 }
                } else if terminal {
                    3
                } else if retrying {
                    6
                } else if continuing {
                    if operation.continuation.as_ref().is_some_and(|c| c.v == 3) {
                        7
                    } else {
                        2
                    }
                } else {
                    1
                }
            || snapshot[4].as_str() != Some(operation.raw.as_str())
            || operation.raw.len() > 262144
            || !canonical_uuid(&operation.next_token)
            || operation.entropy.len() != 16
            || !operation
                .entropy
                .bytes()
                .all(|b| b"0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(&b))
            || !matches!(
                operation.item_kind.as_str(),
                "start" | "edge" | "edge-error"
            )
            || operation.expected.cur != operation.item_id
            || operation.item_id.is_empty()
            || operation.item_id.len() > 13
            || !operation
                .item_id
                .bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_lowercase())
        {
            return Err(OperationError::InvalidCatalog);
        }
        let candidate = QueueCandidate {
            identity: source.identity.clone(),
            sched: source.facts.schedule_sha256.clone(),
            source: source.facts.source_sha256.clone(),
            state: operation.expected.clone(),
            raw: operation.raw.clone(),
            item_id: operation.item_id.clone(),
            kind: operation.item_kind.clone(),
            scan_time_ms: 0,
            history_attempt: None,
            history_group_id: None,
        };
        let mut expected_keys = keys(&candidate);
        if let Some(c) = &operation.continuation {
            crate::continuation::keys(
                &mut expected_keys,
                &candidate.identity.run_id,
                &candidate.identity.function_id,
                &candidate.identity.account_id,
                &candidate.item_id,
                &candidate.kind,
                &c.successor_id,
            );
        }
        if retrying {
            crate::retry::keys(
                &mut expected_keys,
                &candidate.identity.run_id,
                &candidate.identity.function_id,
                &candidate.identity.account_id,
                &candidate.kind,
            );
        }
        if cleanup {
            let md: Value = serde_json::from_str(
                witness
                    .metadata()
                    .get("id")
                    .ok_or(OperationError::InvalidSource)?,
            )
            .map_err(|_| OperationError::InvalidSource)?;
            crate::finalizing::keys(
                &mut expected_keys,
                &candidate.identity.run_id,
                &candidate.identity.function_id,
                &candidate.identity.account_id,
                &candidate.item_id,
                &candidate.kind,
                md["key"].as_str().ok_or(OperationError::InvalidSource)?,
            );
        }
        if expected_keys != e.semantic.explicit_keys {
            return Err(OperationError::InvalidCatalog);
        }
        if e.kind.owner_bound() {
            let expected: OwnerState = serde_json::from_str(
                e.semantic
                    .expected_owner
                    .as_deref()
                    .ok_or(OperationError::InvalidCatalog)?,
            )
            .map_err(|_| OperationError::InvalidCatalog)?;
            if expected != operation.expected
                || e.semantic.owner_expiry_ms != Some(expected.exp)
                || e.send_deadline_ms > expected.exp
            {
                return Err(OperationError::InvalidCatalog);
            }
        } else if e.semantic.expected_owner.is_some() || e.semantic.owner_expiry_ms.is_some() {
            return Err(OperationError::InvalidCatalog);
        }
        Ok(Self {
            operation,
            candidate,
            source,
            stored,
        })
    }
    pub(crate) fn expected(&self) -> &OwnerState {
        &self.operation.expected
    }
    pub(crate) fn terminal_mutation(&self) -> Option<&TerminalMutationV1> {
        self.operation.terminal.as_ref()
    }
    pub(crate) fn cleanup_mutation(&self) -> Option<&CleanupMutationV1> {
        self.operation.cleanup.as_ref()
    }
    pub(crate) fn finalizing_mutation(&self) -> Option<&TerminalResultV1> {
        self.operation.finalizing.as_ref()
    }
    pub fn continuation_kind(&self) -> Option<crate::error_continuation::ContinuationKind> {
        use crate::error_continuation::ContinuationKind;
        self.operation.continuation.as_ref().map(|c| match c.v {
            2 => ContinuationKind::OrdinarySuccess,
            3 => ContinuationKind::ErrorCheckpoint,
            4 => ContinuationKind::ParallelPlan,
            _ => unreachable!("validated continuation version"),
        })
    }
    pub(crate) fn continue_mutation(&self) -> Option<&ContinueMutationV2> {
        self.operation.continuation.as_ref()
    }
    pub fn id(&self) -> &str {
        &self.stored.envelope().operation_id
    }
    pub fn digest(&self) -> &str {
        self.stored.sha256()
    }
    pub fn as_bytes(&self) -> &[u8] {
        self.stored.as_bytes()
    }
    pub fn stored(&self) -> &StoredOperation {
        &self.stored
    }
    pub(crate) fn keys(&self) -> &[String] {
        &self.stored.envelope().semantic.explicit_keys
    }

    /// An operation result can be inspected after lease loss, but cannot mint
    /// fresh authority. Returned tuple must pass `authorize_http` for dispatch.
    pub fn owner(&self, outcome: &QueueOutcome) -> Option<OwnerLease> {
        let result = match outcome {
            QueueOutcome::Applied(r) | QueueOutcome::Already(r) => r,
            _ => return None,
        };
        if !matches!(
            self.stored.envelope().kind.as_str(),
            "claim" | "renew" | "mark_started"
        ) || self.operation.finalizing.is_some()
            || !valid_result(result, self)
            || result.state.tok.is_empty()
        {
            return None;
        }
        let mut candidate = self.candidate.clone();
        if candidate.history_attempt.is_none() {
            let item: crate::queue_item::QueueItem =
                serde_json::from_str(candidate.raw_item()).ok()?;
            if item.id != candidate.item_id || item.data.attempt < 0 {
                return None;
            }
            candidate.history_attempt = Some(item.data.attempt);
            candidate.history_group_id = uuid::Uuid::parse_str(&item.data.group_id)
                .ok()
                .map(|group| group.to_string());
        }
        candidate.state = result.state.clone();
        // Future owner operations verify the actual current item's tuple in Lua;
        // they do not reuse a pre-lease raw-item CAS from discovery.
        candidate.raw.clear();
        Some(OwnerLease {
            candidate,
            state: result.state.clone(),
            source: self.source.clone(),
        })
    }
}

fn keys(c: &QueueCandidate) -> Vec<String> {
    let id = &c.identity;
    vec![
        format!("{{estate:{}}}:native:run:{}", id.run_id, id.run_id),
        "{queue}:queue:item".into(),
        "{queue}:partition:item".into(),
        format!("{{queue}}:queue:sorted:{}", id.function_id),
        "{queue}:concurrency:sorted".into(),
        format!("{{queue}}:scavenger:{}:sorted", id.function_id),
        "{queue}:partition:sorted".into(),
        "{queue}:accounts:sorted".into(),
        format!("{{queue}}:accounts:{}:partition:sorted", id.account_id),
        format!("{{queue}}:idx:run:{}", id.run_id),
        format!(
            "{{queue}}:queue:status:{}:{}",
            id.function_id,
            if c.kind == "start" {
                "start"
            } else {
                "in-progress"
            }
        ),
        format!("{{queue}}:queue:item:peek:{}", c.item_id),
        format!("{{estate:{}}}:metadata:{}", id.run_id, id.run_id),
    ]
}

/// Linked native replacement facts, without SQL revision or send authority.
pub struct PreparedReplacement {
    operation: PreparedQueueOperation,
    predecessor: StoredOperation,
    observed_at_ms: i64,
}
impl PreparedReplacement {
    pub fn operation(&self) -> &PreparedQueueOperation {
        &self.operation
    }
    pub fn predecessor(&self) -> &StoredOperation {
        &self.predecessor
    }
    pub fn observed_at_ms(&self) -> i64 {
        self.observed_at_ms
    }
}

/// Preparation refusal only; never a durable SQL no-effects attestation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreparationRejection {
    Stale,
    Busy,
    NoRecord,
    Foreign,
    NotDue,
    Conflict,
    Preflight,
    InvariantHalt,
    Deadline,
}
#[derive(Debug)]
pub enum PrepareError {
    Codec(OperationError),
    Transport,
    Invalid,
    Rejected(PreparationRejection),
}

/// Uses Package A's authenticated standalone topology admission and total
/// deadlines. No reconnection or mutation replay is performed implicitly.
pub struct QueueClient {
    connection: Option<redis::aio::MultiplexedConnection>,
}
impl QueueClient {
    pub async fn connect(config: &ScheduleStoreConfig) -> Result<Self, ScheduleError> {
        Ok(Self {
            connection: Some(
                ScheduleClient::connect(config)
                    .await?
                    .into_connection()
                    .ok_or(ScheduleError::Transport)?,
            ),
        })
    }
    async fn read<T: FromRedisValue>(&mut self, command: &redis::Cmd) -> Result<T, ScheduleError> {
        let mut connection = self.connection.take().ok_or(ScheduleError::Transport)?;
        match tokio::time::timeout(Duration::from_secs(1), command.query_async(&mut connection))
            .await
        {
            Ok(Ok(value)) => {
                self.connection = Some(connection);
                Ok(value)
            }
            _ => Err(ScheduleError::Transport),
        }
    }
    pub async fn server_time_ms(&mut self) -> Result<i64, ScheduleError> {
        let (s, us): (i64, i64) = self.read(&redis::cmd("TIME")).await?;
        s.checked_mul(1000)
            .and_then(|s| s.checked_add(us / 1000))
            .ok_or(ScheduleError::Transport)
    }
    /// Bounded pointer discovery followed by at most 32 item snapshots in total.
    /// Foreign/no-record items remain untouched, including expired leases.
    pub async fn scan(&mut self, mode: ScanMode) -> Result<Vec<QueueCandidate>, ScheduleError> {
        self.scan_phase(mode, "scheduled", &mut OpenGate).await
    }
    /// Like `scan`, but returns only the first due item the gate admits. Go
    /// leases an item only when its function, key and throttle constraints
    /// have capacity (queue `Lease` -> constraint checks); an item that does
    /// not stays queued and a later scan asks again. Pages through the due
    /// items of a function instead of stopping at the first `SCAN_BATCH`, so a
    /// blocked function cannot hide its admitted items or other functions.
    pub async fn scan_gated<G: ClaimGate>(
        &mut self,
        mode: ScanMode,
        gate: &mut G,
    ) -> Result<Option<QueueCandidate>, ScheduleError> {
        Ok(self.scan_phase(mode, "scheduled", gate).await?.pop())
    }
    /// Every item that currently holds a lease, with its function and run.
    /// Go: the in-progress (concurrency) index of each partition.
    pub async fn leased_items(&mut self) -> Result<Vec<LeasedItem>, ScheduleError> {
        let functions: Vec<String> = self
            .read(
                redis::cmd("ZRANGE")
                    .arg("{queue}:concurrency:sorted")
                    .arg(0)
                    .arg(MAX_LEASED_FUNCTIONS as i64 - 1),
            )
            .await?;
        let mut leased = Vec::new();
        for function in functions {
            if !canonical_uuid(&function) {
                continue;
            }
            let items: Vec<String> = self
                .read(
                    redis::cmd("ZRANGE")
                        .arg(format!("{{queue}}:scavenger:{function}:sorted"))
                        .arg(0)
                        .arg(MAX_LEASED_ITEMS as i64 - 1),
                )
                .await?;
            for item in items {
                let raw: Option<String> = self
                    .read(redis::cmd("HGET").arg("{queue}:queue:item").arg(&item))
                    .await?;
                let run = raw
                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                    .and_then(|value| {
                        value
                            .pointer("/data/identifier/runID")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    });
                if let Some(run_id) = run {
                    leased.push(LeasedItem {
                        item_id: item,
                        function_id: function.clone(),
                        run_id,
                    });
                }
            }
        }
        Ok(leased)
    }
    async fn scan_phase<G: ClaimGate>(
        &mut self,
        mode: ScanMode,
        phase: &str,
        gate: &mut G,
    ) -> Result<Vec<QueueCandidate>, ScheduleError> {
        let now = self.server_time_ms().await?;
        let pointer = match mode {
            ScanMode::Ready => "{queue}:partition:sorted",
            ScanMode::Expired => "{queue}:concurrency:sorted",
        };
        let until = match mode {
            ScanMode::Ready => now as f64 / 1000.0,
            ScanMode::Expired => now as f64,
        };
        let mut candidates = Vec::new();
        let mut inspected = 0;
        // Page through the due partitions: ones with nothing admissible keep an
        // old score, and must not hide the partitions behind them.
        let mut partition_offset = 0;
        'partitions: loop {
            let partitions: Vec<String> = self
                .read(
                    redis::cmd("ZRANGEBYSCORE")
                        .arg(pointer)
                        .arg("-inf")
                        .arg(until)
                        .arg("LIMIT")
                        .arg(partition_offset)
                        .arg(SCAN_BATCH),
                )
                .await?;
            let page_partitions = partitions.len();
            for function in partitions {
                if !canonical_uuid(&function) {
                    continue;
                }
                let index = match mode {
                    ScanMode::Ready => format!("{{queue}}:queue:sorted:{function}"),
                    ScanMode::Expired => format!("{{queue}}:scavenger:{function}:sorted"),
                };
                let mut offset = 0;
                loop {
                    let page = if G::GATED {
                        SCAN_BATCH
                    } else {
                        SCAN_BATCH - inspected
                    };
                    let items: Vec<String> = self
                        .read(
                            redis::cmd("ZRANGEBYSCORE")
                                .arg(&index)
                                .arg("-inf")
                                .arg(now)
                                .arg("LIMIT")
                                .arg(offset)
                                .arg(page),
                        )
                        .await?;
                    let fetched = items.len();
                    for item_id in items {
                        inspected += 1;
                        let length: usize = self
                            .read(
                                redis::cmd("HSTRLEN")
                                    .arg("{queue}:queue:item")
                                    .arg(&item_id),
                            )
                            .await?;
                        if length > 262144 {
                            return Err(ScheduleError::InvalidWitness);
                        }
                        let raw: Option<String> = self
                            .read(redis::cmd("HGET").arg("{queue}:queue:item").arg(&item_id))
                            .await?;
                        if let Some(raw) = raw {
                            if raw.len() > 262144 {
                                return Err(ScheduleError::InvalidWitness);
                            }
                            // First decode identifies the explicit native key; a subsequent
                            // mutation rechecks identity, native tuple and exact source CAS.
                            let value: Value = serde_json::from_str(&raw)
                                .map_err(|_| ScheduleError::InvalidWitness)?;
                            let Some(run) = value
                                .pointer("/data/identifier/runID")
                                .and_then(Value::as_str)
                                .filter(|s| ulid_time(s).is_some())
                            else {
                                continue;
                            };
                            let record: Vec<Option<String>> = self
                                .read(
                                    redis::cmd("HMGET")
                                        .arg(format!("{{estate:{run}}}:native:run:{run}"))
                                        .arg(&FIELDS),
                                )
                                .await?;
                            if record[0].is_none() {
                                continue;
                            }
                            // An item other than `cur` keeps its own lease (see
                            // item_state in operation_snapshot.lua).
                            let slot: Option<String> =
                                if record[9].as_deref() == Some(item_id.as_str()) {
                                    None
                                } else {
                                    self.read(
                                        redis::cmd("HGET")
                                            .arg(format!("{{estate:{run}}}:native:run:{run}"))
                                            .arg(format!("o:{item_id}")),
                                    )
                                    .await?
                                };
                            if let Some(candidate) =
                                decode_candidate(&item_id, &function, raw, &record, slot, now)?
                                && candidate.state.phase == phase
                            {
                                if !G::GATED {
                                    candidates.push(candidate);
                                } else if gate.admits(self, &candidate).await? {
                                    candidates.push(candidate);
                                    return Ok(candidates);
                                }
                            }
                        }
                    }
                    offset += fetched;
                    if !G::GATED || fetched < page || inspected >= MAX_GATED_INSPECTED {
                        break;
                    }
                }
                if inspected >= SCAN_BATCH && !G::GATED {
                    break 'partitions;
                }
                if inspected >= MAX_GATED_INSPECTED {
                    break 'partitions;
                }
            }
            partition_offset += page_partitions;
            if page_partitions < SCAN_BATCH || partition_offset >= MAX_LEASED_FUNCTIONS {
                break;
            }
        }
        Ok(candidates)
    }

    async fn prepare_operation(
        &mut self,
        source: &ValidatedSource,
        candidate: QueueCandidate,
        kind: OperationKind,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        if candidate.state.phase != "scheduled" {
            return Err(PrepareError::Rejected(PreparationRejection::Preflight));
        }
        let deadline = if kind.owner_bound() {
            candidate.state.exp
        } else {
            candidate
                .scan_time_ms
                .checked_add(30_000)
                .ok_or(PrepareError::Invalid)?
        };
        let draft = PreparedQueueOperation::draft(source.clone(), candidate, kind, deadline)
            .map_err(PrepareError::Codec)?;
        self.capture_prepared(draft).await
    }
    pub(crate) async fn capture_prepared(
        &mut self,
        mut draft: PreparedQueueOperation,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        let deadline = draft.stored.envelope().send_deadline_ms;
        let reply: Vec<String> = self
            .read(
                redis::cmd("EVAL_RO")
                    .arg(LUA)
                    .arg(draft.keys().len())
                    .arg(draft.keys())
                    .arg(draft.as_bytes())
                    .arg(draft.digest())
                    .arg("prepare"),
            )
            .await
            .map_err(|_| PrepareError::Transport)?;
        match reply.as_slice() {
            [code, prestate, time] if code == "PREPARED" => {
                let now = time.parse::<i64>().map_err(|_| PrepareError::Invalid)?;
                if now >= deadline {
                    return Err(PrepareError::Rejected(PreparationRejection::Deadline));
                }
                let snapshot: Vec<Value> =
                    serde_json::from_str(prestate).map_err(|_| PrepareError::Invalid)?;
                draft.operation.raw = snapshot
                    .get(4)
                    .and_then(Value::as_str)
                    .ok_or(PrepareError::Invalid)?
                    .to_owned();
                let mut e = draft.stored.envelope().clone();
                e.prestate = prestate.clone();
                e.semantic.mutation =
                    serde_json::to_string(&draft.operation).map_err(|_| PrepareError::Invalid)?;
                PreparedQueueOperation::from_stored(
                    StoredOperation::new(e).map_err(PrepareError::Codec)?,
                )
                .map_err(PrepareError::Codec)
            }
            [code] => Err(PrepareError::Rejected(match code.as_str() {
                "STALE" => PreparationRejection::Stale,
                "BUSY" => PreparationRejection::Busy,
                "NO_RECORD" => PreparationRejection::NoRecord,
                "FOREIGN" => PreparationRejection::Foreign,
                "NOT_DUE" => PreparationRejection::NotDue,
                "CONFLICT" => PreparationRejection::Conflict,
                "PREFLIGHT" => PreparationRejection::Preflight,
                "INVARIANT" => PreparationRejection::InvariantHalt,
                "DEADLINE" => PreparationRejection::Deadline,
                _ => return Err(PrepareError::Invalid),
            })),
            _ => Err(PrepareError::Invalid),
        }
    }
    /// Pins terminal DATA under the actual owner. No SQL receipt or finish is written.
    /// Pin a same-item Retry as DATA; caller still needs independent send authority.
    pub async fn prepare_retry(
        &mut self,
        owner: &OwnerLease,
        facts: crate::retry::RetryFacts,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        if owner.state.phase != "scheduled" {
            return Err(PrepareError::Invalid);
        }
        let mut draft = PreparedQueueOperation::draft(
            owner.source.clone(),
            owner.candidate.clone(),
            OperationKind::Retry,
            owner.state.exp,
        )
        .map_err(PrepareError::Codec)?;
        let mut e = draft.stored.envelope().clone();
        crate::retry::keys(
            &mut e.semantic.explicit_keys,
            &owner.candidate.identity.run_id,
            &owner.candidate.identity.function_id,
            &owner.candidate.identity.account_id,
            &owner.candidate.kind,
        );
        draft.stored = StoredOperation::new(e).map_err(PrepareError::Codec)?;
        let reply: Vec<String> = self
            .read(
                redis::cmd("EVAL_RO")
                    .arg(LUA)
                    .arg(draft.keys().len())
                    .arg(draft.keys())
                    .arg(draft.as_bytes())
                    .arg(draft.digest())
                    .arg("prepare"),
            )
            .await
            .map_err(|_| PrepareError::Transport)?;
        let [code, prestate, time] = reply.as_slice() else {
            return Err(PrepareError::Invalid);
        };
        if code != "PREPARED" {
            return Err(PrepareError::Invalid);
        }
        let now = time.parse::<i64>().map_err(|_| PrepareError::Invalid)?;
        if now >= owner.state.exp {
            return Err(PrepareError::Rejected(PreparationRejection::Deadline));
        }
        let capture: Vec<Value> =
            serde_json::from_str(prestate).map_err(|_| PrepareError::Invalid)?;
        if !crate::retry::validate_capture(&capture) {
            return Err(PrepareError::Rejected(PreparationRejection::Preflight));
        }
        draft.operation.raw = capture
            .get(4)
            .and_then(Value::as_str)
            .ok_or(PrepareError::Invalid)?
            .to_owned();
        let source = ScheduleSource::from_bytes(owner.source.facts.source_payload.as_bytes())
            .map_err(|_| PrepareError::Invalid)?;
        draft.operation.retry = Some(
            crate::retry::build(&draft.operation.raw, &source, facts, now)
                .map_err(PrepareError::Codec)?,
        );
        let mut e = draft.stored.envelope().clone();
        e.prestate = prestate.clone();
        e.semantic.mutation =
            serde_json::to_string(&draft.operation).map_err(|_| PrepareError::Invalid)?;
        PreparedQueueOperation::from_stored(StoredOperation::new(e).map_err(PrepareError::Codec)?)
            .map_err(PrepareError::Codec)
    }

    pub async fn prepare_terminal(
        &mut self,
        owner: &OwnerLease,
        payload: &crate::terminal::TerminalPayload,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        if owner.state.phase != "scheduled" {
            return Err(PrepareError::Invalid);
        }
        let mut draft = PreparedQueueOperation::draft(
            owner.source.clone(),
            owner.candidate.clone(),
            OperationKind::TerminalIntent,
            owner.state.exp,
        )
        .map_err(PrepareError::Codec)?;
        let m = TerminalMutationV1 {
            v: 1,
            payload: String::from_utf8(payload.as_bytes().to_vec())
                .map_err(|_| PrepareError::Invalid)?,
            sha256: payload.digest().into(),
            finished_at_ms: payload.payload().finished_at_ms,
        };
        let witness = PreparedScheduleV1::from_bytes(
            owner.source.witness.as_bytes(),
            &owner.source.facts.schedule_sha256,
        )
        .map_err(|_| PrepareError::Invalid)?;
        crate::terminal_effect::validate(&m, &owner.source.facts, &witness)
            .map_err(PrepareError::Codec)?;
        draft.operation.terminal = Some(m);
        let mut e = draft.stored.envelope().clone();
        e.semantic.mutation =
            serde_json::to_string(&draft.operation).map_err(|_| PrepareError::Invalid)?;
        draft.stored = StoredOperation::new(e).map_err(PrepareError::Codec)?;
        self.capture_prepared(draft).await
    }

    /// Pins an already-validated compact V2 terminal DATA view under the actual owner.
    /// Lua read-only admission captures the same terminal prestate used by V1;
    /// the stored mutation retains the exact nested V2 receipt bytes.
    pub async fn prepare_terminal_v2(
        &mut self,
        owner: &OwnerLease,
        payload: &TerminalPayloadView,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        if owner.state.phase != "scheduled" || payload.version() != 2 {
            return Err(PrepareError::Invalid);
        }
        let mut draft = PreparedQueueOperation::draft(
            owner.source.clone(),
            owner.candidate.clone(),
            OperationKind::TerminalIntent,
            owner.state.exp,
        )
        .map_err(PrepareError::Codec)?;
        let mutation = TerminalMutationV1 {
            v: 1,
            payload: String::from_utf8(payload.as_bytes().to_vec())
                .map_err(|_| PrepareError::Invalid)?,
            sha256: payload.digest().into(),
            finished_at_ms: payload.finished_at_ms(),
        };
        let witness = PreparedScheduleV1::from_bytes(
            owner.source.witness.as_bytes(),
            &owner.source.facts.schedule_sha256,
        )
        .map_err(|_| PrepareError::Invalid)?;
        let validated = crate::terminal_effect::validate(&mutation, &owner.source.facts, &witness)
            .map_err(PrepareError::Codec)?;
        if validated.version() != 2
            || validated.as_bytes() != payload.as_bytes()
            || validated.digest() != payload.digest()
        {
            return Err(PrepareError::Invalid);
        }
        draft.operation.terminal = Some(mutation);
        let mut envelope = draft.stored.envelope().clone();
        envelope.semantic.mutation =
            serde_json::to_string(&draft.operation).map_err(|_| PrepareError::Invalid)?;
        draft.stored = StoredOperation::new(envelope).map_err(PrepareError::Codec)?;
        self.capture_prepared(draft).await
    }

    pub async fn prepare_claim(
        &mut self,
        source: &ValidatedSource,
        candidate: QueueCandidate,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        self.prepare_operation(source, candidate, OperationKind::Claim)
            .await
    }
    pub async fn prepare_scavenge(
        &mut self,
        source: &ValidatedSource,
        candidate: QueueCandidate,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        self.prepare_operation(source, candidate, OperationKind::Scavenge)
            .await
    }
    pub async fn prepare_renew(
        &mut self,
        owner: &OwnerLease,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        self.prepare_operation(&owner.source, owner.candidate.clone(), OperationKind::Renew)
            .await
    }
    pub async fn prepare_mark_started(
        &mut self,
        owner: &OwnerLease,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        self.prepare_operation(
            &owner.source,
            owner.candidate.clone(),
            OperationKind::MarkStarted,
        )
        .await
    }

    async fn refresh_unchanged(
        &mut self,
        old: &PreparedQueueOperation,
        proof: &crate::operation_inspect::UnchangedProof,
    ) -> Result<i64, PrepareError> {
        if !proof.matches(old) {
            return Err(PrepareError::Invalid);
        }
        let reply: Vec<String> = self
            .read(
                redis::cmd("EVAL_RO")
                    .arg(crate::operation_inspect::LUA)
                    .arg(old.keys().len())
                    .arg(old.keys())
                    .arg(old.as_bytes())
                    .arg(old.digest())
                    .arg("inspect"),
            )
            .await
            .map_err(|_| PrepareError::Transport)?;
        match crate::operation_inspect::parse_reply(old, &reply)
            .map_err(|_| PrepareError::Invalid)?
        {
            crate::operation_inspect::OperationInspection::UnchangedExpired(p) => {
                Ok(p.observed_at_ms())
            }
            _ => Err(PrepareError::Invalid),
        }
    }
    /// Explicit replacement, never an in-place deadline refresh. A later SQL CAS
    /// must atomically supersede the original row and arm this distinct operation.
    pub async fn prepare_carry(
        &mut self,
        old: &PreparedQueueOperation,
        proof: crate::operation_inspect::UnchangedProof,
    ) -> Result<PreparedReplacement, PrepareError> {
        if !matches!(
            old.stored.envelope().kind,
            OperationKind::Claim | OperationKind::Scavenge
        ) {
            return Err(PrepareError::Invalid);
        }
        let at = self.refresh_unchanged(old, &proof).await?;
        let mut e = old.stored.envelope().clone();
        e.operation_id = uuid::Uuid::new_v4().to_string();
        e.send_deadline_ms = at.checked_add(30_000).ok_or(PrepareError::Invalid)?;
        let operation = PreparedQueueOperation::from_stored(
            StoredOperation::new(e).map_err(PrepareError::Codec)?,
        )
        .map_err(PrepareError::Codec)?;
        Ok(PreparedReplacement {
            operation,
            predecessor: old.stored.clone(),
            observed_at_ms: at,
        })
    }
    /// Retires only this exact expired owner through an actually eligible
    /// scavenger observation for the same item/source, preserving saved facts.
    pub async fn prepare_retirement(
        &mut self,
        old: &PreparedQueueOperation,
        proof: crate::operation_inspect::UnchangedProof,
    ) -> Result<PreparedReplacement, PrepareError> {
        if !matches!(
            old.stored.envelope().kind,
            OperationKind::Renew
                | OperationKind::MarkStarted
                | OperationKind::Continue
                | OperationKind::Retry
        ) {
            return Err(PrepareError::Invalid);
        }
        let at = self.refresh_unchanged(old, &proof).await?;
        if at < old.operation.expected.exp {
            return Err(PrepareError::Invalid);
        }
        let mut candidate = old.candidate.clone();
        candidate.scan_time_ms = at;
        candidate.raw = old.operation.raw.clone();
        let operation = self.prepare_scavenge(&old.source, candidate).await?;
        let mut old_capture: Vec<Value> = serde_json::from_str(&old.stored.envelope().prestate)
            .map_err(|_| PrepareError::Invalid)?;
        if matches!(
            old.stored.envelope().kind,
            OperationKind::Continue | OperationKind::Retry
        ) {
            old_capture.truncate(11);
            old_capture[0] = Value::from(1);
            old_capture[1]
                .as_array_mut()
                .ok_or(PrepareError::Invalid)?
                .truncate(13);
        }
        let retirement_capture: Vec<Value> =
            serde_json::from_str(&operation.stored.envelope().prestate)
                .map_err(|_| PrepareError::Invalid)?;
        if retirement_capture != old_capture
            || operation.stored.envelope().source != old.stored.envelope().source
            || operation.operation.item_id != old.operation.item_id
        {
            return Err(PrepareError::Invalid);
        }
        Ok(PreparedReplacement {
            operation,
            predecessor: old.stored.clone(),
            observed_at_ms: at,
        })
    }

    pub async fn apply(
        &mut self,
        request: &PreparedQueueOperation,
        policy: &mut impl BlockingPolicy,
    ) -> QueueOutcome {
        if !matches!(
            policy
                .is_blocked(&request.keys()[0], &request.keys()[1])
                .await,
            Ok(false)
        ) {
            return QueueOutcome::Blocked;
        }
        let Some(mut connection) = self.connection.take() else {
            return QueueOutcome::NotSent;
        };
        let command = redis::cmd("EVAL")
            .arg(LUA)
            .arg(request.keys().len())
            .arg(request.keys())
            .arg(request.as_bytes())
            .arg(request.digest())
            .arg("apply")
            .to_owned();
        let reply = tokio::time::timeout(
            Duration::from_secs(1),
            command.query_async::<Vec<String>>(&mut connection),
        )
        .await;
        let outcome = match reply {
            Ok(Ok(reply)) => {
                self.connection = Some(connection);
                parse_reply(&reply, request)
            }
            Ok(Err(e)) => QueueOutcome::Unknown {
                reason: if e.is_io_error() || e.is_timeout() {
                    UnknownReason::Transport
                } else {
                    UnknownReason::ScriptError
                },
            },
            Err(_) => QueueOutcome::Unknown {
                reason: UnknownReason::Transport,
            },
        };
        let reason = match outcome {
            QueueOutcome::Unknown { reason }
                if matches!(
                    request.stored.envelope().kind,
                    OperationKind::TerminalIntent | OperationKind::FinalizeCleanup
                ) || request.operation.finalizing.is_some() =>
            {
                Some(reason)
            }
            QueueOutcome::InvariantHalt => Some(UnknownReason::InvariantMismatch),
            QueueOutcome::Applied(ref result) | QueueOutcome::Already(ref result)
                if result
                    .continuation
                    .as_ref()
                    .is_some_and(|c| c.successor == "not_applied") =>
            {
                Some(UnknownReason::InvariantMismatch)
            }
            QueueOutcome::Unknown {
                reason: reason @ (UnknownReason::ScriptError | UnknownReason::InvalidReply),
            } => Some(reason),
            _ => None,
        };
        if let Some(reason) = reason
            && policy
                .block(&request.keys()[0], &request.keys()[1], reason)
                .await
                .is_err()
        {
            return QueueOutcome::Unknown {
                reason: UnknownReason::BlockingPolicy,
            };
        }
        outcome
    }

    /// Read-only server-time authorization of the full current tuple, with a
    /// five-second dispatch margin. SQL status/adoption checks remain required.
    pub async fn authorize_http(
        &mut self,
        owner: &OwnerLease,
        policy: &mut impl BlockingPolicy,
    ) -> Result<bool, ScheduleError> {
        let request = PreparedQueueOperation::draft(
            owner.source.clone(),
            owner.candidate.clone(),
            OperationKind::Renew,
            owner.state.exp,
        )
        .map_err(|_| ScheduleError::InvalidWitness)?;
        if !matches!(
            policy
                .is_blocked(&request.keys()[0], &request.keys()[1])
                .await,
            Ok(false)
        ) {
            return Ok(false);
        }
        let reply: Vec<String> = self
            .read(
                redis::cmd("EVAL_RO")
                    .arg(LUA)
                    .arg(request.keys().len())
                    .arg(request.keys())
                    .arg(request.as_bytes())
                    .arg(request.digest())
                    .arg("authorize"),
            )
            .await?;
        match reply.as_slice() {
            [code] if code == "AUTHORIZED" => Ok(true),
            [code] if matches!(code.as_str(), "STALE" | "NO_RECORD" | "FOREIGN" | "BUSY") => {
                Ok(false)
            }
            _ => {
                policy
                    .block(
                        &request.keys()[0],
                        &request.keys()[1],
                        UnknownReason::InvariantMismatch,
                    )
                    .await?;
                Err(ScheduleError::Blocked)
            }
        }
    }
}

pub(crate) fn valid_result(result: &OperationResult, request: &PreparedQueueOperation) -> bool {
    let scavenge_time = request.finalizing_mutation().is_some()
        && request.stored.envelope().kind == OperationKind::Scavenge;
    if scavenge_time {
        if result.finalizing_at_ms.is_none_or(|n| {
            n < request.expected().exp
                || n >= request.stored.envelope().send_deadline_ms
                || !(315_532_800_000..=4_102_444_770_000).contains(&n)
        }) {
            return false;
        }
    } else if result.finalizing_at_ms.is_some() {
        return false;
    }
    if request.stored.envelope().kind != OperationKind::FinalizeCleanup && result.cleanup.is_some()
    {
        return false;
    }

    if request.stored.envelope().kind == OperationKind::TerminalIntent {
        return crate::terminal_effect::valid_result(result, request);
    }
    if request.stored.envelope().kind == OperationKind::FinalizeCleanup {
        return crate::finalizing::valid_cleanup_result(result, request);
    }
    if result.cleanup.is_some() {
        return false;
    }
    if let Some(terminal) = request.finalizing_mutation() {
        if result.terminal.as_ref() != Some(terminal) {
            return false;
        }
    } else if result.terminal.is_some() {
        return false;
    }
    if request.stored.envelope().kind == OperationKind::Continue {
        return crate::continuation::valid_result(result, request);
    }
    if request.stored.envelope().kind == OperationKind::Retry {
        let Some(r) = request.operation.retry.as_ref() else {
            return false;
        };
        let Some(lineage) = result.lineage.as_ref().and_then(|l| l.current.as_ref()) else {
            return false;
        };
        let Ok(p) = serde_json::from_str::<Vec<Value>>(&request.stored.envelope().prestate) else {
            return false;
        };
        let Ok(item) = serde_json::from_str::<Value>(&r.requeue_raw) else {
            return false;
        };
        let started = p
            .get(6)
            .and_then(Value::as_array)
            .and_then(|x| x.get(1))
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok());
        let hash = sha1_smol::Sha1::from(r.requeue_raw.as_bytes())
            .digest()
            .to_string();
        let previous = p
            .get(3)
            .and_then(Value::as_str)
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|v| v.get("result").cloned())
            .and_then(|v| v.get("lineage").cloned())
            .and_then(|v| serde_json::from_value::<OwnerLineageV1>(v).ok());
        let witness = serde_json::from_str::<Value>(&request.source.witness).ok();
        let (job, provenance) = match previous.and_then(|l| l.current) {
            Some(c) => (
                Some(c.job_id),
                if request.operation.item_kind == "start" {
                    Some(request.id().to_owned())
                } else {
                    Some(c.provenance)
                },
            ),
            None => (
                witness
                    .as_ref()
                    .and_then(|v| v.get("job_id"))
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                Some(request.id().to_owned()),
            ),
        };
        return crate::continuation::valid_lineage(result)
            && result.continuation.is_none()
            && result.terminal.is_none()
            && result.cleanup.is_none()
            && result.state.phase == "scheduled"
            && result.state.cur == request.operation.item_id
            && result.state.epoch == request.operation.expected.epoch
            && result.state.exp == 0
            && result.state.tok.is_empty()
            && result.state.lease.is_empty()
            && result.item_sha1.as_deref() == Some(hash.as_str())
            && result.generation == Some(r.next_generation as u64)
            && started == Some(result.started_at_ms)
            && lineage.kind == request.operation.item_kind
            && item
                .pointer("/data/payload/edge/incoming")
                .and_then(Value::as_str)
                == Some(lineage.incoming.as_str())
            && item
                .pointer("/data/payload/edge/outgoing")
                .and_then(Value::as_str)
                == Some(lineage.outgoing.as_str())
            && job.as_deref() == Some(lineage.job_id.as_str())
            && provenance.as_deref() == Some(lineage.provenance.as_str());
    }
    if result.item_sha1.is_none()
        || result.generation.is_none()
        || result.continuation.is_some()
        || !crate::continuation::valid_lineage(result)
    {
        return false;
    }
    let state = &result.state;
    let operation = &request.operation;
    let owner =
        state.exp > 0 && canonical_uuid(&state.tok) && ulid_time(&state.lease) == Some(state.exp);
    // Historical receipts bind immutable captured mutation inputs, not later
    // mutable effects. Range checks alone can bless an impossible generation or
    // a start time that this operation was required to preserve.
    let original_item = serde_json::from_str::<Value>(&operation.raw).ok();
    let original_generation = original_item
        .as_ref()
        .and_then(|item| item.get("genID").and_then(Value::as_u64));
    let expected_generation = if request.stored.envelope().kind == OperationKind::Scavenge {
        original_generation.and_then(|n| n.checked_add(1))
    } else {
        original_generation
    };
    let prestate = serde_json::from_str::<Vec<Value>>(&request.stored.envelope().prestate).ok();
    let original_started = prestate
        .as_ref()
        .and_then(|p| p.get(6))
        .and_then(Value::as_array)
        .and_then(|md| md.get(1))
        .and_then(|sat| match sat {
            Value::Bool(false) => Some(0),
            Value::String(raw) if matches!(raw.as_str(), "" | "0" | "0.0") => Some(0),
            Value::String(raw) => raw.parse::<i64>().ok().filter(|n| n.to_string() == *raw),
            _ => None,
        });
    // Writer TIME is integral, below the immutable deadline and within the
    // existing clock profile. Renewal/first start cannot precede the captured
    // owner's issuance; equality is possible within the same millisecond.
    let possible_time = |time: i64| {
        (315_532_800_000..=4_102_444_800_000 - 30_000).contains(&time)
            && time < request.stored.envelope().send_deadline_ms
    };
    // Claim also requires the captured ready score to be due (Go Lease admits
    // by score alone). This bounded integer is exact in the writer's profile.
    let possible_claim_time = |time: i64| {
        let due = |value: f64| {
            value.is_finite() && value >= 1.0 && value.fract() == 0.0 && value <= time as f64
        };
        possible_time(time)
            && prestate
                .as_ref()
                .and_then(|p| p.get(7))
                .and_then(Value::as_array)
                .and_then(|memberships| memberships.first())
                .and_then(Value::as_str)
                .and_then(|score| score.parse::<f64>().ok())
                .is_some_and(due)
    };
    let owner_issued_at = operation.expected.exp.checked_sub(30_000);
    let possible_owned_time =
        |time: i64| possible_time(time) && owner_issued_at.is_some_and(|issued| time >= issued);
    let started_matches = match original_started {
        Some(0) if request.stored.envelope().kind == OperationKind::MarkStarted => {
            possible_owned_time(result.started_at_ms)
        }
        Some(started) => result.started_at_ms == started,
        None => false,
    };
    // The first claim of a free item (a step of a parallel batch, which has
    // no receipt of its own yet) starts that item's lineage.
    let sibling = request.stored.envelope().kind == OperationKind::Claim
        && operation.expected.epoch > 0
        && prestate.as_ref().and_then(|p| p.get(3)) == Some(&Value::Bool(false));
    let prior_lineage = prestate
        .as_ref()
        .and_then(|p| p.get(3))
        .and_then(Value::as_str)
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|r| r.get("result").cloned())
        .and_then(|r| r.get("lineage").cloned())
        .and_then(|l| serde_json::from_value::<OwnerLineageV1>(l).ok());
    match (prior_lineage, result.lineage.as_ref()) {
        (_, after) if sibling => {
            let Some(current) = after.and_then(|l| l.current.as_ref()) else {
                return false;
            };
            let Some(item) = original_item.as_ref() else {
                return false;
            };
            let witness = serde_json::from_str::<Value>(&request.source.witness).ok();
            let job = item["jobID"]
                .as_str()
                .or_else(|| witness.as_ref().and_then(|w| w["job_id"].as_str()));
            if current.id != operation.item_id
                || current.provenance != request.id()
                || current.kind != operation.item_kind
                || item["data"]["payload"]["edge"]["incoming"].as_str()
                    != Some(current.incoming.as_str())
                || item["data"]["payload"]["edge"]["outgoing"].as_str()
                    != Some(current.outgoing.as_str())
                || job != Some(current.job_id.as_str())
            {
                return false;
            }
        }
        (None, None) => {}
        (Some(mut before), Some(after)) => {
            let Some(current) = before.current.as_mut() else {
                return false;
            };
            let Some(hash) = &result.item_sha1 else {
                return false;
            };
            let Some(generation) = result.generation else {
                return false;
            };
            current.sha1 = hash.clone();
            current.generation = generation;
            if &before != after {
                return false;
            }
        }
        _ => return false,
    }
    let entropy_matches = state.lease.get(10..) == Some(operation.entropy.as_str());
    let disposition = match request.stored.envelope().kind.as_str() {
        "claim" => {
            owner
                // Reload admits deadlines other than scan TIME + 30s, and the
                // envelope does not retain scan TIME. Do not infer it here.
                && state.exp.checked_sub(30_000).is_some_and(possible_claim_time)
                && entropy_matches
                && operation.expected.epoch.checked_add(1) == Some(state.epoch)
                && state.tok == operation.next_token
        }
        "renew" => {
            owner
                && state
                    .exp
                    .checked_sub(30_000)
                    .is_some_and(possible_owned_time)
                && entropy_matches
                && state.epoch == operation.expected.epoch
                && state.tok == operation.next_token
        }
        "scavenge" => {
            state.epoch == operation.expected.epoch
                && state.tok.is_empty()
                && state.exp == 0
                && state.lease.is_empty()
        }
        "mark_started" => {
            // This operation changes metadata only. Compare the historical
            // fingerprint to immutable captured bytes, never a later item.
            state == &operation.expected
                && result.started_at_ms > 0
                && result.item_sha1.as_deref()
                    == Some(
                        sha1_smol::Sha1::from(operation.raw.as_bytes())
                            .digest()
                            .to_string()
                            .as_str(),
                    )
        }
        _ => false,
    };
    disposition
        && expected_generation == result.generation
        && started_matches
        && state.cur == operation.item_id
        && state.phase == operation.expected.phase
        && state.epoch > 0
        && state.epoch <= MAX
        && state.exp >= 0
        && state.exp <= 4_102_444_800_000
        && result
            .generation
            .is_some_and(|g| g > 0 && g <= i32::MAX as u64)
        && result.item_sha1.as_ref().is_some_and(|h| {
            h.len() == 40
                && h.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        && (result.started_at_ms == 0
            || (315_532_800_000..=4_102_444_800_000).contains(&result.started_at_ms))
}

fn parse_reply(reply: &[String], request: &PreparedQueueOperation) -> QueueOutcome {
    if reply.len() == 2 && matches!(reply[0].as_str(), "APPLIED" | "ALREADY") {
        if let Ok(result) = serde_json::from_str::<OperationResult>(&reply[1])
            && valid_result(&result, request)
        {
            return if reply[0] == "APPLIED" {
                QueueOutcome::Applied(result)
            } else {
                QueueOutcome::Already(result)
            };
        }
    } else if reply.len() == 1 {
        return match reply[0].as_str() {
            "STALE" => QueueOutcome::Stale,
            "BUSY" => QueueOutcome::Busy,
            "NO_RECORD" => QueueOutcome::NoRecord,
            "FOREIGN" => QueueOutcome::Foreign,
            "NOT_DUE" => QueueOutcome::NotDue,
            "CONFLICT" => QueueOutcome::Conflict,
            "PREFLIGHT" => QueueOutcome::Preflight,
            "DEADLINE" => QueueOutcome::Deadline,
            "INVARIANT" => QueueOutcome::InvariantHalt,
            _ => QueueOutcome::Unknown {
                reason: UnknownReason::InvalidReply,
            },
        };
    }
    QueueOutcome::Unknown {
        reason: UnknownReason::InvalidReply,
    }
}

/// Lease fields of an item other than the record's `cur`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ItemLease {
    epoch: u64,
    tok: String,
    exp: i64,
    lease: String,
    #[allow(dead_code)]
    last: String,
}

fn decode_candidate(
    item_id: &str,
    function: &str,
    raw: String,
    r: &[Option<String>],
    slot: Option<String>,
    scan_time_ms: i64,
) -> Result<Option<QueueCandidate>, ScheduleError> {
    let invalid = || ScheduleError::InvalidWitness;
    let get = |i: usize| r[i].as_deref().ok_or_else(invalid);
    let value: Value = serde_json::from_str(&raw).map_err(|_| invalid())?;
    let text = |path| {
        value
            .pointer(path)
            .and_then(Value::as_str)
            .ok_or_else(invalid)
    };
    let identity = RunIdentity {
        run_id: text("/data/identifier/runID")?.into(),
        function_id: text("/data/identifier/wID")?.into(),
        account_id: text("/data/identifier/aID")?.into(),
        env_id: text("/data/identifier/wsID")?.into(),
        app_id: text("/data/identifier/appID")?.into(),
    };
    if !identity.valid()
        || get(0)? != "1"
        || get(3)? != identity.run_id
        || get(4)? != function
        || identity.function_id != function
        || get(5)? != identity.account_id
        || get(6)? != identity.env_id
        || get(7)? != identity.app_id
    {
        return Ok(None);
    }
    let kind = text("/data/kind")?.to_owned();
    if !matches!(kind.as_str(), "start" | "edge" | "edge-error")
        || !matches!(get(8)?, "scheduled" | "finalizing")
    {
        return Ok(None);
    }
    let mut state = OwnerState {
        phase: get(8)?.into(),
        cur: get(9)?.into(),
        epoch: get(10)?.parse().map_err(|_| invalid())?,
        tok: r[11].clone().unwrap_or_default(),
        exp: r[12]
            .as_deref()
            .unwrap_or("0")
            .parse()
            .map_err(|_| invalid())?,
        lease: r[13].clone().unwrap_or_default(),
    };
    if raw.len() > 262144 || state.epoch > MAX {
        return Err(invalid());
    }
    if state.cur != item_id {
        // Go leases each queue item on its own: another item of a started
        // run carries its own lease, or none yet at the record epoch.
        if state.phase != "scheduled" || state.epoch == 0 {
            return Ok(None);
        }
        state.cur = item_id.into();
        state.tok.clear();
        state.exp = 0;
        state.lease.clear();
        if let Some(slot) = slot {
            let lease: ItemLease = serde_json::from_str(&slot).map_err(|_| invalid())?;
            if lease.epoch == 0 || lease.epoch > MAX {
                return Err(invalid());
            }
            state.epoch = lease.epoch;
            state.tok = lease.tok;
            state.exp = lease.exp;
            state.lease = lease.lease;
        }
    }
    Ok(Some(QueueCandidate {
        identity,
        sched: get(1)?.into(),
        source: get(2)?.into(),
        state,
        raw,
        item_id: item_id.into(),
        kind,
        scan_time_ms,
        history_attempt: None,
        history_group_id: None,
    }))
}

/// DATA-only first-claim capacity check. No candidate, owner, applied receipt or
/// discovery answer is manufactured. Source and lineage use the exact runtime
/// serializers; the snapshot and bounded mutation reserve use their reader
/// ceilings, including worst-case outer JSON escaping. This deliberately narrows
/// admission when shared-store data could consume the remaining envelope.
pub fn first_claim_envelope_bound(
    facts: &SourceFacts,
    witness: &PreparedScheduleV1,
) -> Result<usize, OperationError> {
    ValidatedSource::new(facts.clone(), witness)?;
    first_claim_envelope_bound_data(
        facts,
        witness.as_bytes(),
        witness.item_id(),
        witness.queue_item(),
    )
}

/// Version-aware DATA-only first-claim capacity check. The source is validated
/// through its opt-in codec and remains versioned all the way through witness
/// binding; no legacy source or witness conversion is performed.
pub fn first_claim_envelope_bound_versioned(
    facts: &SourceFacts,
    witness: &VersionedPreparedScheduleV1,
) -> Result<usize, OperationError> {
    match &facts.authority {
        SourceAuthority::Schedule { outbox_id } if (1..=MAX as i64).contains(outbox_id) => {}
        SourceAuthority::Adoption { .. } => return Err(OperationError::UnsupportedSource),
        _ => return Err(OperationError::InvalidSource),
    }
    let source = VersionedScheduleSource::from_bytes(facts.source_payload.as_bytes())
        .map_err(|_| OperationError::InvalidSource)?;
    let witness_identity = witness.identity();
    let source_identity = source.identity();
    if operation::digest(facts.source_payload.as_bytes()) != facts.source_sha256
        || operation::digest(
            &source
                .to_bytes()
                .map_err(|_| OperationError::InvalidSource)?,
        ) != witness.source_digest()
        || witness.source_digest() != facts.source_sha256
        || witness.digest() != facts.schedule_sha256
        || operation::run_bytes(&source.identity().run_id) != Some(facts.run_id)
        || witness.run_id() != source_identity.run_id
        || witness_identity.run_id != source_identity.run_id
        || witness_identity.function_id != source_identity.function_id
        || witness_identity.account_id != source_identity.account_id
        || witness_identity.env_id != source_identity.env_id
        || witness_identity.app_id != source_identity.app_id
        || !witness.metadata().contains_key("id")
    {
        return Err(OperationError::InvalidSource);
    }
    first_claim_envelope_bound_data(
        facts,
        witness.as_bytes(),
        witness.item_id(),
        witness.queue_item(),
    )
}

fn first_claim_envelope_bound_data(
    facts: &SourceFacts,
    witness_bytes: &[u8],
    item_id: &str,
    queue_item: &str,
) -> Result<usize, OperationError> {
    let lineage = serde_json::to_string(&Lineage {
        schedule_witness: String::from_utf8(witness_bytes.to_vec())
            .map_err(|_| OperationError::InvalidSource)?,
    })
    .map_err(|_| OperationError::InvalidEnvelope)?;
    // Epoch-zero admission requires the exact initial raw item from this
    // witness. Serialize the existing mutation schema with fixed-width data;
    // this is capacity DATA, never an OwnerLease or a fabricated native result.
    let mutation = serde_json::to_string(&Mutation {
        expected: OwnerState {
            phase: "scheduled".into(),
            cur: item_id.into(),
            epoch: 0,
            tok: String::new(),
            exp: 0,
            lease: String::new(),
        },
        raw: queue_item.into(),
        item_id: item_id.into(),
        item_kind: "start".into(),
        next_token: "ffffffff-ffff-4fff-afff-ffffffffffff".into(),
        entropy: "ZZZZZZZZZZZZZZZZ".into(),
        continuation: None,
        retry: None,
        terminal: None,
        finalizing: None,
        cleanup: None,
    })
    .map_err(|_| OperationError::InvalidEnvelope)?;
    // Prestate's existing 1MiB reader ceiling includes the bounded partition,
    // peek and shared indexes. Every byte needs at most two outer escape bytes.
    // Fixed topology keys, IDs, tokens and framing fit 16KiB.
    let source_bytes = serde_json::to_vec(facts)
        .map_err(|_| OperationError::InvalidEnvelope)?
        .len();
    let lineage_bytes = serde_json::to_vec(&lineage)
        .map_err(|_| OperationError::InvalidEnvelope)?
        .len();
    let mutation_bytes = serde_json::to_vec(&mutation)
        .map_err(|_| OperationError::InvalidEnvelope)?
        .len();
    // First claims are non-finalizing; keep their complete outer envelope bound
    // at the 4 MiB bounded-field ceiling even though finalizing operations grow.
    let bound = source_bytes + lineage_bytes + mutation_bytes + 2 * 1024 * 1024 + 16 * 1024;
    if bound > operation::MAX_FIELD_BYTES {
        return Err(OperationError::InvalidEnvelope);
    }
    Ok(bound)
}

/// Finalizing discovery DATA; cannot be used by ordinary claim or HTTP APIs.
#[derive(Clone)]
pub struct FinalizingCandidate {
    candidate: QueueCandidate,
    terminal: TerminalPayloadView,
}
impl FinalizingCandidate {
    pub fn state(&self) -> &OwnerState {
        &self.candidate.state
    }
    pub fn item_id(&self) -> &str {
        &self.candidate.item_id
    }
    pub fn run_id(&self) -> &str {
        &self.candidate.identity.run_id
    }
    pub fn terminal(&self) -> &TerminalPayloadView {
        &self.terminal
    }
}
/// A historical confirmed finalizing tuple. Fresh preparations recheck the full
/// current tuple and terminal bytes; there is no conversion to HTTP authority.
#[derive(Clone)]
pub struct FinalizingOwner {
    candidate: QueueCandidate,
    source: ValidatedSource,
    terminal: TerminalPayloadView,
}
impl FinalizingOwner {
    pub fn state(&self) -> &OwnerState {
        &self.candidate.state
    }
    pub fn item_id(&self) -> &str {
        &self.candidate.item_id
    }
    pub fn run_id(&self) -> &str {
        &self.candidate.identity.run_id
    }
    pub fn terminal(&self) -> &TerminalPayloadView {
        &self.terminal
    }
}
impl PreparedQueueOperation {
    pub fn finalizing_owner(&self, outcome: &QueueOutcome) -> Option<FinalizingOwner> {
        let result = match outcome {
            QueueOutcome::Applied(r) | QueueOutcome::Already(r) => r,
            _ => return None,
        };
        if !valid_result(result, self)
            || result.state.phase != "finalizing"
            || result.state.exp == 0
        {
            return None;
        }
        let witness = PreparedScheduleV1::from_bytes(
            self.source.witness.as_bytes(),
            &self.source.facts.schedule_sha256,
        )
        .ok()?;
        let term = if let Some(m) = self.terminal_mutation() {
            crate::terminal_effect::validate(m, &self.source.facts, &witness).ok()?
        } else {
            let p = serde_json::from_str::<Vec<Value>>(&self.stored.envelope().prestate).ok()?;
            crate::finalizing::captured_terminal(
                &p,
                &self.source.facts,
                &witness,
                self.finalizing_mutation()?,
            )
            .ok()?
        };
        let mut candidate = self.candidate.clone();
        candidate.state = result.state.clone();
        candidate.raw.clear();
        Some(FinalizingOwner {
            candidate,
            source: self.source.clone(),
            terminal: term,
        })
    }
}
impl QueueClient {
    pub async fn scan_finalizing(
        &mut self,
        mode: ScanMode,
    ) -> Result<Vec<FinalizingCandidate>, ScheduleError> {
        let mut found = Vec::new();
        for c in self.scan_phase(mode, "finalizing", &mut OpenGate).await? {
            let k = keys(&c).remove(0);
            let fields: Vec<String> = self
                .read(
                    redis::cmd("EVAL_RO")
                        .arg(FINALIZING_TERMINAL_READ)
                        .arg(1)
                        .arg(&k)
                        .arg(crate::terminal::MAX_TERMINAL_BYTES),
                )
                .await?;
            if fields.len() != 3 {
                return Err(ScheduleError::InvalidWitness);
            }
            #[derive(Deserialize)]
            struct TerminalHeader {
                v: u32,
                source: SourceFacts,
                metadata_identifier: String,
            }
            let data: TerminalHeader =
                serde_json::from_str(&fields[0]).map_err(|_| ScheduleError::InvalidWitness)?;
            if !matches!(data.v, 1 | 2) {
                return Err(ScheduleError::InvalidWitness);
            }
            let binding = crate::terminal::TerminalBinding::from_data(
                data.source.clone(),
                data.metadata_identifier.clone(),
            )
            .map_err(|_| ScheduleError::InvalidWitness)?;
            let term = TerminalPayloadView::from_bytes(fields[0].as_bytes(), &fields[1], &binding)
                .map_err(|_| ScheduleError::InvalidWitness)?;
            if term.source().source_sha256 != c.source
                || term.source().schedule_sha256 != c.sched
                || operation::run_bytes(&c.identity.run_id) != Some(term.source().run_id)
                || term.finished_at_ms().to_string() != fields[2]
            {
                return Err(ScheduleError::InvalidWitness);
            }
            found.push(FinalizingCandidate {
                candidate: c,
                terminal: term,
            });
        }
        Ok(found)
    }
    async fn prepare_finalizing(
        &mut self,
        source: &ValidatedSource,
        c: FinalizingCandidate,
        kind: OperationKind,
        cleanup: Option<&TerminalReceiptBinding>,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        if c.candidate.state.phase != "finalizing" || c.terminal.source() != &source.facts {
            return Err(PrepareError::Invalid);
        }
        let deadline = if kind.owner_bound() {
            c.candidate.state.exp
        } else {
            c.candidate
                .scan_time_ms
                .checked_add(30000)
                .ok_or(PrepareError::Invalid)?
        };
        let mut draft = PreparedQueueOperation::draft(source.clone(), c.candidate, kind, deadline)
            .map_err(PrepareError::Codec)?;
        draft.operation.finalizing = Some(crate::finalizing::terminal_result(&c.terminal));
        let mut e = draft.stored.envelope().clone();
        if let Some(binding) = cleanup {
            if !binding.matches(&source.facts, &c.terminal) {
                return Err(PrepareError::Invalid);
            }
            draft.operation.cleanup = Some(CleanupMutationV1 {
                v: 1,
                binding: String::from_utf8(binding.as_bytes().to_vec())
                    .map_err(|_| PrepareError::Invalid)?,
                sha256: binding.digest().into(),
            });
            let sw: Value =
                serde_json::from_str(&source.witness).map_err(|_| PrepareError::Invalid)?;
            let md: Value =
                serde_json::from_str(sw["metadata"]["id"].as_str().ok_or(PrepareError::Invalid)?)
                    .map_err(|_| PrepareError::Invalid)?;
            let c = &draft.candidate;
            crate::finalizing::keys(
                &mut e.semantic.explicit_keys,
                &c.identity.run_id,
                &c.identity.function_id,
                &c.identity.account_id,
                &c.item_id,
                &c.kind,
                md["key"].as_str().ok_or(PrepareError::Invalid)?,
            );
        }
        e.semantic.mutation =
            serde_json::to_string(&draft.operation).map_err(|_| PrepareError::Invalid)?;
        draft.stored = StoredOperation::new(e).map_err(PrepareError::Codec)?;
        self.capture_prepared(draft).await
    }
    pub async fn prepare_finalizing_claim(
        &mut self,
        source: &ValidatedSource,
        c: FinalizingCandidate,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        self.prepare_finalizing(source, c, OperationKind::Claim, None)
            .await
    }
    pub async fn prepare_finalizing_scavenge(
        &mut self,
        source: &ValidatedSource,
        c: FinalizingCandidate,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        self.prepare_finalizing(source, c, OperationKind::Scavenge, None)
            .await
    }
    pub async fn prepare_finalizing_renew(
        &mut self,
        owner: &FinalizingOwner,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        self.prepare_finalizing(
            &owner.source,
            FinalizingCandidate {
                candidate: owner.candidate.clone(),
                terminal: owner.terminal.clone(),
            },
            OperationKind::Renew,
            None,
        )
        .await
    }
    pub async fn prepare_cleanup(
        &mut self,
        owner: &FinalizingOwner,
        binding: &TerminalReceiptBinding,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        self.prepare_finalizing(
            &owner.source,
            FinalizingCandidate {
                candidate: owner.candidate.clone(),
                terminal: owner.terminal.clone(),
            },
            OperationKind::FinalizeCleanup,
            Some(binding),
        )
        .await
    }
}
