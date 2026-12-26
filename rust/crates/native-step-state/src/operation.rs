//! Canonical B operation storage/wire identity. The service re-exports this
//! codec; opaque-token qualification is shared without a second wire owner.
//! Decoding validates data, never SQL admission or permission to send.
use crate::schedule::ScheduleSource;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;
pub const MAX_RAW_SNAPSHOT_BYTES: usize = crate::DEFAULT_MAX_STATE + 1024 * 1024;
pub const MAX_PRESTATE_BYTES: usize = 2 * MAX_RAW_SNAPSHOT_BYTES + 8 * 1024 * 1024;
pub const MAX_OPERATION_BYTES: usize = 2 * MAX_PRESTATE_BYTES + 24 * 1024 * 1024;
pub const MAX_FIELD_BYTES: usize = 4 * 1024 * 1024;
const MAX_TERMINAL_MUTATION_BYTES: usize = 2 * crate::terminal::MAX_TERMINAL_BYTES + 1024 * 1024;
const MAX_MS: i64 = (1_i64 << 53) - 1;
#[derive(Debug, PartialEq, Eq)]
pub enum OperationError {
    InvalidEnvelope,
    InvalidSource,
    UnsupportedSource,
    InvalidCatalog,
}
impl std::fmt::Display for OperationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "native operation: {self:?}")
    }
}
impl std::error::Error for OperationError {}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Claim,
    Renew,
    Scavenge,
    MarkStarted,
    Continue,
    Retry,
    TerminalIntent,
    FinalizeCleanup,
}
impl OperationKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::Renew => "renew",
            Self::Scavenge => "scavenge",
            Self::MarkStarted => "mark_started",
            Self::Continue => "continue",
            Self::Retry => "retry",
            Self::TerminalIntent => "terminal_intent",
            Self::FinalizeCleanup => "finalize_cleanup",
        }
    }
    pub(crate) fn owner_bound(self) -> bool {
        !matches!(self, Self::Claim | Self::Scavenge)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceAuthority {
    Schedule {
        outbox_id: i64,
    },
    /// Reserved wire representation. Native readers/writers reject adoption.
    Adoption {
        manifest_id: String,
    },
}
impl SourceAuthority {
    fn schedule_id(&self) -> Result<i64, OperationError> {
        match self {
            Self::Schedule { outbox_id } if *outbox_id > 0 => Ok(*outbox_id),
            Self::Schedule { .. } => Err(OperationError::InvalidSource),
            Self::Adoption { .. } => Err(OperationError::UnsupportedSource),
        }
    }
}

/// Exact pinned source facts. These remain unauthoritative storage inputs; the
/// native owner must validate its metadata identifier and HTTP authorization.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SourceFacts {
    pub authority: SourceAuthority,
    pub run_id: [u8; 16],
    pub source_payload: String,
    pub source_sha256: String,
    pub schedule_sha256: String,
}

/// Exact UTF-8 JSON tokens retain absence vs empty through Option, saved outputs and exact
/// successor facts. SQLite never interprets these as Go effect-result booleans.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SemanticFacts {
    pub expected_owner: Option<String>,
    pub owner_expiry_ms: Option<i64>,
    pub predecessor_lineage: String,
    pub explicit_keys: Vec<String>,
    pub mutation: String,
    pub saved_output: Option<String>,
    pub prepared_successor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StorageEnvelopeV1 {
    pub storage_version: u32,
    pub operation_id: String,
    pub kind: OperationKind,
    pub source: SourceFacts,
    pub send_deadline_ms: i64,
    pub prestate: String,
    pub semantic: SemanticFacts,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredOperation {
    envelope: StorageEnvelopeV1,
    bytes: Vec<u8>,
    sha256: String,
}
impl StoredOperation {
    pub fn new(envelope: StorageEnvelopeV1) -> Result<Self, OperationError> {
        envelope.source.authority.schedule_id()?;
        let source = ScheduleSource::from_bytes(envelope.source.source_payload.as_bytes())
            .map_err(|_| OperationError::InvalidSource)?;
        let semantic = &envelope.semantic;
        if envelope.storage_version != 1
            || !Uuid::parse_str(&envelope.operation_id)
                .is_ok_and(|id| !id.is_nil() && id.to_string() == envelope.operation_id)
            || !(1..=MAX_MS).contains(&envelope.send_deadline_ms)
            || envelope.source.authority.schedule_id()? <= 0
            || !hex_sha(&envelope.source.schedule_sha256)
            || digest(envelope.source.source_payload.as_bytes()) != envelope.source.source_sha256
            || ulid_string(&envelope.source.run_id) != source.identity().run_id
            || envelope.prestate.is_empty()
            || semantic.mutation.is_empty()
            || semantic.predecessor_lineage.is_empty()
            || semantic.explicit_keys.is_empty()
            || semantic.explicit_keys.len() > 128
            || semantic
                .explicit_keys
                .iter()
                .any(|key| key.is_empty() || key.len() > 4096)
            || semantic
                .owner_expiry_ms
                .is_some_and(|ms| !(1..=MAX_MS).contains(&ms))
            || (envelope.kind.owner_bound()
                && (semantic
                    .expected_owner
                    .as_ref()
                    .is_none_or(String::is_empty)
                    || semantic
                        .owner_expiry_ms
                        .is_none_or(|ms| envelope.send_deadline_ms > ms)))
        {
            return Err(OperationError::InvalidEnvelope);
        }
        let mutation_limit = if envelope.kind == OperationKind::TerminalIntent {
            MAX_TERMINAL_MUTATION_BYTES
        } else {
            MAX_FIELD_BYTES
        };
        for (raw, limit) in [
            (Some(envelope.prestate.as_str()), MAX_PRESTATE_BYTES),
            (semantic.expected_owner.as_deref(), MAX_FIELD_BYTES),
            (Some(semantic.predecessor_lineage.as_str()), MAX_FIELD_BYTES),
            (Some(semantic.mutation.as_str()), mutation_limit),
        ] {
            let Some(raw) = raw else { continue };
            // Validate syntax without rewriting any whitespace, escapes, numeric
            // spelling or object order. Binary/corrupt observations fail closed.
            if raw.len() > limit || serde_json::from_str::<serde_json::Value>(raw).is_err() {
                return Err(OperationError::InvalidEnvelope);
            }
        }
        // Only opaque output/successor tokens use the Go syntax scanner. Keep
        // structural admission for prestate/owner/mutation/lineage unchanged.
        for raw in [
            semantic.saved_output.as_deref(),
            semantic.prepared_successor.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            let b = raw.as_bytes();
            if b.len() > MAX_FIELD_BYTES
                || !crate::json::end(b, 0).is_ok_and(|end| crate::json::skip(b, end) == b.len())
            {
                return Err(OperationError::InvalidEnvelope);
            }
        }
        let bytes = serde_json::to_vec(&envelope).map_err(|_| OperationError::InvalidEnvelope)?;
        if bytes.len() > MAX_OPERATION_BYTES {
            return Err(OperationError::InvalidEnvelope);
        }
        let sha256 = digest(&bytes);
        Ok(Self {
            envelope,
            bytes,
            sha256,
        })
    }
    pub fn from_bytes(bytes: &[u8], sha256: &str) -> Result<Self, OperationError> {
        if bytes.len() > MAX_OPERATION_BYTES || digest(bytes) != sha256 {
            return Err(OperationError::InvalidEnvelope);
        }
        let envelope =
            serde_json::from_slice(bytes).map_err(|_| OperationError::InvalidEnvelope)?;
        let op = Self::new(envelope)?;
        if op.bytes != bytes {
            return Err(OperationError::InvalidEnvelope);
        }
        Ok(op)
    }
    pub fn envelope(&self) -> &StorageEnvelopeV1 {
        &self.envelope
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
}
pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn hex_sha(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

// No ULID dependency is needed for the frozen BLOB16-compatible representation.
pub(crate) fn run_bytes(run: &str) -> Option<[u8; 16]> {
    if run.len() != 26 {
        return None;
    }
    let mut n = 0u128;
    for b in run.bytes() {
        let i = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"
            .iter()
            .position(|v| *v == b)?;
        n = n.checked_mul(32)?.checked_add(i as u128)?;
    }
    Some(n.to_be_bytes())
}
fn ulid_string(bytes: &[u8; 16]) -> String {
    let mut n = u128::from_be_bytes(*bytes);
    let mut out = [b'0'; 26];
    for b in out.iter_mut().rev() {
        *b = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"[(n & 31) as usize];
        n >>= 5;
    }
    String::from_utf8(out.to_vec()).expect("ASCII ULID alphabet")
}
