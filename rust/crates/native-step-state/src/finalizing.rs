//! Inactive native cleanup binding DATA. Only the future private service adapter
//! can establish that the identified SQL receipt is actually sealed and matching.
use crate::{
    operation::{self, OperationError, SourceAuthority, SourceFacts},
    queue::{OperationResult, PreparedQueueOperation},
    schedule::PreparedScheduleV1,
    terminal::{TerminalBinding, TerminalPayload},
    terminal_effect::TerminalResultV1,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalReceiptBindingV1 {
    pub v: u32,
    pub parent_run_id: String,
    pub parent_outbox_id: i64,
    pub source_sha256: String,
    pub schedule_sha256: String,
    pub terminal_sha256: String,
    pub finished_at_ms: i64,
    pub receipt_rowid: i64,
    pub evidence_sha256: String,
}
/// Canonical locators and digests, never SQL verification or send authority.
#[derive(Clone)]
pub struct TerminalReceiptBinding {
    data: TerminalReceiptBindingV1,
    bytes: Vec<u8>,
    digest: String,
}
impl TerminalReceiptBinding {
    pub fn from_data(data: TerminalReceiptBindingV1) -> Result<Self, OperationError> {
        let hex = |s: &str| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if data.v != 1
            || crate::enqueue::ulid_time(&data.parent_run_id).is_none()
            || !(1..=(1_i64 << 53) - 1).contains(&data.parent_outbox_id)
            || !(1..=(1_i64 << 53) - 1).contains(&data.receipt_rowid)
            || !(315_532_800_000..=4_102_444_800_000).contains(&data.finished_at_ms)
            || [
                &data.source_sha256,
                &data.schedule_sha256,
                &data.terminal_sha256,
                &data.evidence_sha256,
            ]
            .iter()
            .any(|s| !hex(s))
        {
            return Err(OperationError::InvalidCatalog);
        }
        let bytes = serde_json::to_vec(&data).map_err(|_| OperationError::InvalidCatalog)?;
        let digest = operation::digest(&bytes);
        Ok(Self {
            data,
            bytes,
            digest,
        })
    }
    pub fn from_bytes(bytes: &[u8], digest: &str) -> Result<Self, OperationError> {
        let data = serde_json::from_slice(bytes).map_err(|_| OperationError::InvalidCatalog)?;
        let b = Self::from_data(data)?;
        if b.bytes != bytes || b.digest != digest {
            return Err(OperationError::InvalidCatalog);
        }
        Ok(b)
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn data(&self) -> &TerminalReceiptBindingV1 {
        &self.data
    }
    pub(crate) fn matches(&self, source: &SourceFacts, term: &TerminalPayload) -> bool {
        let d = &self.data;
        term.payload().source == *source
            && operation::run_bytes(&d.parent_run_id) == Some(source.run_id)
            && source.authority
                == SourceAuthority::Schedule {
                    outbox_id: d.parent_outbox_id,
                }
            && d.source_sha256 == source.source_sha256
            && d.schedule_sha256 == source.schedule_sha256
            && d.terminal_sha256 == term.digest()
            && d.finished_at_ms == term.payload().finished_at_ms
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CleanupMutationV1 {
    pub v: u32,
    pub binding: String,
    pub sha256: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupResultV1 {
    pub v: u32,
    pub binding_sha256: String,
    pub binding_sha1: String,
}
pub(crate) fn terminal_result(p: &TerminalPayload) -> TerminalResultV1 {
    TerminalResultV1 {
        v: 1,
        sha256: p.digest().into(),
        sha1: sha1_smol::Sha1::from(p.as_bytes()).digest().to_string(),
        finished_at_ms: p.payload().finished_at_ms,
    }
}
pub(crate) fn captured_terminal(
    snapshot: &[Value],
    source: &SourceFacts,
    witness: &PreparedScheduleV1,
    expected: &TerminalResultV1,
) -> Result<TerminalPayload, OperationError> {
    let invalid = || OperationError::InvalidCatalog;
    if snapshot.len() != 12 || (snapshot[0] != 4 && snapshot[0] != 5) {
        return Err(invalid());
    }
    let fields = if snapshot[0] == 5 {
        snapshot[11].get(0)
    } else {
        Some(&snapshot[11])
    }
    .and_then(Value::as_array)
    .ok_or_else(invalid)?;
    if fields.len() != 4
        || fields[3] != false
        || fields[1].as_str() != Some(&expected.sha256)
        || fields[2].as_str() != Some(expected.finished_at_ms.to_string().as_str())
    {
        return Err(invalid());
    }
    let binding = TerminalBinding::from_data(
        source.clone(),
        witness.metadata().get("id").ok_or_else(invalid)?.clone(),
    )
    .map_err(|_| invalid())?;
    let p = TerminalPayload::from_bytes(
        fields[0].as_str().ok_or_else(invalid)?.as_bytes(),
        &expected.sha256,
        &binding,
    )
    .map_err(|_| invalid())?;
    if terminal_result(&p) != *expected {
        return Err(invalid());
    }
    Ok(p)
}
pub(crate) fn cleanup_result(request: &PreparedQueueOperation) -> Option<CleanupResultV1> {
    let m = request.cleanup_mutation()?;
    Some(CleanupResultV1 {
        v: 1,
        binding_sha256: m.sha256.clone(),
        binding_sha1: sha1_smol::Sha1::from(m.binding.as_bytes())
            .digest()
            .to_string(),
    })
}
pub(crate) fn valid_cleanup_result(
    result: &OperationResult,
    request: &PreparedQueueOperation,
) -> bool {
    let Ok(p) = serde_json::from_str::<Vec<Value>>(&request.stored().envelope().prestate) else {
        return false;
    };
    let started = p
        .get(6)
        .and_then(Value::as_array)
        .and_then(|v| v.get(1))
        .and_then(|v| match v {
            Value::Bool(false) => Some(0),
            Value::String(s) if matches!(s.as_str(), "" | "0" | "0.0") => Some(0),
            Value::String(s) => s.parse::<i64>().ok().filter(|n| n.to_string() == *s),
            _ => None,
        });
    let mut expected = request.expected().clone();
    expected.phase = "finished".into();
    expected.cur.clear();
    expected.tok.clear();
    expected.exp = 0;
    expected.lease.clear();
    result.state == expected
        && result.item_sha1.is_none()
        && result.generation.is_none()
        && started == Some(result.started_at_ms)
        && result.terminal.as_ref() == request.finalizing_mutation()
        && result.finalizing_at_ms.is_none()
        && result.cleanup == cleanup_result(request)
        && result.cleanup.is_some()
        && result.continuation.is_none()
        && result.result_version == Some(2)
        && result.lineage
            == Some(crate::continuation::OwnerLineageV1 {
                v: 1,
                current: None,
            })
}
pub(crate) fn keys(
    keys: &mut Vec<String>,
    run: &str,
    func: &str,
    account: &str,
    item: &str,
    kind: &str,
    mdkey: &str,
) {
    let tag = format!("{{estate:{run}}}");
    let backlog = format!("fn:{func}{}", if kind == "start" { ":start" } else { "" });
    keys.extend([
        format!("{tag}:bulk-events:{func}:{run}"),
        format!("{tag}:actions:{func}:{run}"),
        format!("{tag}:inputs:{func}:{run}"),
        format!("{tag}:stack:{run}"),
        format!("{tag}:pending:{func}:{run}"),
        format!("{tag}:defers-meta:{func}:{run}"),
        format!("{tag}:defers-input:{func}:{run}"),
        format!("{tag}:defers-control-meta:{func}:{run}"),
        format!("{{queue}}:queue:seen:{item}"),
        format!("{{queue}}:queue:status:{func}:in-progress"),
        "{queue}:shadows".into(),
        "{queue}:backlogs".into(),
        format!("{{queue}}:backlog:sorted:{backlog}"),
        format!("{{queue}}:shadow:sorted:{func}"),
        "{queue}:shadow:sorted".into(),
        "{queue}:accounts:shadows:sorted".into(),
        format!("{{queue}}:accounts:{account}:shadows:sorted"),
        format!("{{queue}}:normalize:partition:{func}:sorted"),
        format!("{{queue}}:singleton-run:{run}"),
        format!("{{queue}}:backlog:sorted:fn:{func}"),
        format!("{{estate:{account}}}:key:{mdkey}"),
        format!("{tag}:events:{func}:{run}"),
        format!("{{queue}}:queue:status:{func}:start"),
        format!("{{estate}}:pr:{run}"),
    ]);
}
