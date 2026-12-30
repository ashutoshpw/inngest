//! T1 data and validation. Neither terminal data nor native proof grants SQL authority.
use crate::{
    operation::{OperationError, SourceFacts},
    schedule::PreparedScheduleV1,
    terminal::{TerminalBinding, TerminalPayloadView},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TerminalMutationV1 {
    pub v: u32,
    pub payload: String,
    pub sha256: String,
    pub finished_at_ms: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalResultV1 {
    pub v: u32,
    pub sha256: String,
    pub sha1: String,
    pub finished_at_ms: i64,
}
pub(crate) fn validate(
    m: &TerminalMutationV1,
    source: &SourceFacts,
    witness: &PreparedScheduleV1,
) -> Result<TerminalPayloadView, OperationError> {
    if m.v != 1 {
        return Err(OperationError::InvalidCatalog);
    }
    let binding = TerminalBinding::from_data(
        source.clone(),
        witness
            .metadata()
            .get("id")
            .ok_or(OperationError::InvalidSource)?
            .clone(),
    )
    .map_err(|_| OperationError::InvalidSource)?;
    let payload = TerminalPayloadView::from_bytes(m.payload.as_bytes(), &m.sha256, &binding)
        .map_err(|_| OperationError::InvalidCatalog)?;
    if payload.finished_at_ms() != m.finished_at_ms {
        return Err(OperationError::InvalidCatalog);
    }
    Ok(payload)
}

pub(crate) fn valid_result(
    result: &crate::queue::OperationResult,
    request: &crate::queue::PreparedQueueOperation,
) -> bool {
    let Some(m) = request.terminal_mutation() else {
        return false;
    };
    let Ok(snapshot) =
        serde_json::from_str::<Vec<serde_json::Value>>(&request.stored().envelope().prestate)
    else {
        return false;
    };
    let Some(raw) = snapshot.get(4).and_then(serde_json::Value::as_str) else {
        return false;
    };
    let Ok(item) = serde_json::from_str::<serde_json::Value>(raw) else {
        return false;
    };
    let Some(metadata) = snapshot.get(6).and_then(serde_json::Value::as_array) else {
        return false;
    };
    let started = match metadata.get(1) {
        Some(serde_json::Value::Bool(false)) => Some(0),
        Some(serde_json::Value::String(s)) if matches!(s.as_str(), "" | "0" | "0.0") => Some(0),
        Some(serde_json::Value::String(s)) => s.parse::<i64>().ok().filter(|n| n.to_string() == *s),
        _ => None,
    };
    let prior_lineage = snapshot
        .get(3)
        .and_then(serde_json::Value::as_str)
        .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok());
    let mut expected = request.expected().clone();
    expected.phase = "finalizing".into();
    let sha1 = |s: &str| sha1_smol::Sha1::from(s.as_bytes()).digest().to_string();
    result.state == expected
        && result.continuation.is_none()
        && crate::continuation::valid_lineage(result)
        && result.lineage
            == prior_lineage.as_ref().and_then(|r| {
                r.get("result")
                    .and_then(|v| v.get("lineage"))
                    .and_then(|v| serde_json::from_value(v.clone()).ok())
            })
        && result.result_version
            == prior_lineage.as_ref().and_then(|r| {
                r.get("result")
                    .and_then(|v| v.get("result_version"))
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|n| u32::try_from(n).ok())
            })
        && result.item_sha1.as_deref() == Some(sha1(raw).as_str())
        && result.generation == item.get("genID").and_then(serde_json::Value::as_u64)
        && started == Some(result.started_at_ms)
        && result.terminal
            == Some(TerminalResultV1 {
                v: 1,
                sha256: m.sha256.clone(),
                sha1: sha1(&m.payload),
                finished_at_ms: m.finished_at_ms,
            })
}
