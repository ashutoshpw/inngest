//! Inactive Retry preparation inputs. These facts do not grant HTTP or send authority.

/// The disposition whose queue attempt semantics are applied by Retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryReason {
    Request,
    StepError,
    Infrastructure,
}

/// Caller-observed data; the owner and captured state supply queue identity,
/// attempt, generation, and all release effects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryFacts {
    pub reason: RetryReason,
    pub requested_at_ms: i64,
    /// The accepted single-op generator request version, if one was observed.
    /// Metadata size is owned by separate Go paths and is not a Retry input.
    pub negotiated_request_version: Option<i64>,
}

use crate::{operation::OperationError, schedule::ScheduleSource};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetryMutationV1 {
    pub v: u32,
    pub reason: String,
    pub requested_at_ms: i64,
    pub prepared_at_ms: i64,
    pub due_at_ms: i64,
    pub old_attempt: u32,
    pub next_attempt: u32,
    pub old_generation: u32,
    pub next_generation: u32,
    pub negotiated_rv: Option<i64>,
    pub requeue_raw: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Identifier {
    #[serde(rename = "runID")]
    run: String,
    #[serde(rename = "wID")]
    function: String,
    wv: u32,
    #[serde(rename = "evtID")]
    event: String,
    #[serde(rename = "eventIDs")]
    events: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    key: String,
    #[serde(rename = "aID")]
    account: String,
    #[serde(rename = "wsID")]
    env: String,
    #[serde(rename = "appID")]
    app: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pf: Option<i64>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Edge {
    incoming: String,
    outgoing: String,
    /// Go Edge.IncomingGeneratorStep; a retried planned step keeps its target.
    #[serde(default, rename = "gen", skip_serializing_if = "Option::is_none")]
    generator: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    edge: Edge,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Item {
    #[serde(rename = "groupID")]
    group: String,
    #[serde(rename = "wsID")]
    env: String,
    kind: String,
    identifier: Identifier,
    atts: u32,
    #[serde(rename = "maxAtts")]
    max: u32,
    payload: Payload,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    metadata: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pf: Option<i64>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueueItem {
    id: String,
    // Historical queue JSON may contain this unknown Go QueueItem field.
    // Go's decoder discards it before Requeue marshals the typed item.
    #[serde(rename = "jobID", default, skip_serializing)]
    legacy_job_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pt: i64,
    at: i64,
    wt: i64,
    #[serde(rename = "wfID")]
    function: String,
    #[serde(rename = "wsID")]
    env: String,
    #[serde(rename = "leaseID", default, skip_serializing_if = "Option::is_none")]
    lease: Option<String>,
    #[serde(rename = "genID")]
    generation: u32,
    data: Item,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    rf: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    rat: i64,
    eat: i64,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    sc: u32,
}
fn is_zero_i64(n: &i64) -> bool {
    *n == 0
}
fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}

pub(crate) fn keys(base: &mut Vec<String>, run: &str, function: &str, account: &str, kind: &str) {
    let backlog = format!(
        "fn:{function}{}",
        if kind == "start" { ":start" } else { "" }
    );
    base.extend([
        "{queue}:shadows".into(),
        "{queue}:backlogs".into(),
        format!("{{queue}}:backlog:sorted:{backlog}"),
        format!("{{queue}}:shadow:sorted:{function}"),
        "{queue}:shadow:sorted".into(),
        "{queue}:accounts:shadows:sorted".into(),
        format!("{{queue}}:accounts:{account}:shadows:sorted"),
        format!("{{queue}}:normalize:partition:{function}:sorted"),
        format!("{{queue}}:singleton-run:{run}"),
        format!("{{queue}}:backlog:sorted:fn:{function}"),
    ]);
}

pub(crate) fn build(
    raw: &str,
    source: &ScheduleSource,
    facts: RetryFacts,
    now: i64,
) -> Result<RetryMutationV1, OperationError> {
    let fail = || OperationError::InvalidCatalog;
    // A confirmed claim re-encodes its item through cjson before an owner can
    // prepare Retry, so duplicate keys and number spelling cannot survive here.
    let mut item: QueueItem = serde_json::from_str(raw).map_err(|_| fail())?;
    let _ = item.legacy_job_id.take();
    if !matches!(item.data.kind.as_str(), "start" | "edge" | "edge-error")
        || item.generation == 0
        || item.generation >= i32::MAX as u32
        || item.data.atts > i32::MAX as u32
        || item.data.max == 0
        || item.data.pf.unwrap_or(0) != source.function().priority()
        || item.data.identifier.pf.unwrap_or(0) != source.function().priority()
        || item.data.metadata.keys().any(|k| k != "user-otel-ctx")
        || !(315_532_800_000..=4_102_444_770_000).contains(&now)
        || !(1..=4_102_444_800_000).contains(&facts.requested_at_ms)
    {
        return Err(fail());
    }
    if facts
        .negotiated_request_version
        .is_some_and(|v| !(-1..=i32::MAX as i64).contains(&v))
        || (facts.negotiated_request_version.is_some() && facts.reason != RetryReason::StepError)
    {
        return Err(fail());
    }
    let old_attempt = item.data.atts;
    let next_attempt = match facts.reason {
        RetryReason::Infrastructure => old_attempt,
        _ => old_attempt.checked_add(1).ok_or_else(fail)?,
    };
    let max = source.function().retries.checked_add(1).ok_or_else(fail)?;
    if facts.reason != RetryReason::Infrastructure && next_attempt >= max {
        return Err(fail());
    }
    let old_generation = item.generation;
    item.generation = item.generation.checked_add(1).ok_or_else(fail)?;
    item.data.atts = next_attempt;
    item.data.max = max;
    if item.data.kind == "start" {
        item.data.payload.edge.incoming = source.function().step_id.clone();
        item.data.payload.edge.outgoing = "$trigger".into();
    }
    item.pt = 0;
    item.lease = None;
    item.rf.clear();
    item.rat = 0;
    item.eat = now;
    let due = now.max(facts.requested_at_ms);
    item.at = due;
    item.wt = due;
    let bytes = crate::enqueue::encode(&item);
    if bytes.len() > 262144 {
        return Err(fail());
    }
    Ok(RetryMutationV1 {
        v: 1,
        reason: match facts.reason {
            RetryReason::Request => "request",
            RetryReason::StepError => "step_error",
            RetryReason::Infrastructure => "infrastructure",
        }
        .into(),
        requested_at_ms: facts.requested_at_ms,
        prepared_at_ms: now,
        due_at_ms: due,
        old_attempt,
        next_attempt,
        old_generation,
        next_generation: item.generation,
        negotiated_rv: facts.negotiated_request_version,
        requeue_raw: String::from_utf8(bytes).map_err(|_| fail())?,
    })
}

pub(crate) fn validate_capture(p: &[serde_json::Value]) -> bool {
    use serde_json::Value;
    if p.len() != 12
        || p[0] != 6
        || p[1].as_array().is_none_or(|v| v.len() != 23)
        || p[2].as_array().is_none_or(|v| v.len() != 18)
        || p[6].as_array().is_none_or(|v| v.len() != 5)
        || p[7].as_array().is_none_or(|v| v.len() != 8)
        || p[9].as_array().is_none_or(|v| v.len() != 3)
    {
        return false;
    }
    let Some(x) = p[11].as_object() else {
        return false;
    };
    let names = [
        "v",
        "md",
        "metadata_fields",
        "unsupported",
        "unsupported_counts",
        "refusal",
    ];
    if x.len() != names.len()
        || names.iter().any(|k| !x.contains_key(*k))
        || x["v"] != 6
        || x["refusal"] != false
        || x["metadata_fields"] != "16"
    {
        return false;
    }
    let Some(md) = x["md"].as_array().filter(|a| a.len() == 16) else {
        return false;
    };
    if !md.iter().enumerate().all(|(i, v)| {
        v == false
            || v.as_str()
                .is_some_and(|s| s.len() <= if i == 0 || i == 6 { 262144 } else { 128 })
    }) {
        return false;
    }
    if md[1] != "5" || md[11] == "1" || md[11] == "true" {
        return false;
    }
    if x["unsupported"]
        .as_array()
        .is_none_or(|a| a.len() != 10 || a.iter().any(|v| v != &Value::Bool(false)))
        || x["unsupported_counts"]
            .as_array()
            .is_none_or(|a| a.len() != 4 || a.iter().any(|v| v != "0"))
    {
        return false;
    }
    true
}
