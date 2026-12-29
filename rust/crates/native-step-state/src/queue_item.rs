//! Go's stored queue item, ported from `pkg/execution/queue/item.go`. Field
//! order and omission rules follow the Go structs, so an encoded item is the
//! bytes Go's `json.Marshal` writes.

use crate::{
    pause_store::Pause,
    run_state::{CustomConcurrency, Identifier, Semaphore, base36},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use std::collections::BTreeMap;
use ulid::Ulid;
use xxhash_rust::xxh64::xxh64;

/// Go `queue.Kind*`, the kinds this module treats specially.
pub const KIND_START: &str = "start";
pub const KIND_EDGE: &str = "edge";
pub const KIND_EDGE_ERROR: &str = "edge-error";
pub const KIND_SLEEP: &str = "sleep";
pub const KIND_PAUSE: &str = "pause";
/// Go queue.KindCancel, used by delayed start/finish timeout jobs.
pub const KIND_CANCEL: &str = "cancel";

pub const NIL_UUID: &str = "00000000-0000-0000-0000-000000000000";

/// Go `consts.FutureAtLimit`.
const FUTURE_AT_LIMIT_MS: i64 = 2_000;

/// Go `queue.HashID` and `util.XXHash` of a string.
pub fn hash_id(id: &str) -> String {
    base36(xxh64(id.as_bytes(), 0))
}

/// The millisecond time of a ULID; 0 when it cannot be parsed, as Go's zero
/// ULID.
pub(crate) fn ulid_ms(id: &str) -> i64 {
    Ulid::from_string(id).map_or(0, |id| id.timestamp_ms() as i64)
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

/// Go `enums.ParallelMode`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParallelMode {
    #[default]
    None,
    Wait,
    Race,
}
impl ParallelMode {
    fn is_none(&self) -> bool {
        *self == Self::None
    }
}

/// Go `queue.Throttle`; the unhashed key is never stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Throttle {
    #[serde(rename = "k")]
    pub key: String,
    #[serde(rename = "l")]
    pub limit: i64,
    #[serde(rename = "b")]
    pub burst: i64,
    /// Seconds.
    #[serde(rename = "p")]
    pub period: i64,
    #[serde(rename = "keh")]
    pub key_expression_hash: String,
}

/// Go `enums.SingletonMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SingletonMode {
    Skip,
    Cancel,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Singleton {
    #[serde(rename = "k")]
    pub key: String,
    #[serde(rename = "m")]
    pub mode: SingletonMode,
}

/// Go `inngest.Edge`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Edge {
    pub incoming: String,
    #[serde(rename = "gen", default, skip_serializing_if = "String::is_empty")]
    pub generator_step: String,
    #[serde(rename = "gen_name", default, skip_serializing_if = "String::is_empty")]
    pub generator_step_name: String,
    pub outgoing: String,
}

/// Go `queue.PayloadEdge`, the payload of start, edge, sleep and edge-error
/// items.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PayloadEdge {
    pub edge: Edge,
}

/// Go `queue.PayloadPauseTimeout`, the payload of a wait/invoke timeout item.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PayloadPauseTimeout {
    #[serde(rename = "pauseID")]
    pub pause_id: String,
    pub pause: Pause,
}

/// Go `queue.Item`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Item {
    /// Deduplicates enqueues. Not stored; `load` sets it to the item ID.
    #[serde(skip)]
    pub job_id: Option<String>,
    #[serde(rename = "groupID", default, skip_serializing_if = "String::is_empty")]
    pub group_id: String,
    #[serde(rename = "wsID")]
    pub env_id: String,
    pub kind: String,
    pub identifier: Identifier,
    #[serde(rename = "atts")]
    pub attempt: i64,
    #[serde(rename = "maxAtts", default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<i64>,
    /// Its shape depends on `kind`; see `PayloadEdge`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Box<RawValue>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, Value>,
    #[serde(rename = "qn", default, skip_serializing_if = "Option::is_none")]
    pub queue_name: Option<String>,
    #[serde(rename = "runinfo", default, skip_serializing_if = "Option::is_none")]
    pub run_info: Option<Box<RawValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throttle: Option<Throttle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub singleton: Option<Singleton>,
    #[serde(rename = "cck", default, skip_serializing_if = "Vec::is_empty")]
    pub concurrency_keys: Vec<CustomConcurrency>,
    #[serde(rename = "pf", default, skip_serializing_if = "Option::is_none")]
    pub priority_factor: Option<i64>,
    #[serde(rename = "pm", default, skip_serializing_if = "ParallelMode::is_none")]
    pub parallel_mode: ParallelMode,
    #[serde(rename = "pck", default, skip_serializing_if = "Option::is_none")]
    pub parallel_coalesce_key: Option<String>,
    #[serde(rename = "sem", default, skip_serializing_if = "Vec::is_empty")]
    pub semaphores: Vec<Semaphore>,
}
impl Item {
    /// Go `decodePayloadForKind` for edge kinds: a payload read back from cjson
    /// is in table order, and Go writes it in struct order again.
    pub(crate) fn normalize_payload(&mut self) -> Result<(), serde_json::Error> {
        if !matches!(
            self.kind.as_str(),
            KIND_START | KIND_EDGE | KIND_SLEEP | KIND_EDGE_ERROR
        ) {
            return Ok(());
        }
        if let Some(payload) = &mut self.payload {
            let typed: PayloadEdge = serde_json::from_str(payload.get())?;
            *payload = serde_json::value::to_raw_value(&typed)?;
        }
        Ok(())
    }

    /// Go `GetConcurrencyKeys`: the identifier's (deprecated) keys win.
    pub fn effective_concurrency_keys(&self) -> &[CustomConcurrency] {
        if self.identifier.concurrency_keys.is_empty() {
            &self.concurrency_keys
        } else {
            &self.identifier.concurrency_keys
        }
    }

    /// Go `GetPriorityFactor`, in milliseconds.
    pub fn priority_factor_ms(&self) -> i64 {
        match self.kind.as_str() {
            KIND_START | KIND_EDGE | KIND_EDGE_ERROR => self
                .priority_factor
                .or(self.identifier.priority_factor)
                .map_or(0, |factor| factor.saturating_mul(1000)),
            _ => 0,
        }
    }
}

/// Go `queue.QueueItem`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueueItem {
    pub id: String,
    #[serde(rename = "pt", default, skip_serializing_if = "is_zero")]
    pub earliest_peek_time: i64,
    #[serde(rename = "at")]
    pub at_ms: i64,
    #[serde(rename = "wt")]
    pub wall_time_ms: i64,
    #[serde(rename = "wfID")]
    pub function_id: String,
    #[serde(rename = "wsID")]
    pub env_id: String,
    #[serde(rename = "leaseID", default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    /// Bumped by every requeue, fencing stale dispatches.
    #[serde(rename = "genID", default, skip_serializing_if = "is_zero")]
    pub generation_id: i64,
    pub data: Item,
    /// Set only for system queues.
    #[serde(rename = "queueID", default, skip_serializing_if = "Option::is_none")]
    pub queue_name: Option<String>,
    /// Nanoseconds, Go's `time.Duration`.
    #[serde(rename = "ip", default, skip_serializing_if = "Option::is_none")]
    pub idempotency_period: Option<i64>,
    #[serde(rename = "rf", default, skip_serializing_if = "String::is_empty")]
    pub refilled_from: String,
    #[serde(rename = "rat", default, skip_serializing_if = "is_zero")]
    pub refilled_at: i64,
    #[serde(rename = "eat")]
    pub enqueued_at: i64,
    #[serde(rename = "sc", default, skip_serializing_if = "is_zero")]
    pub scavenge_count: i64,
    #[serde(rename = "cl", default, skip_serializing_if = "Option::is_none")]
    pub capacity_lease: Option<Box<RawValue>>,
}
impl QueueItem {
    /// Go `QueueItem.Score`: run steps are ordered by when their run started,
    /// unless the item is for the future.
    pub fn score(&self, now_ms: i64) -> i64 {
        let promotable = matches!(
            self.data.kind.as_str(),
            KIND_START | KIND_SLEEP | KIND_EDGE | KIND_PAUSE | KIND_EDGE_ERROR
        );
        if !promotable || self.at_ms > now_ms + FUTURE_AT_LIMIT_MS {
            return self.at_ms;
        }
        match ulid_ms(&self.data.identifier.run_id) {
            0 => self.at_ms,
            started => started - self.data.priority_factor_ms(),
        }
    }

    /// Score a capacity retry as ready while preserving the same run-age and
    /// priority ordering used by an ordinary queue scan. Capacity wakeups may
    /// advance a retry's due time, but must not move it ahead of higher scored
    /// work that arrived while it was waiting.
    pub(crate) fn capacity_wake_score(&self, now_ms: i64) -> i64 {
        let promotable = matches!(
            self.data.kind.as_str(),
            KIND_START | KIND_SLEEP | KIND_EDGE | KIND_PAUSE | KIND_EDGE_ERROR
        );
        if !promotable {
            return now_ms;
        }
        match ulid_ms(&self.data.identifier.run_id) {
            0 => now_ms,
            started => started - self.data.priority_factor_ms(),
        }
    }

    pub fn is_leased(&self, now_ms: i64) -> bool {
        self.lease_id
            .as_deref()
            .is_some_and(|lease| ulid_ms(lease) > now_ms)
    }

    /// The ID of Go's `ItemShadowPartition`: the queue this item is leased from.
    pub(crate) fn shadow_partition_id(&self) -> &str {
        if let Some(queue) = &self.queue_name {
            return queue;
        }
        let function = &self.data.identifier.function_id;
        if function.is_empty() || function == NIL_UUID {
            &self.function_id
        } else {
            function
        }
    }

    /// The ID of Go's `ItemBacklog`.
    pub(crate) fn backlog_id(&self) -> String {
        if let Some(queue) = &self.queue_name {
            return format!("system:{queue}");
        }
        let mut id = format!("fn:{}", self.function_id);
        if self.data.kind == KIND_START {
            id.push_str(":start");
            if let Some(throttle) = &self.data.throttle {
                id.push_str(&format!(
                    ":t<{}:{}>",
                    throttle.key_expression_hash, throttle.key
                ));
            }
        }
        for (index, key) in self.data.effective_concurrency_keys().iter().enumerate() {
            id.push_str(&format!(
                ":c{}<{}:{}>",
                index + 1,
                key.hash,
                hash_id(&key.key)
            ));
        }
        id
    }
}

#[cfg(test)]
mod tests {
    use super::{Item, QueueItem};
    use crate::run_state::Identifier;
    use ulid::Ulid;

    fn capacity_retry(run_at_ms: i64, priority_seconds: i64, now_ms: i64) -> QueueItem {
        QueueItem {
            at_ms: now_ms + 30_000,
            data: Item {
                kind: "start".into(),
                identifier: Identifier {
                    run_id: Ulid::from_parts(run_at_ms as u64, 0).to_string(),
                    priority_factor: Some(priority_seconds),
                    ..Identifier::default()
                },
                priority_factor: Some(priority_seconds),
                ..Item::default()
            },
            ..QueueItem::default()
        }
    }

    #[test]
    fn capacity_wake_score_preserves_sorted_priority_for_future_retries() {
        let now = 20_000;
        let tied_low = capacity_retry(10_000, -1, now);
        let normal = capacity_retry(11_000, 0, now);
        let low = capacity_retry(10_500, -1, now);
        let high = capacity_retry(12_000, 600, now);

        assert_eq!(tied_low.capacity_wake_score(now), 11_000);
        assert_eq!(normal.capacity_wake_score(now), 11_000);
        assert_eq!(
            tied_low.capacity_wake_score(now),
            normal.capacity_wake_score(now)
        );

        let high_score = high.capacity_wake_score(now);
        let normal_score = normal.capacity_wake_score(now);
        let low_score = low.capacity_wake_score(now);
        assert_eq!(high_score, -588_000);
        assert_eq!(normal_score, 11_000);
        assert_eq!(low_score, 11_500);
        assert!(
            high_score < normal_score && normal_score < low_score,
            "priority scores must order high, normal, then low work"
        );
    }
}
