// Source baseline: inngest PR22, Git a22468200, src/enqueue.rs; source notices retained.
use crate::{PreparationError, PreparedStep, StateConfig, json};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};

#[derive(Deserialize)]
pub enum QueueMode {
    Partition,
    Key,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct QueueConfig {
    pub prefix: String,
    pub mode: QueueMode,
}

/// Only ordinary single-StepRun discovery is representable. Unknown descriptors
/// (parallel, constraints, routing, normalization, leases, etc.) fail decoding.
/// Trace/carrier generation remains the host's responsibility.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DiscoveryConfig {
    pub queue: QueueConfig,
    pub save_completed: bool,
    pub has_pending: bool,
    pub idempotency_key: String,
    pub incoming: String,
    pub group_id: String,
    pub carrier: Option<String>,
    pub now_ms: i64,
    pub priority_factor: Option<i64>,
    pub identifier_priority_factor: Option<i64>,
    pub max_attempts: Option<u32>,
    pub function_version: u32,
    pub event_id: String,
    pub event_ids: Vec<String>,
}

/// Which follow-up item of a generator opcode is being encoded.
#[derive(Clone, Copy)]
pub(crate) enum Successor<'a> {
    /// The edge that replays the function after a step is saved (Go
    /// maybeEnqueueDiscoveryStep / handleStepFailed / handleGeneratorSleep).
    Next,
    /// Go handleGeneratorStepPlanned: asks the SDK to run one planned step.
    /// `parent_outgoing` keeps Go's `Outgoing: edge.Outgoing`.
    Planned { parent_outgoing: &'a str },
    /// A sleep or waitForEvent of a parallel batch. Its step stays pending
    /// until the item is claimed (or the pause is resumed). Go enqueues
    /// KindSleep / KindPause items here.
    Parked { suffix: &'static str },
}

/// Pure encoding inputs. Save/pending admission stays with the legacy caller;
/// the atomic Continue caller determines those effects from its store capture.
pub(crate) struct DiscoveryEncoding<'a> {
    pub queue: &'a QueueConfig,
    pub idempotency_key: &'a str,
    pub incoming: &'a str,
    pub group_id: &'a str,
    pub carrier: Option<&'a str>,
    pub now_ms: i64,
    pub priority_factor: Option<i64>,
    pub identifier_priority_factor: Option<i64>,
    pub max_attempts: Option<u32>,
    pub function_version: u32,
    pub event_id: &'a str,
    pub event_ids: &'a [String],
    /// Go queue.Enqueue `at` for a delayed item (sleep): the item's at, wall
    /// time and score become this time instead of `now_ms`.
    pub run_at_ms: Option<i64>,
    /// Keeps a runnable item (at/wall time are `now_ms`) out of the ready scan
    /// until this time by using it as the score and pointer (WaitForEvent).
    pub hold_until_ms: Option<i64>,
    pub successor: Successor<'a>,
}

pub struct EnqueueRequest {
    pub(crate) keys: Vec<String>,
    pub(crate) args: Vec<Vec<u8>>,
    pub(crate) stored_id: String,
}

pub(crate) fn ulid_time(value: &str) -> Option<i64> {
    if value.len() != 26 || value.as_bytes()[0] > b'7' {
        return None;
    }
    let mut timestamp = 0_i64;
    for (i, c) in value.bytes().enumerate() {
        let digit = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"
            .iter()
            .position(|v| *v == c)?;
        if i < 10 {
            timestamp = timestamp * 32 + digit as i64;
        }
    }
    Some(timestamp)
}
pub(crate) fn hash_id(logical: &str) -> String {
    let mut value = xxhash_rust::xxh64::xxh64(logical.as_bytes(), 0);
    let mut digits = Vec::new();
    loop {
        digits.push(b"0123456789abcdefghijklmnopqrstuvwxyz"[(value % 36) as usize]);
        value /= 36;
        if value == 0 {
            break;
        }
    }
    digits.reverse();
    String::from_utf8(digits).unwrap()
}
pub(crate) fn encode(value: &impl Serialize) -> Vec<u8> {
    // Go's encoding/json also HTML-escapes string fields. No response data is
    // decoded here; its separate preparation owner preserves raw numeric bytes.
    json::compact(&serde_json::to_vec(value).unwrap()).unwrap()
}

// Declaration order follows the existing Go persistence contract.
#[derive(Serialize)]
struct Identifier<'a> {
    #[serde(rename = "runID")]
    run: &'a str,
    #[serde(rename = "wID")]
    function: &'a str,
    wv: u32,
    #[serde(rename = "evtID")]
    event: &'a str,
    #[serde(rename = "eventIDs")]
    events: &'a [String],
    #[serde(rename = "aID")]
    account: &'a str,
    #[serde(rename = "wsID")]
    env: &'a str,
    #[serde(rename = "appID")]
    app: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pf: Option<i64>,
}
#[derive(Serialize)]
struct Edge<'a> {
    incoming: &'a str,
    outgoing: &'a str,
    /// Go Edge.IncomingGeneratorStep: the planned step this item asks the SDK
    /// to run.
    #[serde(rename = "gen", skip_serializing_if = "Option::is_none")]
    generator: Option<&'a str>,
}
#[derive(Serialize)]
struct Payload<'a> {
    edge: Edge<'a>,
}
#[derive(Serialize)]
struct Item<'a> {
    #[serde(rename = "groupID", skip_serializing_if = "str::is_empty")]
    group: &'a str,
    #[serde(rename = "wsID")]
    env: &'a str,
    kind: &'static str,
    identifier: Identifier<'a>,
    atts: u32,
    #[serde(rename = "maxAtts", skip_serializing_if = "Option::is_none")]
    max: Option<u32>,
    payload: Payload<'a>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    metadata: BTreeMap<&'static str, &'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pf: Option<i64>,
}
#[derive(Serialize)]
struct QueueItem<'a> {
    id: &'a str,
    at: i64,
    wt: i64,
    #[serde(rename = "wfID")]
    function: &'a str,
    #[serde(rename = "wsID")]
    env: &'a str,
    #[serde(rename = "genID")]
    generation: u32,
    data: Item<'a>,
    eat: i64,
}
#[derive(Serialize)]
struct Partition<'a> {
    id: &'a str,
    wid: &'a str,
    #[serde(rename = "aID")]
    account: &'a str,
    last: i64,
    #[serde(rename = "forceAtMS")]
    force: i64,
}
#[derive(Serialize)]
struct Shadow<'a> {
    id: &'a str,
    fv: u32,
    fid: &'a str,
    eid: &'a str,
    aid: &'a str,
}
#[derive(Serialize)]
struct Backlog<'a> {
    id: &'a str,
    sid: &'a str,
    #[serde(skip_serializing_if = "is_zero")]
    fv: u32,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

// Adapted selectively from preserved donor enqueue.rs StartConfig/start_with_clock.
// Initial enqueue only; donor worker/fencing code is deliberately not imported.
pub(crate) struct StartConfig<'a> {
    pub queue: &'a QueueConfig,
    pub identity: &'a crate::RunIdentity,
    pub event_id: &'a str,
    pub effective_event_id: &'a str,
    pub function_version: u32,
    pub group_id: &'a str,
    pub carrier: &'a str,
    pub scheduled_at_ms: i64,
    pub max_attempts: u32,
    /// Go Function.RunPriorityFactor, in seconds.
    pub priority_factor: i64,
}

impl EnqueueRequest {
    pub(crate) fn start_with_clock(
        d: &StartConfig<'_>,
        clock: &mut impl FnMut() -> Result<Duration, PreparationError>,
    ) -> Result<Self, PreparationError> {
        let id = d.identity;
        if !id.valid()
            || d.queue.prefix.is_empty()
            || d.queue.prefix.contains(['{', '}'])
            || ulid_time(d.event_id).is_none()
            || d.function_version == 0
            || !crate::schedule::canonical_uuid(d.group_id)
            || d.scheduled_at_ms <= 0
            || d.max_attempts == 0
        {
            return Err(PreparationError::InvalidConfiguration);
        }

        // Schedule's default idempotency key is XXH64(function ID) followed by
        // XXH64(effective event ID), then the queue hashes the function-prefixed
        // job ID a second time for its stored Redis field.
        let logical_key = format!(
            "{}-{}",
            hash_id(&id.function_id),
            hash_id(d.effective_event_id)
        );
        let stored_id = hash_id(&format!("{}:{logical_key}", id.function_id));
        let run_start = ulid_time(&id.run_id).ok_or(PreparationError::InvalidConfiguration)?;
        let at_ms = d.scheduled_at_ms.max(run_start);
        // Go GetPriorityFactor: seconds -> milliseconds. QueueItem.Score takes it
        // off the run start time, and Enqueue then takes it off AtMS.
        let priority = d
            .priority_factor
            .checked_mul(1000)
            .ok_or(PreparationError::InvalidConfiguration)?;

        // Mirror QueueItem.Score's two-second future gate using the producer's
        // first clock sample.
        let producer = clock()?;
        let producer_ms = i64::try_from(producer.as_millis())
            .map_err(|_| PreparationError::InvalidConfiguration)?;
        let score_ms = if run_start == 0 || at_ms > producer_ms.saturating_add(2_000) {
            at_ms
        } else {
            run_start
                .checked_sub(priority)
                .ok_or(PreparationError::InvalidConfiguration)?
        };

        // EnqueueItem samples time after receiving the score. An already-due
        // FIFO score moves WallTime and the partition pointer to enqueue time;
        // a future event keeps its requested wall time and score.
        let enqueued = clock()?;
        let enqueued_ms = i64::try_from(enqueued.as_millis())
            .map_err(|_| PreparationError::InvalidConfiguration)?;
        let before_enqueue = i128::from(score_ms) * 1_000_000 < enqueued.as_nanos() as i128;
        let pointer_ms = if before_enqueue {
            i64::try_from(clock()?.as_millis())
                .map_err(|_| PreparationError::InvalidConfiguration)?
        } else {
            score_ms
        };
        let stored_at_ms = at_ms
            .checked_sub(priority)
            .ok_or(PreparationError::InvalidConfiguration)?;
        if [stored_at_ms, score_ms, enqueued_ms, pointer_ms]
            .iter()
            .any(|value| value.unsigned_abs() > (1_u64 << 53) - 1)
        {
            return Err(PreparationError::InvalidConfiguration);
        }

        let event_ids = [d.event_id.to_owned()];
        let item = encode(&QueueItem {
            id: &stored_id,
            at: stored_at_ms,
            wt: if before_enqueue { enqueued_ms } else { at_ms },
            function: &id.function_id,
            env: &id.env_id,
            generation: 1,
            eat: enqueued_ms,
            data: Item {
                group: d.group_id,
                env: &id.env_id,
                kind: "start",
                atts: 0,
                max: Some(d.max_attempts),
                identifier: Identifier {
                    run: &id.run_id,
                    function: &id.function_id,
                    wv: d.function_version,
                    event: d.event_id,
                    events: &event_ids,
                    account: &id.account_id,
                    env: &id.env_id,
                    app: &id.app_id,
                    pf: Some(d.priority_factor),
                },
                payload: Payload {
                    edge: Edge {
                        incoming: "$trigger",
                        outgoing: "",
                        generator: None,
                    },
                },
                metadata: BTreeMap::from([("user-otel-ctx", d.carrier)]),
                pf: Some(d.priority_factor),
            },
        });
        let partition = encode(&Partition {
            id: &id.function_id,
            wid: &id.function_id,
            account: &id.account_id,
            last: 0,
            force: 0,
        });
        let key_mode = matches!(d.queue.mode, QueueMode::Key);
        let backlog_id = if key_mode {
            format!("fn:{}", id.function_id)
        } else {
            String::new()
        };
        let shadow_id = if key_mode {
            id.function_id.as_str()
        } else {
            ""
        };
        let backlog_key = if key_mode { backlog_id.as_str() } else { "-" };
        let normalize = if key_mode {
            format!("partition:{}:sorted", id.function_id)
        } else {
            "-".into()
        };
        let suffixes = [
            "queue:item".into(),
            "partition:item".into(),
            "partition:sorted".into(),
            "accounts:sorted".into(),
            format!("accounts:{}:partition:sorted", id.account_id),
            format!("queue:seen:{stored_id}"),
            format!("queue:sorted:{}", id.function_id),
            format!("backlog:sorted:{backlog_key}"),
            "backlogs".into(),
            "shadow:sorted".into(),
            format!("shadow:sorted:{shadow_id}"),
            "shadows".into(),
            "accounts:shadows:sorted".into(),
            format!("accounts:{}:shadows:sorted", id.account_id),
            "backlog:sorted:-".into(),
            format!("normalize:{normalize}"),
            format!("normalize:accounts:{}:sorted", id.account_id),
            "normalize:sorted".into(),
            format!("singleton-run:{}", id.run_id),
            "singleton:-".into(),
            format!("idx:run:{}", id.run_id),
            format!("queue:status:{}:start", id.function_id),
        ];
        let keys = suffixes
            .iter()
            .map(|suffix| format!("{{{}}}:{suffix}", d.queue.prefix))
            .collect();
        let shadow = if key_mode {
            encode(&Shadow {
                id: shadow_id,
                fv: d.function_version,
                fid: &id.function_id,
                eid: &id.env_id,
                aid: &id.account_id,
            })
        } else {
            br#"{"fv":0}"#.to_vec()
        };
        let backlog = if key_mode {
            encode(&Backlog {
                fv: d.function_version,
                id: &backlog_id,
                sid: shadow_id,
            })
        } else {
            b"{}".to_vec()
        };
        let args = vec![
            item,
            stored_id.as_bytes().to_vec(),
            score_ms.to_string().into_bytes(),
            pointer_ms.div_euclid(1000).to_string().into_bytes(),
            enqueued_ms.to_string().into_bytes(),
            partition,
            id.function_id.as_bytes().to_vec(),
            id.account_id.as_bytes().to_vec(),
            id.run_id.as_bytes().to_vec(),
            if key_mode {
                b"1".to_vec()
            } else {
                b"0".to_vec()
            },
            shadow,
            backlog,
            backlog_id.into_bytes(),
            vec![],
        ];
        Ok(Self {
            keys,
            args,
            stored_id,
        })
    }

    /// The caller must have completed native save first and supply its
    /// authoritative pending result. This is not a state reservation or an
    /// atomic save+enqueue operation. Preparation/admission precedes all I/O.
    pub fn new(
        state: &StateConfig,
        step: &PreparedStep,
        d: &DiscoveryConfig,
    ) -> Result<Self, PreparationError> {
        Self::with_clock(state, step, d, &mut || {
            // Retain standalone clock admission after state/eligibility checks.
            if ulid_time(&state.identity.run_id).is_some_and(|start| start > d.now_ms) {
                return Err(PreparationError::InvalidConfiguration);
            }
            Ok(Duration::from_millis(
                u64::try_from(d.now_ms).map_err(|_| PreparationError::InvalidConfiguration)?,
            ))
        })
    }

    // The response owner supplies its own clock, sampled at the corresponding
    // producer and Redis binding sites. The standalone API stays explicit-clock.
    pub(crate) fn with_clock(
        state: &StateConfig,
        step: &PreparedStep,
        d: &DiscoveryConfig,
        clock: &mut impl FnMut() -> Result<Duration, PreparationError>,
    ) -> Result<Self, PreparationError> {
        state.keys()?;
        if !d.save_completed || d.has_pending || d.event_ids.len() > 1 {
            return Err(PreparationError::Ineligible);
        }
        Self::encode_discovery(
            state,
            step,
            &DiscoveryEncoding {
                queue: &d.queue,
                idempotency_key: &d.idempotency_key,
                incoming: &d.incoming,
                group_id: &d.group_id,
                carrier: d.carrier.as_deref(),
                now_ms: d.now_ms,
                priority_factor: d.priority_factor,
                identifier_priority_factor: d.identifier_priority_factor,
                max_attempts: d.max_attempts,
                function_version: d.function_version,
                event_id: &d.event_id,
                event_ids: &d.event_ids,
                run_at_ms: None,
                hold_until_ms: None,
                successor: Successor::Next,
            },
            clock,
        )
    }

    pub(crate) fn encode_discovery(
        state: &StateConfig,
        step: &PreparedStep,
        d: &DiscoveryEncoding<'_>,
        clock: &mut impl FnMut() -> Result<Duration, PreparationError>,
    ) -> Result<Self, PreparationError> {
        Self::encode_discovery_kind(state, step, d, clock, false)
    }
    pub(crate) fn encode_error_discovery(
        state: &StateConfig,
        step: &PreparedStep,
        d: &DiscoveryEncoding<'_>,
        clock: &mut impl FnMut() -> Result<Duration, PreparationError>,
    ) -> Result<Self, PreparationError> {
        Self::encode_discovery_kind(state, step, d, clock, true)
    }
    fn encode_discovery_kind(
        state: &StateConfig,
        step: &PreparedStep,
        d: &DiscoveryEncoding<'_>,
        clock: &mut impl FnMut() -> Result<Duration, PreparationError>,
        error: bool,
    ) -> Result<Self, PreparationError> {
        state.keys()?;
        if d.event_ids.len() > 1 {
            return Err(PreparationError::Ineligible);
        }
        if d.queue.prefix.is_empty()
            || d.queue.prefix.contains(['{', '}'])
            || d.incoming.is_empty()
            || d.now_ms <= 0
            || ulid_time(d.event_id).is_none()
            || d.event_ids.is_empty()
            || d.event_ids.iter().any(|id| ulid_time(id).is_none())
            || d.event_ids[0] != d.event_id
            || state.identity.function_id == "00000000-0000-0000-0000-000000000000"
        {
            return Err(PreparationError::InvalidConfiguration);
        }
        let id = &state.identity;
        // Go GetPriorityFactor applies to start/edge items only. A step held
        // for a time (the native sleep and wait successors, Go KindSleep and
        // pause timeouts) keeps its wake time, so the factor never moves it.
        let timed = d.run_at_ms.is_some() || d.hold_until_ms.is_some();
        let priority = if timed {
            0
        } else {
            d.priority_factor
                .or(d.identifier_priority_factor)
                .unwrap_or(0)
                .checked_mul(1000)
                .ok_or(PreparationError::InvalidConfiguration)?
        };
        let run_at = d.run_at_ms.unwrap_or(d.now_ms);
        if run_at < d.now_ms {
            return Err(PreparationError::InvalidConfiguration);
        }
        let at = run_at
            .checked_sub(priority)
            .ok_or(PreparationError::InvalidConfiguration)?;
        let start = ulid_time(&id.run_id).ok_or(PreparationError::InvalidConfiguration)?;
        // Go selects FIFO from the unadjusted discovery AtMS, then applies
        // priority to the stored AtMS. Negative priority must not alter this gate.
        let producer = clock()?;
        let producer_ms = i64::try_from(producer.as_millis())
            .map_err(|_| PreparationError::InvalidConfiguration)?;
        // Go QueueItem.Score: an item more than 2s out keeps its run time as the
        // score. Sleeps always do here, so a short sleep is not scanned as due.
        let score = if let Some(hold) = d.hold_until_ms {
            if hold < d.now_ms {
                return Err(PreparationError::InvalidConfiguration);
            }
            hold
        } else if d.run_at_ms.is_some() || start == 0 || d.now_ms > producer_ms.saturating_add(2000)
        {
            run_at
        } else {
            start
                .checked_sub(priority)
                .ok_or(PreparationError::InvalidConfiguration)?
        };
        // Bound to Lua's exact integer domain; this experiment does not accept
        // overflow/float-rounded scores. Standalone clock admission is above.
        if at == 0
            || [at, score, d.now_ms]
                .iter()
                .any(|v| v.unsigned_abs() > (1_u64 << 53) - 1)
        {
            return Err(PreparationError::InvalidConfiguration);
        }
        let key = if d.idempotency_key.is_empty() {
            id.run_id.as_str()
        } else {
            d.idempotency_key
        };
        let (suffix, outgoing, generator) = match d.successor {
            Successor::Next if error => ("-failure", step.step_id.as_str(), None),
            Successor::Next => ("", step.step_id.as_str(), None),
            Successor::Planned { parent_outgoing } => {
                ("-plan", parent_outgoing, Some(step.step_id.as_str()))
            }
            Successor::Parked { suffix } => (suffix, step.step_id.as_str(), None),
        };
        let stored_id = hash_id(&format!(
            "{}:{key}-{}{suffix}",
            id.function_id, step.step_id
        ));
        let mut metadata = BTreeMap::new();
        if let Some(carrier) = d.carrier {
            metadata.insert("user-otel-ctx", carrier);
        }
        // Redis EnqueueItem hashes/sets the stored ID before sampling now.
        let enqueue = clock()?;
        let enqueue_ms = i64::try_from(enqueue.as_millis())
            .map_err(|_| PreparationError::InvalidConfiguration)?;
        // Go converts the FIFO score to a millisecond time before comparing it
        // with the full precision Redis clock (including within one millisecond).
        let before = i128::from(score) * 1_000_000 < enqueue.as_nanos() as i128;
        let pointer_ms = if before {
            i64::try_from(clock()?.as_millis())
                .map_err(|_| PreparationError::InvalidConfiguration)?
        } else {
            score
        };
        if [enqueue_ms, pointer_ms]
            .iter()
            .any(|v| v.unsigned_abs() > (1_u64 << 53) - 1)
        {
            return Err(PreparationError::InvalidConfiguration);
        }
        let item = encode(&QueueItem {
            id: &stored_id,
            at,
            wt: if d.run_at_ms.is_some() {
                run_at
            } else if before {
                enqueue_ms
            } else {
                d.now_ms
            },
            function: &id.function_id,
            env: &id.env_id,
            generation: 1,
            eat: enqueue_ms,
            data: Item {
                group: d.group_id,
                env: &id.env_id,
                kind: if error { "edge-error" } else { "edge" },
                atts: 0,
                max: d.max_attempts,
                identifier: Identifier {
                    run: &id.run_id,
                    function: &id.function_id,
                    wv: d.function_version,
                    event: d.event_id,
                    events: d.event_ids,
                    account: &id.account_id,
                    env: &id.env_id,
                    app: &id.app_id,
                    pf: d.identifier_priority_factor,
                },
                payload: Payload {
                    edge: Edge {
                        incoming: d.incoming,
                        outgoing,
                        generator,
                    },
                },
                metadata,
                pf: d.priority_factor,
            },
        });
        let partition = encode(&Partition {
            id: &id.function_id,
            wid: &id.function_id,
            account: &id.account_id,
            last: 0,
            force: 0,
        });
        let key_mode = matches!(d.queue.mode, QueueMode::Key);
        let backlog_id = if key_mode {
            format!("fn:{}", id.function_id)
        } else {
            String::new()
        };
        let shadow_id = if key_mode {
            id.function_id.as_str()
        } else {
            ""
        };
        let backlog_key = if key_mode { backlog_id.as_str() } else { "-" };
        let normalize = if key_mode {
            format!("partition:{}:sorted", id.function_id)
        } else {
            "-".into()
        };
        let suffixes = [
            "queue:item".into(),
            "partition:item".into(),
            "partition:sorted".into(),
            "accounts:sorted".into(),
            format!("accounts:{}:partition:sorted", id.account_id),
            format!("queue:seen:{stored_id}"),
            format!("queue:sorted:{}", id.function_id),
            format!("backlog:sorted:{backlog_key}"),
            "backlogs".into(),
            "shadow:sorted".into(),
            format!("shadow:sorted:{shadow_id}"),
            "shadows".into(),
            "accounts:shadows:sorted".into(),
            format!("accounts:{}:shadows:sorted", id.account_id),
            "backlog:sorted:-".into(),
            format!("normalize:{normalize}"),
            format!("normalize:accounts:{}:sorted", id.account_id),
            "normalize:sorted".into(),
            format!("singleton-run:{}", id.run_id),
            "singleton:-".into(),
            format!("idx:run:{}", id.run_id),
            format!("queue:status:{}:in-progress", id.function_id),
        ];
        let keys = suffixes
            .iter()
            .map(|s| format!("{{{}}}:{s}", d.queue.prefix))
            .collect();
        let shadow = if key_mode {
            encode(&Shadow {
                id: shadow_id,
                fv: d.function_version,
                fid: &id.function_id,
                eid: &id.env_id,
                aid: &id.account_id,
            })
        } else {
            br#"{"fv":0}"#.to_vec()
        };
        let backlog = if key_mode {
            encode(&Backlog {
                fv: d.function_version,
                id: &backlog_id,
                sid: shadow_id,
            })
        } else {
            b"{}".to_vec()
        };
        let args = vec![
            item,
            stored_id.as_bytes().to_vec(),
            score.to_string().into_bytes(),
            pointer_ms.div_euclid(1000).to_string().into_bytes(),
            enqueue_ms.to_string().into_bytes(),
            partition,
            id.function_id.as_bytes().to_vec(),
            id.account_id.as_bytes().to_vec(),
            id.run_id.as_bytes().to_vec(),
            if key_mode {
                b"1".to_vec()
            } else {
                b"0".to_vec()
            },
            shadow,
            backlog,
            backlog_id.into_bytes(),
            vec![],
        ];
        Ok(Self {
            keys,
            args,
            stored_id,
        })
    }
}

// Duplicate success must follow the persisted queue item's decoding contract,
// not just find a plausible runID in otherwise malformed JSON. These are JSON
// type checks, not enqueue admission: absent/null fields and unknown fields keep
// Go's zero-value/forward-compatible behavior.
pub(crate) fn existing_run_id(raw: &[u8]) -> Option<String> {
    let item: serde_json::Value = serde_json::from_slice(raw).ok()?;
    if !decoded(&item, "queue") {
        return None;
    }
    let run = field(field(field(&item, "data"), "identifier"), "runID");
    if run.is_null() {
        return Some("00000000000000000000000000".into());
    }
    go_ulid(run.as_str()?)
}

fn go_ulid(s: &str) -> Option<String> {
    // oklog/ulid's UnmarshalText uses its non-strict parser, not ParseStrict.
    let v = s.as_bytes();
    if v.len() != 26 || v[0] > b'7' {
        return None;
    }
    let alphabet = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let d: Vec<u8> = v
        .iter()
        .map(|c| {
            alphabet
                .iter()
                .position(|a| *a == c.to_ascii_uppercase())
                .map_or(255, |n| n as u8)
        })
        .collect();
    let mut bytes = [0_u8; 16];
    bytes[0] = (d[0] << 5) | d[1];
    for (offset, start) in [(1, 2), (6, 10), (11, 18)] {
        bytes[offset] = (d[start] << 3) | (d[start + 1] >> 2);
        bytes[offset + 1] = (d[start + 1] << 6) | (d[start + 2] << 1) | (d[start + 3] >> 4);
        bytes[offset + 2] = (d[start + 3] << 4) | (d[start + 4] >> 1);
        bytes[offset + 3] = (d[start + 4] << 7) | (d[start + 5] << 2) | (d[start + 6] >> 3);
        bytes[offset + 4] = (d[start + 6] << 5) | d[start + 7];
    }
    let mut n = u128::from_be_bytes(bytes);
    let mut out = [b'0'; 26];
    for c in out.iter_mut().rev() {
        *c = alphabet[(n & 31) as usize];
        n >>= 5;
    }
    String::from_utf8(out.to_vec()).ok()
}

fn field<'a>(v: &'a serde_json::Value, key: &str) -> &'a serde_json::Value {
    v.as_object()
        .and_then(|o| {
            o.iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v)
        })
        .unwrap_or(&serde_json::Value::Null)
}

fn go_uuid(s: &str) -> bool {
    // google/uuid accepts canonical, raw hex, braced and urn forms.
    let bytes = s.as_bytes();
    let bytes = if bytes.len() == 45 && bytes[..9].eq_ignore_ascii_case(b"urn:uuid:") {
        &bytes[9..]
    } else if bytes.len() == 38 {
        &bytes[1..37]
    } else {
        bytes
    };
    match bytes.len() {
        32 => bytes.iter().all(u8::is_ascii_hexdigit),
        36 => bytes.iter().enumerate().all(|(i, c)| {
            if [8, 13, 18, 23].contains(&i) {
                *c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        }),
        _ => false,
    }
}

fn decoded(v: &serde_json::Value, shape: &str) -> bool {
    use serde_json::Value;
    // Generated enum UnmarshalJSON runs even for null, unlike scalar fields.
    if shape == "parallel" {
        return v
            .as_str()
            .is_some_and(|s| ["none", "wait", "race"].contains(&s.to_ascii_lowercase().as_str()));
    }
    if shape == "singletonMode" {
        return v
            .as_str()
            .is_some_and(|s| ["skip", "cancel"].contains(&s.to_ascii_lowercase().as_str()));
    }
    if v.is_null() {
        return true;
    }
    if let Some(element) = shape.strip_prefix("[]") {
        return v
            .as_array()
            .is_some_and(|a| a.iter().all(|v| decoded(v, element)));
    }
    match shape {
        "string" => return v.is_string(),
        "int" => return v.as_i64().is_some(),
        "uint" => return v.as_u64().is_some(),
        "bool" => return v.is_boolean(),
        "ulid" => return v.as_str().and_then(go_ulid).is_some(),
        "uuid" => return v.as_str().is_some_and(go_uuid),
        "map" => return v.is_object(),
        _ => {}
    }
    let fields: &[(&str, &str)] = match shape {
        "queue" => &[
            ("id", "string"),
            ("pt", "int"),
            ("at", "int"),
            ("wt", "int"),
            ("wfID", "uuid"),
            ("wsID", "uuid"),
            ("leaseID", "ulid"),
            ("genID", "int"),
            ("data", "item"),
            ("queueID", "string"),
            ("ip", "int"),
            ("rf", "string"),
            ("rat", "int"),
            ("eat", "int"),
            ("sc", "int"),
            ("cl", "capacity"),
        ],
        "item" => &[
            ("groupID", "string"),
            ("wsID", "uuid"),
            ("kind", "string"),
            ("identifier", "identifier"),
            ("atts", "int"),
            ("maxAtts", "int"),
            ("metadata", "map"),
            ("qn", "string"),
            ("runinfo", "runinfo"),
            ("throttle", "throttle"),
            ("singleton", "singleton"),
            ("cck", "[]concurrency"),
            ("pf", "int"),
            ("pm", "parallel"),
            ("pck", "string"),
            ("sem", "[]semaphore"),
        ],
        "identifier" => &[
            ("runID", "ulid"),
            ("wID", "uuid"),
            ("wv", "int"),
            ("evtID", "ulid"),
            ("bID", "ulid"),
            ("eventIDs", "[]ulid"),
            ("key", "string"),
            ("aID", "uuid"),
            ("wsID", "uuid"),
            ("appID", "uuid"),
            ("oRunID", "ulid"),
            ("rID", "uuid"),
            ("pf", "int"),
            ("cck", "[]concurrency"),
            ("sem", "[]semaphore"),
        ],
        "edgePayload" => &[("edge", "edge")],
        "edge" => &[
            ("incoming", "string"),
            ("outgoing", "string"),
            ("gen", "string"),
            ("gen_name", "string"),
        ],
        "capacity" => &[("l", "ulid"), ("i", "int")],
        "concurrency" => &[("k", "string"), ("h", "string"), ("l", "int")],
        "semaphore" => &[
            ("id", "string"),
            ("uv", "string"),
            ("w", "int"),
            ("r", "int"),
        ],
        "throttle" => &[
            ("k", "string"),
            ("l", "int"),
            ("b", "int"),
            ("p", "int"),
            ("keh", "string"),
        ],
        "singleton" => &[("k", "string"), ("m", "singletonMode")],
        "runinfo" => &[
            ("Latency", "int"),
            ("SojournDelay", "int"),
            ("Priority", "uint"),
            ("QueueShardName", "string"),
            ("ContinueCount", "uint"),
            ("RefilledFromBacklog", "string"),
            ("CapacityLease", "capacity"),
            ("ScavengeCount", "int"),
        ],
        _ => return false,
    };
    let Value::Object(object) = v else {
        return false;
    };
    for (name, value) in object {
        if let Some((_, shape)) = fields
            .iter()
            .find(|(field, _)| field.eq_ignore_ascii_case(name))
            && !decoded(value, shape)
        {
            return false;
        }
    }
    if shape == "item" {
        let get = |key: &str| {
            object
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(key))
                .map(|(_, v)| v)
        };
        if let (Some(kind), Some(payload)) = (get("kind").and_then(Value::as_str), get("payload"))
            && ["start", "edge", "sleep", "edge-error"].contains(&kind)
            && !decoded(payload, "edgePayload")
        {
            return false;
        }
    }
    true
}
