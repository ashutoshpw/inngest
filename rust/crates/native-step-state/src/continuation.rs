//! Inactive ordinary-success and versioned error continuation DATA. The caller
//! supplies decoded facts and the metadata owner's delta, never service authority.
use crate::{
    EnqueueRequest, Layout, PreparationError, PreparedStep, QueueConfig, QueueMode, StateConfig,
    StepOutputLimits, enqueue,
    operation::OperationError,
    prepare_step_run_output,
    queue::{OwnerLease, PrepareError, PreparedQueueOperation, QueueClient},
    schedule::ScheduleSource,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const MAX_ORDINARY_OUTPUT_BYTES: usize = crate::MAX_STEP_OUTPUT;
/// Largest parallel batch one plan operation admits. Go allows up to
/// consts.DefaultMaxStepLimit; this keeps the journaled operation bounded.
pub const MAX_PARALLEL_STEPS: usize = 1_000;
/// How a member of a parallel batch gets its result.
#[derive(Clone, Copy)]
pub enum PlanWake {
    /// StepPlanned: an item that asks the SDK to run the step now.
    Run,
    /// Sleep: an item due at the wake time.
    SleepUntil(i64),
    /// WaitForEvent: an item held until the timeout.
    WaitUntil(i64),
}
#[derive(Clone, Copy)]
pub struct PlanStep<'a> {
    pub id: &'a str,
    pub wake: PlanWake,
}
/// A parallel discovery response. Go: executor.HandleGeneratorResponse with
/// handleGeneratorStepPlanned / handleGeneratorSleep / handleGeneratorWaitForEvent.
#[derive(Clone, Copy)]
pub struct PlanBatch<'a> {
    pub steps: &'a [PlanStep<'a>],
    /// `edge.outgoing` of the item whose response is being handled.
    pub parent_outgoing: &'a str,
    pub negotiated_request_version: i64,
}
#[derive(Clone, Copy)]
pub struct OrdinaryStepRun<'a> {
    pub id: &'a str,
    pub raw_data: Option<&'a [u8]>,
    pub negotiated_request_version: i64,
    /// Actual positive delta claimed by the metadata owner; nonpositive is a
    /// Go no-op. It is not a replacement total or fixture accounting answer.
    pub metadata_delta: i64,
}
/// A Sleep opcode: the step is saved with a null result and the successor edge
/// is enqueued to run at `run_at_ms`. Go: executor.handleGeneratorSleep.
#[derive(Clone, Copy)]
pub struct SleepStep<'a> {
    pub id: &'a str,
    pub run_at_ms: i64,
    pub negotiated_request_version: i64,
}
/// A WaitForEvent or InvokeFunction opcode: the step is saved with its timeout
/// result as a placeholder and the successor edge is enqueued but held (queue
/// score `hold_until_ms`) until the pause times out. A matching event rewrites
/// the step output and lowers the score to now. Go enqueues a KindPause
/// timeout item at the pause expiry instead.
#[derive(Clone, Copy)]
pub struct HoldStep<'a> {
    pub id: &'a str,
    pub hold_until_ms: i64,
    pub negotiated_request_version: i64,
    /// step.invoke: the timeout result is `INVOKE_TIMEOUT_OUTPUT`, not
    /// `{"data":null}` (Go handlePauseTimeout -> SetInvokeTimeoutError).
    pub invoke: bool,
}
/// Go execution.ResumeRequest.SetInvokeTimeoutError: the step output of a
/// timed-out step.invoke, a state.StandardError under "error" (json.Marshal
/// field order error, name, message). The SDK throws it from step.invoke.
pub const INVOKE_TIMEOUT_OUTPUT: &str = r#"{"error":{"error":"InngestInvokeTimeoutError: Timed out waiting for invoked function to complete","name":"InngestInvokeTimeoutError","message":"Timed out waiting for invoked function to complete"}}"#;
fn invoke_timeout_output(id: &str) -> Result<PreparedStep, PrepareError> {
    if id.is_empty() || id.len() > 1024 {
        return Err(PrepareError::Invalid);
    }
    Ok(PreparedStep {
        step_id: id.into(),
        output: INVOKE_TIMEOUT_OUTPUT.as_bytes().to_vec(),
    })
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CurrentItemV1 {
    pub v: u32,
    pub id: String,
    pub sha1: String,
    pub generation: u64,
    pub kind: String,
    pub incoming: String,
    pub outgoing: String,
    pub job_id: String,
    pub provenance: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OwnerLineageV1 {
    pub v: u32,
    pub current: Option<CurrentItemV1>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ContinuationResultV1 {
    pub v: u32,
    pub save: String,
    /// None means the refused capture could not observe a Go pending answer.
    pub has_pending: Option<bool>,
    pub go_effects: bool,
    pub successor: String,
    pub blocked_reason: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ContinueMutationV2 {
    pub v: u32,
    pub opcode_id: String,
    pub negotiated_rv: i64,
    pub metadata_delta: i64,
    pub generated: GeneratedV1,
    pub successor_id: String,
    pub successor_keys: Vec<String>,
    pub successor_args: Vec<String>,
    /// v4 only: every item of the batch. The fields above repeat the first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plan: Vec<PlannedItemV1>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlannedItemV1 {
    pub opcode_id: String,
    /// "run", "sleep" or "wait".
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_ms: Option<i64>,
    pub successor_id: String,
    pub successor_args: Vec<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedV1 {
    pub group: String,
    pub span: String,
    pub trace: String,
    pub prepared_at_ms: i64,
    /// Sleep wake time; absent for an immediately runnable successor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at_ms: Option<i64>,
    /// WaitForEvent timeout: the successor is runnable now but its queue score
    /// (and pointer) is this time, so it is not scanned as due before then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_until_ms: Option<i64>,
}
struct ContinuationParams {
    negotiated_rv: i64,
    metadata_delta: i64,
    version: u32,
    run_at_ms: Option<i64>,
    hold_until_ms: Option<i64>,
}
impl QueueClient {
    pub async fn prepare_continue(
        &mut self,
        latest_owner: &OwnerLease,
        facts: OrdinaryStepRun<'_>,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        if latest_owner.state.phase != "scheduled" {
            return Err(PrepareError::Rejected(
                crate::queue::PreparationRejection::Preflight,
            ));
        }
        if facts.id.is_empty()
            || facts.id.len() > 1024
            || !(-1..=i32::MAX as i64).contains(&facts.negotiated_request_version)
            || facts.metadata_delta.unsigned_abs() > ((1u64 << 53) - 1)
        {
            return Err(PrepareError::Invalid);
        }
        let output = prepare_step_run_output(
            facts.id,
            facts.raw_data,
            StepOutputLimits {
                max_step_output_bytes: MAX_ORDINARY_OUTPUT_BYTES,
                loaded_state_bytes: 0,
                state_limit: None,
            },
        )
        .map_err(|_| PrepareError::Invalid)?;
        self.prepare_continuation(
            latest_owner,
            facts.id,
            output,
            ContinuationParams {
                negotiated_rv: facts.negotiated_request_version,
                metadata_delta: facts.metadata_delta,
                version: 2,
                run_at_ms: None,
                hold_until_ms: None,
            },
        )
        .await
    }

    /// Go handleGeneratorWaitForEvent / handleGeneratorInvokeFunction: the
    /// pause is written and the run waits for an event or the timeout. The step
    /// is saved with the timeout result (`{"data":null}`, or the invoke timeout
    /// error) and the successor is held until `hold_until_ms`.
    pub async fn prepare_hold_continue(
        &mut self,
        latest_owner: &OwnerLease,
        facts: HoldStep<'_>,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        let output = if facts.invoke {
            invoke_timeout_output(facts.id)?
        } else {
            prepare_step_run_output(
                facts.id,
                Some(b"null"),
                StepOutputLimits {
                    max_step_output_bytes: MAX_ORDINARY_OUTPUT_BYTES,
                    loaded_state_bytes: 0,
                    state_limit: None,
                },
            )
            .map_err(|_| PrepareError::Invalid)?
        };
        self.prepare_continuation(
            latest_owner,
            facts.id,
            output,
            ContinuationParams {
                negotiated_rv: facts.negotiated_request_version,
                metadata_delta: 0,
                version: 2,
                run_at_ms: None,
                hold_until_ms: Some(facts.hold_until_ms),
            },
        )
        .await
    }

    /// Go ResumePauseTimeout for a step.invoke of a parallel batch: saves the
    /// invoke timeout error for its parked item; like `prepare_continue`, the
    /// next edge is only enqueued when nothing else is pending.
    pub async fn prepare_invoke_timeout_continue(
        &mut self,
        latest_owner: &OwnerLease,
        id: &str,
        negotiated_request_version: i64,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        let output = invoke_timeout_output(id)?;
        self.prepare_continuation(
            latest_owner,
            id,
            output,
            ContinuationParams {
                negotiated_rv: negotiated_request_version,
                metadata_delta: 0,
                version: 2,
                run_at_ms: None,
                hold_until_ms: None,
            },
        )
        .await
    }

    /// Go handleGeneratorSleep enqueues the post-sleep item at `run_at_ms`; the
    /// step result (null) is saved with it so the SDK replays the sleep as done.
    pub async fn prepare_sleep_continue(
        &mut self,
        latest_owner: &OwnerLease,
        facts: SleepStep<'_>,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        let output = prepare_step_run_output(
            facts.id,
            Some(b"null"),
            StepOutputLimits {
                max_step_output_bytes: MAX_ORDINARY_OUTPUT_BYTES,
                loaded_state_bytes: 0,
                state_limit: None,
            },
        )
        .map_err(|_| PrepareError::Invalid)?;
        self.prepare_continuation(
            latest_owner,
            facts.id,
            output,
            ContinuationParams {
                negotiated_rv: facts.negotiated_request_version,
                metadata_delta: 0,
                version: 2,
                run_at_ms: Some(facts.run_at_ms),
                hold_until_ms: None,
            },
        )
        .await
    }

    pub async fn prepare_error_continue(
        &mut self,
        latest_owner: &OwnerLease,
        facts: crate::error_continuation::ErrorCheckpoint<'_>,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        let output = crate::error_continuation::prepare_output(facts.id, facts.raw_error)
            .map_err(|_| PrepareError::Invalid)?;
        self.prepare_continuation(
            latest_owner,
            facts.id,
            output,
            ContinuationParams {
                negotiated_rv: facts.negotiated_request_version,
                metadata_delta: facts.metadata_delta,
                version: 3,
                run_at_ms: None,
                hold_until_ms: None,
            },
        )
        .await
    }

    /// Go: HandleGeneratorResponse for several opcodes (or StepPlanned) sets
    /// ForceStepPlan, SavePending and one queue item per step. Nothing is saved.
    pub async fn prepare_plan_continue(
        &mut self,
        latest_owner: &OwnerLease,
        batch: PlanBatch<'_>,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        let distinct: std::collections::BTreeSet<_> = batch.steps.iter().map(|s| s.id).collect();
        if latest_owner.state.phase != "scheduled"
            || batch.steps.is_empty()
            || batch.steps.len() > MAX_PARALLEL_STEPS
            || distinct.len() != batch.steps.len()
            || distinct.iter().any(|id| id.is_empty() || id.len() > 1024)
            || !(-1..=i32::MAX as i64).contains(&batch.negotiated_request_version)
        {
            return Err(PrepareError::Invalid);
        }
        let (source, metadata_key, generated) = self.successor_facts(latest_owner).await?;
        let now = generated.prepared_at_ms;
        let mut plan = Vec::with_capacity(batch.steps.len());
        let mut keys = Vec::new();
        for step in batch.steps {
            // A wake time in the past runs immediately.
            let (kind, at_ms) = match step.wake {
                PlanWake::Run => ("run", None),
                PlanWake::SleepUntil(at) => ("sleep", Some(at.max(now))),
                PlanWake::WaitUntil(at) => ("wait", Some(at.max(now))),
            };
            let enqueue = encode_planned(
                &source,
                &metadata_key,
                &generated,
                step.id,
                kind,
                at_ms,
                batch.parent_outgoing,
            )
            .map_err(|_| PrepareError::Invalid)?;
            if keys.is_empty() {
                keys = enqueue.keys;
            }
            plan.push(PlannedItemV1 {
                opcode_id: step.id.into(),
                kind: kind.into(),
                at_ms,
                successor_id: enqueue.stored_id,
                successor_args: enqueue
                    .args
                    .into_iter()
                    .map(|b| String::from_utf8(b).map_err(|_| PrepareError::Invalid))
                    .collect::<Result<_, _>>()?,
            });
        }
        let first = plan[0].clone();
        let successor = first.successor_args[0].clone();
        let output = pending_ids(&plan)?;
        let mutation = ContinueMutationV2 {
            v: 4,
            opcode_id: first.opcode_id,
            negotiated_rv: batch.negotiated_request_version,
            metadata_delta: 0,
            generated,
            successor_id: first.successor_id,
            successor_keys: keys,
            successor_args: first.successor_args,
            plan,
        };
        let draft =
            PreparedQueueOperation::continue_draft(latest_owner, mutation, output, successor)
                .map_err(PrepareError::Codec)?;
        self.capture_prepared(draft).await
    }

    async fn successor_facts(
        &mut self,
        latest_owner: &OwnerLease,
    ) -> Result<(ScheduleSource, String, GeneratedV1), PrepareError> {
        let source =
            ScheduleSource::from_bytes(latest_owner.source.facts.source_payload.as_bytes())
                .map_err(|_| PrepareError::Invalid)?;
        let witness: Value = serde_json::from_str(&latest_owner.source.witness)
            .map_err(|_| PrepareError::Invalid)?;
        let md: Value = serde_json::from_str(
            witness["metadata"]["id"]
                .as_str()
                .ok_or(PrepareError::Invalid)?,
        )
        .map_err(|_| PrepareError::Invalid)?;
        // This is deliberately the unprefixed id.key. The existing encoder
        // adds function UUID exactly once before hashing the discovery job.
        let metadata_key = md["key"].as_str().ok_or(PrepareError::Invalid)?.to_owned();
        let now = self
            .server_time_ms()
            .await
            .map_err(|_| PrepareError::Transport)?;
        if now >= latest_owner.state.exp {
            return Err(PrepareError::Rejected(
                crate::queue::PreparationRejection::Deadline,
            ));
        }
        let generated = GeneratedV1 {
            group: uuid::Uuid::new_v4().to_string(),
            span: uuid::Uuid::new_v4().simple().to_string()[..16].to_owned(),
            trace: witness["generated"]["trace"]
                .as_str()
                .ok_or(PrepareError::Invalid)?
                .to_owned(),
            prepared_at_ms: now,
            run_at_ms: None,
            hold_until_ms: None,
        };
        Ok((source, metadata_key, generated))
    }

    async fn prepare_continuation(
        &mut self,
        latest_owner: &OwnerLease,
        id: &str,
        output: PreparedStep,
        params: ContinuationParams,
    ) -> Result<PreparedQueueOperation, PrepareError> {
        let ContinuationParams {
            negotiated_rv,
            metadata_delta,
            version,
            run_at_ms,
            hold_until_ms,
        } = params;
        if latest_owner.state.phase != "scheduled"
            || id.is_empty()
            || id.len() > 1024
            || !(-1..=i32::MAX as i64).contains(&negotiated_rv)
            || metadata_delta.unsigned_abs() > ((1u64 << 53) - 1)
        {
            return Err(PrepareError::Invalid);
        }
        let (source, metadata_key, mut generated) = self.successor_facts(latest_owner).await?;
        // A wake time in the past runs immediately.
        let now = generated.prepared_at_ms;
        generated.run_at_ms = run_at_ms.map(|at| at.max(now));
        generated.hold_until_ms = hold_until_ms.map(|at| at.max(now));
        let enqueue = encode_successor(
            &source,
            &metadata_key,
            &output,
            &generated,
            version == 3,
            enqueue::Successor::Next,
        )
        .map_err(|_| PrepareError::Invalid)?;
        let successor =
            String::from_utf8(enqueue.args[0].clone()).map_err(|_| PrepareError::Invalid)?;
        let mutation = ContinueMutationV2 {
            v: version,
            opcode_id: id.into(),
            negotiated_rv,
            metadata_delta,
            generated,
            successor_id: enqueue.stored_id,
            successor_keys: enqueue.keys,
            successor_args: enqueue
                .args
                .into_iter()
                .map(|b| String::from_utf8(b).map_err(|_| PrepareError::Invalid))
                .collect::<Result<_, _>>()?,
            plan: Vec::new(),
        };
        let output =
            String::from_utf8(output.output().to_vec()).map_err(|_| PrepareError::Invalid)?;
        let draft =
            PreparedQueueOperation::continue_draft(latest_owner, mutation, output, successor)
                .map_err(PrepareError::Codec)?;
        self.capture_prepared(draft).await
    }
}

/// The SavePending data of a plan: the batch's step IDs.
fn pending_ids(plan: &[PlannedItemV1]) -> Result<String, PrepareError> {
    let ids: Vec<&str> = plan.iter().map(|p| p.opcode_id.as_str()).collect();
    serde_json::to_string(&ids).map_err(|_| PrepareError::Invalid)
}

fn encode_planned(
    source: &ScheduleSource,
    metadata_key: &str,
    generated: &GeneratedV1,
    id: &str,
    kind: &str,
    at_ms: Option<i64>,
    parent_outgoing: &str,
) -> Result<EnqueueRequest, PreparationError> {
    // Only the step ID of the output reaches the item.
    let output = prepare_step_run_output(
        id,
        Some(b"null"),
        StepOutputLimits {
            max_step_output_bytes: MAX_ORDINARY_OUTPUT_BYTES,
            loaded_state_bytes: 0,
            state_limit: None,
        },
    )?;
    let mut generated = generated.clone();
    let successor = match kind {
        "run" => enqueue::Successor::Planned {
            // Go's start edge is {outgoing: "$trigger"}.
            parent_outgoing: if parent_outgoing.is_empty() {
                "$trigger"
            } else {
                parent_outgoing
            },
        },
        "sleep" => {
            generated.run_at_ms = at_ms;
            enqueue::Successor::Parked { suffix: "-sleep" }
        }
        "wait" => {
            generated.hold_until_ms = at_ms;
            enqueue::Successor::Parked { suffix: "-wait" }
        }
        _ => return Err(PreparationError::InvalidConfiguration),
    };
    if (kind == "run") != at_ms.is_none() {
        return Err(PreparationError::InvalidConfiguration);
    }
    encode_successor(source, metadata_key, &output, &generated, false, successor)
}

fn encode_successor(
    source: &ScheduleSource,
    metadata_key: &str,
    output: &PreparedStep,
    generated: &GeneratedV1,
    error: bool,
    successor: enqueue::Successor<'_>,
) -> Result<EnqueueRequest, PreparationError> {
    let carrier = String::from_utf8(enqueue::encode(&serde_json::json!({
        "ctx":{"sid":generated.span,"traceparent":format!("00-{}-{}-01",generated.trace,generated.span)},
        "ts":"0001-01-01T00:00:00Z"
    }))).map_err(|_| PreparationError::InvalidConfiguration)?;
    let pinned_ms = u64::try_from(generated.prepared_at_ms)
        .map_err(|_| PreparationError::InvalidConfiguration)?;
    if enqueue::ulid_time(&source.identity().run_id)
        .is_none_or(|start| start > generated.prepared_at_ms)
    {
        return Err(PreparationError::InvalidConfiguration);
    }
    let queue = QueueConfig {
        prefix: "queue".into(),
        mode: QueueMode::Partition,
    };
    let encode = if error {
        EnqueueRequest::encode_error_discovery
    } else {
        EnqueueRequest::encode_discovery
    };
    encode(
        &StateConfig {
            prefix: "estate".into(),
            layout: Layout::AlwaysShard,
            identity: source.identity().clone(),
        },
        output,
        &enqueue::DiscoveryEncoding {
            queue: &queue,
            idempotency_key: metadata_key,
            incoming: &source.function().step_id,
            group_id: &generated.group,
            carrier: Some(&carrier),
            now_ms: generated.prepared_at_ms,
            priority_factor: Some(source.function().priority()),
            identifier_priority_factor: Some(source.function().priority()),
            max_attempts: Some(source.function().retries + 1),
            function_version: source.function().version,
            event_id: source.internal_event_id(),
            event_ids: std::slice::from_ref(source.internal_event_id()),
            run_at_ms: generated.run_at_ms,
            hold_until_ms: generated.hold_until_ms,
            successor,
        },
        &mut || Ok(std::time::Duration::from_millis(pinned_ms)),
    )
}

pub(crate) fn keys(
    base: &mut Vec<String>,
    run: &str,
    function: &str,
    account: &str,
    predecessor: &str,
    predecessor_kind: &str,
    successor: &str,
) {
    let tag = format!("{{estate:{run}}}");
    let backlog = format!(
        "fn:{function}{}",
        if predecessor_kind == "start" {
            ":start"
        } else {
            ""
        }
    );
    base.extend([
        format!("{tag}:actions:{function}:{run}"),
        format!("{tag}:inputs:{function}:{run}"),
        format!("{tag}:stack:{run}"),
        format!("{tag}:pending:{function}:{run}"),
        format!("{{queue}}:queue:seen:{successor}"),
        format!("{{queue}}:queue:item:peek:{successor}"),
        format!("{{queue}}:queue:seen:{predecessor}"),
        format!("{{queue}}:queue:status:{function}:in-progress"),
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

pub(crate) fn validate(
    c: &ContinueMutationV2,
    output: &str,
    successor: &str,
    source: &ScheduleSource,
    metadata_key: &str,
    trace: &str,
    predecessor: &str,
) -> Result<(), OperationError> {
    let fail = || OperationError::InvalidCatalog;
    if !matches!(c.v, 2..=4)
        || (c.v == 4) == c.plan.is_empty()
        || c.opcode_id.is_empty()
        || c.opcode_id.len() > 1024
        || !(-1..=i32::MAX as i64).contains(&c.negotiated_rv)
        || c.metadata_delta.unsigned_abs() > ((1u64 << 53) - 1)
        || c.successor_keys.len() != 22
        || c.successor_args.len() != 14
        || c.successor_args[0] != successor
        || c.successor_args[1] != c.successor_id
        || c.generated.prepared_at_ms < source.received_at_ms()
        || c.generated.trace != trace
        || !crate::schedule::canonical_uuid(&c.generated.group)
        || ![(&c.generated.span, 16), (&c.generated.trace, 32)]
            .into_iter()
            .all(|(s, n)| {
                s.len() == n
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
    {
        return Err(fail());
    }
    if c.v == 4 {
        return validate_plan(c, output, source, metadata_key, predecessor);
    }
    let formatted = if c.v == 2 && output == INVOKE_TIMEOUT_OUTPUT {
        invoke_timeout_output(&c.opcode_id).map_err(|_| fail())?
    } else if c.v == 3 {
        let error = output
            .strip_prefix("{\"error\":")
            .and_then(|s| s.strip_suffix('}'))
            .ok_or_else(fail)?;
        crate::error_continuation::prepare_output(&c.opcode_id, Some(error.as_bytes()))
            .map_err(|_| fail())?
    } else {
        let data = output
            .strip_prefix("{\"data\":")
            .and_then(|s| s.strip_suffix('}'))
            .ok_or_else(fail)?;
        prepare_step_run_output(
            &c.opcode_id,
            Some(data.as_bytes()),
            StepOutputLimits {
                max_step_output_bytes: MAX_ORDINARY_OUTPUT_BYTES,
                loaded_state_bytes: 0,
                state_limit: None,
            },
        )
        .map_err(|_| fail())?
    };
    if formatted.output() != output.as_bytes() {
        return Err(fail());
    }
    let exact = encode_successor(
        source,
        metadata_key,
        &formatted,
        &c.generated,
        c.v == 3,
        enqueue::Successor::Next,
    )
    .map_err(|_| fail())?;
    if exact.stored_id != c.successor_id
        || exact.keys != c.successor_keys
        || exact
            .args
            .iter()
            .map(Vec::as_slice)
            .ne(c.successor_args.iter().map(String::as_bytes))
    {
        return Err(fail());
    }
    // Syntactic opacity does not widen structural queue admission: this
    // successor is encoder-owned and must decode through the old bounded path.
    let v: Value = serde_json::from_str(successor).map_err(|_| fail())?;
    if v["id"] != c.successor_id
        || v["genID"] != 1
        || v["data"]["kind"] != if c.v == 3 { "edge-error" } else { "edge" }
        || v["data"]["atts"] != 0
        || v["data"]["maxAtts"] != source.function().retries + 1
        || v["data"]["payload"]["edge"]["incoming"] != source.function().step_id
        || v["data"]["payload"]["edge"]["outgoing"] != c.opcode_id
        || output.len() > MAX_ORDINARY_OUTPUT_BYTES
    {
        return Err(fail());
    }
    Ok(())
}

fn validate_plan(
    c: &ContinueMutationV2,
    output: &str,
    source: &ScheduleSource,
    metadata_key: &str,
    predecessor: &str,
) -> Result<(), OperationError> {
    let fail = || OperationError::InvalidCatalog;
    let predecessor: Value = serde_json::from_str(predecessor).map_err(|_| fail())?;
    let parent_outgoing = predecessor["data"]["payload"]["edge"]["outgoing"]
        .as_str()
        .ok_or_else(fail)?;
    let first = c.plan.first().ok_or_else(fail)?;
    let distinct: std::collections::BTreeSet<_> = c.plan.iter().map(|p| &p.opcode_id).collect();
    if c.plan.len() > MAX_PARALLEL_STEPS
        || distinct.len() != c.plan.len()
        || (c.plan.len() == 1 && first.kind != "run")
        || c.metadata_delta != 0
        || c.generated.run_at_ms.is_some()
        || c.generated.hold_until_ms.is_some()
        || c.opcode_id != first.opcode_id
        || c.successor_id != first.successor_id
        || c.successor_args != first.successor_args
        || pending_ids(&c.plan).map_err(|_| fail())? != output
        || output.len() > MAX_ORDINARY_OUTPUT_BYTES
    {
        return Err(fail());
    }
    for item in &c.plan {
        if item.opcode_id.is_empty()
            || item.opcode_id.len() > 1024
            || item.at_ms.is_some_and(|at| at < c.generated.prepared_at_ms)
        {
            return Err(fail());
        }
        let exact = encode_planned(
            source,
            metadata_key,
            &c.generated,
            &item.opcode_id,
            &item.kind,
            item.at_ms,
            parent_outgoing,
        )
        .map_err(|_| fail())?;
        if exact.stored_id != item.successor_id
            || (item.successor_id == c.successor_id && exact.keys != c.successor_keys)
            || exact
                .args
                .iter()
                .map(Vec::as_slice)
                .ne(item.successor_args.iter().map(String::as_bytes))
        {
            return Err(fail());
        }
    }
    Ok(())
}

pub(crate) fn valid_lineage(result: &crate::queue::OperationResult) -> bool {
    let state = &result.state;
    let item_id = |s: &str| {
        !s.is_empty()
            && s.len() <= 13
            && s.bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_lowercase())
    };
    let owner = if state.exp == 0 {
        state.tok.is_empty() && state.lease.is_empty()
    } else {
        state.exp > 0
            && state.exp <= 4_102_444_800_000
            && crate::schedule::canonical_uuid(&state.tok)
            && enqueue::ulid_time(&state.lease) == Some(state.exp)
    };
    if !owner
        || state.epoch == 0
        || state.epoch > (1 << 53) - 1
        || !matches!(state.phase.as_str(), "scheduled" | "finalizing" | "blocked")
        || !(item_id(&state.cur)
            || (state.phase == "blocked" && state.cur.is_empty() && state.exp == 0))
        || !(result.started_at_ms == 0
            || (315_532_800_000..=4_102_444_800_000).contains(&result.started_at_ms))
    {
        return false;
    }
    if let Some(c) = &result.continuation {
        // These relations mirror the writer's result-mode table. A refused
        // error duplicate can retain any supported predecessor kind.
        if !matches!(c.v, 1..=3)
            || !matches!(
                c.save.as_str(),
                "new" | "same" | "different" | "not_applied"
            )
            || (c.save == "not_applied") != c.has_pending.is_none()
            || (c.save == "different" && c.has_pending != Some(false))
            || c.go_effects != (c.successor != "not_applied")
            || (c.go_effects
                && !(315_532_800_000..=4_102_444_800_000).contains(&result.started_at_ms))
            || (c.save == "not_applied" && c.successor != "not_applied")
            || (c.v == 2 && c.save == "different" && c.successor != "not_applied")
        {
            return false;
        }
        let mode = match c.successor.as_str() {
            "not_applied" => {
                state.phase == "blocked"
                    && !state.cur.is_empty()
                    && state.exp > 0
                    && c.blocked_reason.as_ref().is_some_and(|s| !s.is_empty())
            }
            "none" => {
                state.phase == "blocked"
                    && state.cur.is_empty()
                    && state.exp == 0
                    && c.has_pending == Some(false)
                    && c.blocked_reason.as_deref() == Some("duplicate_no_viable_successor")
            }
            "new" | "preserved" => {
                c.v != 3
                    && state.phase == "scheduled"
                    && !state.cur.is_empty()
                    && state.exp == 0
                    && c.has_pending == Some(false)
                    && c.blocked_reason.is_none()
            }
            // "pending": saved, other steps of the batch still outstanding.
            // "planned": a batch was enqueued. The released predecessor stays
            // as `cur`; any item of the run may be claimed next.
            "pending" | "planned" => {
                (c.successor == "planned") == (c.v == 3)
                    && state.phase == "scheduled"
                    && !state.cur.is_empty()
                    && state.exp == 0
                    && c.has_pending.is_some()
                    && (c.successor == "planned" || c.has_pending == Some(true))
                    && c.blocked_reason.is_none()
            }
            _ => false,
        };
        if !mode {
            return false;
        }
    }
    // Only successful handoffs pair their result subtype with a successor.
    // Blocked continuations can retain an opposite-kind predecessor or no item.
    if let Some(c) = &result.continuation
        && matches!(c.successor.as_str(), "new" | "preserved")
        && !result
            .lineage
            .as_ref()
            .and_then(|l| l.current.as_ref())
            .is_some_and(|current| {
                matches!(
                    (c.v, current.kind.as_str()),
                    (1, "edge") | (2, "edge-error")
                )
            })
    {
        return false;
    }
    match &result.lineage {
        None => {
            result.result_version.is_none()
                && result.continuation.is_none()
                && !result.state.cur.is_empty()
                && result.item_sha1.is_some()
                && result.generation.is_some()
        }
        Some(l) if l.v == 1 && result.result_version == Some(2) => match &l.current {
            None => {
                result.state.phase == "blocked"
                    && result.state.cur.is_empty()
                    && result.state.exp == 0
                    && result.state.tok.is_empty()
                    && result.state.lease.is_empty()
                    && result.item_sha1.is_none()
                    && result.generation.is_none()
                    && result.continuation.is_some()
            }
            Some(c) => {
                c.v == 1
                    && item_id(&c.id)
                    && c.id == result.state.cur
                    && result.item_sha1.as_ref() == Some(&c.sha1)
                    && result.generation == Some(c.generation)
                    && c.sha1.len() == 40
                    && c.sha1
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    && c.generation > 0
                    && c.generation <= i32::MAX as u64
                    && matches!(c.kind.as_str(), "start" | "edge" | "edge-error")
                    && !c.incoming.is_empty()
                    && c.incoming.len() <= 65536
                    && c.outgoing.len() <= 65536
                    && c.job_id.len() <= 131072
                    && crate::schedule::canonical_uuid(&c.provenance)
            }
        },
        _ => false,
    }
}

pub(crate) fn valid_result(
    result: &crate::queue::OperationResult,
    request: &PreparedQueueOperation,
) -> bool {
    if !valid_lineage(result)
        || result.result_version != Some(2)
        || result.state.epoch != request.expected().epoch
        || result.state.epoch == 0
    {
        return false;
    }
    let Some(c) = result.continuation.as_ref() else {
        return false;
    };
    let Some(m) = request.continue_mutation() else {
        return false;
    };
    if c.v
        != match m.v {
            3 => 2,
            4 => 3,
            _ => 1,
        }
        || (m.v == 3 && c.save == "different" && (c.go_effects || c.successor != "not_applied"))
    {
        return false;
    }
    let e = request.stored().envelope();
    let Ok(p) = serde_json::from_str::<Vec<Value>>(&e.prestate) else {
        return false;
    };
    let Some(x) = p.get(11) else {
        return false;
    };
    if m.v == 4 {
        return valid_plan_result(result, request, &p);
    }
    let Some(action) = x.get("action") else {
        return false;
    };
    let mut save = if action == false {
        "new"
    } else if action.as_str() == e.semantic.saved_output.as_deref() {
        "same"
    } else {
        "different"
    };
    let pending = x
        .pointer("/pending/0")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<u64>().ok());
    let target = x.pointer("/pending/1").and_then(Value::as_bool);
    let Some((pending, target)) = pending.zip(target) else {
        return false;
    };
    let mut has_pending = Some(match save {
        "new" => pending > u64::from(target),
        "same" => pending > 0,
        _ => false,
    });
    let action_known = p
        .get(1)
        .and_then(Value::as_array)
        .and_then(|a| a.get(13))
        .and_then(Value::as_array)
        .and_then(|a| a.first())
        .and_then(Value::as_str)
        .is_some_and(|t| matches!(t, "hash" | "none"))
        && x.get("action_len")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<u64>().ok())
            .is_some_and(|n| n <= MAX_ORDINARY_OUTPUT_BYTES as u64);
    let pending_known = p
        .get(1)
        .and_then(Value::as_array)
        .and_then(|a| a.get(16))
        .and_then(Value::as_array)
        .and_then(|a| a.first())
        .and_then(Value::as_str)
        .is_some_and(|t| matches!(t, "set" | "none"));
    if !action_known || (save != "different" && !pending_known) {
        save = "not_applied";
        has_pending = None;
    }
    let started = p
        .get(6)
        .and_then(Value::as_array)
        .and_then(|a| a.get(1))
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<i64>().ok());
    if c.save != save
        || c.has_pending != has_pending
        || c.go_effects != (c.successor != "not_applied")
        || started != Some(result.started_at_ms)
    {
        return false;
    }
    let raw = match c.successor.as_str() {
        "new" | "preserved" => {
            if c.blocked_reason.is_some()
                || c.has_pending != Some(false)
                || result.state.phase != "scheduled"
                || result.state.cur != m.successor_id
                || result.state.exp != 0
                || !result.state.tok.is_empty()
                || !result.state.lease.is_empty()
            {
                return false;
            }
            let current = result.lineage.as_ref().and_then(|l| l.current.as_ref());
            if !current.is_some_and(|i| {
                i.provenance == request.id()
                    && i.kind == if m.v == 3 { "edge-error" } else { "edge" }
                    && i.outgoing == m.opcode_id
            }) {
                return false;
            }
            if c.successor == "new" {
                if m.successor_id == request.expected().cur
                    || x["successor"] != false
                    || x["seen"] != false
                {
                    return false;
                }
                e.semantic.prepared_successor.as_deref()
            } else {
                x.get("successor").and_then(Value::as_str)
            }
        }
        "none" => {
            let duplicate = if m.successor_id == request.expected().cur {
                true
            } else if x["successor"] == false {
                x["seen"] != false
            } else {
                x["successor"]
                    .as_str()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .is_some_and(|item| {
                        item["id"] == m.successor_id
                            && item.get("leaseID").is_none_or(Value::is_null)
                            && serde_json::from_str::<Value>(e.source.source_payload.as_str())
                                .ok()
                                .is_some_and(|source| {
                                    [
                                        ("runID", "runId"),
                                        ("wID", "functionId"),
                                        ("aID", "accountId"),
                                        ("wsID", "envId"),
                                        ("appID", "appId"),
                                    ]
                                    .iter()
                                    .any(
                                        |(item_key, source_key)| {
                                            item["data"]["identifier"][*item_key]
                                                != source["identity"][*source_key]
                                        },
                                    )
                                })
                    })
            };
            return duplicate
                && c.has_pending == Some(false)
                && c.blocked_reason.as_deref() == Some("duplicate_no_viable_successor")
                && result.state.phase == "blocked"
                && result.state.cur.is_empty()
                && result.state.exp == 0
                && result.state.tok.is_empty()
                && result.state.lease.is_empty()
                && result.lineage.as_ref().is_some_and(|l| l.current.is_none());
        }
        "pending" => {
            if c.has_pending != Some(true)
                || c.save == "different"
                || !released_predecessor(result, request)
            {
                return false;
            }
            p.get(4).and_then(Value::as_str)
        }
        "not_applied" => {
            let mut state = request.expected().clone();
            state.phase = "blocked".into();
            if result.state != state || c.blocked_reason.as_ref().is_none_or(String::is_empty) {
                return false;
            }
            p.get(4).and_then(Value::as_str)
        }
        _ => return false,
    };
    raw.is_some_and(|raw| describes_item(result, raw))
}

/// The predecessor was ACKed with no single successor to hand ownership to.
fn released_predecessor(
    result: &crate::queue::OperationResult,
    request: &PreparedQueueOperation,
) -> bool {
    let mut state = request.expected().clone();
    state.tok.clear();
    state.exp = 0;
    state.lease.clear();
    result.state == state
        && result
            .continuation
            .as_ref()
            .is_some_and(|c| c.go_effects && c.blocked_reason.is_none())
        && result
            .lineage
            .as_ref()
            .and_then(|l| l.current.as_ref())
            .is_some_and(|current| current.provenance == request.id())
}

fn valid_plan_result(
    result: &crate::queue::OperationResult,
    request: &PreparedQueueOperation,
    prestate: &[Value],
) -> bool {
    let (Some(c), Some(m)) = (result.continuation.as_ref(), request.continue_mutation()) else {
        return false;
    };
    let started = prestate
        .get(6)
        .and_then(Value::as_array)
        .and_then(|a| a.get(1))
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<i64>().ok());
    if started != Some(result.started_at_ms) {
        return false;
    }
    let valid = match c.successor.as_str() {
        "planned" => {
            c.save == "new"
                && c.has_pending == Some(m.plan.len() > 1)
                && released_predecessor(result, request)
        }
        "not_applied" => {
            let mut state = request.expected().clone();
            state.phase = "blocked".into();
            c.save == "not_applied"
                && result.state == state
                && c.blocked_reason.as_ref().is_some_and(|s| !s.is_empty())
        }
        _ => false,
    };
    valid
        && prestate
            .get(4)
            .and_then(Value::as_str)
            .is_some_and(|raw| describes_item(result, raw))
}

/// The result's item fingerprint and lineage describe exactly `raw`.
fn describes_item(result: &crate::queue::OperationResult, raw: &str) -> bool {
    let Ok(item) = serde_json::from_str::<Value>(raw) else {
        return false;
    };
    result.item_sha1.as_deref()
        == Some(
            sha1_smol::Sha1::from(raw.as_bytes())
                .digest()
                .to_string()
                .as_str(),
        )
        && result.generation == item["genID"].as_u64()
        && result
            .lineage
            .as_ref()
            .and_then(|l| l.current.as_ref())
            .is_some_and(|i| {
                item["id"].as_str() == Some(i.id.as_str())
                    && item["data"]["kind"].as_str() == Some(i.kind.as_str())
                    && item["data"]["payload"]["edge"]["incoming"].as_str()
                        == Some(i.incoming.as_str())
                    && item["data"]["payload"]["edge"]["outgoing"].as_str()
                        == Some(i.outgoing.as_str())
            })
}

// Continue has a distinct capture shape. Opaque stored strings remain opaque;
// structural observations retain the old JSON/number admission range.
pub(crate) fn validate_capture(p: &[Value], version: u32) -> bool {
    let capture = if version == 3 { 7 } else { 2 };
    if p.len() != 12
        || p[0] != capture
        || p[1].as_array().is_none_or(|a| a.len() != 31)
        || p[2].as_array().is_none_or(|a| a.len() != 18)
        || p[6].as_array().is_none_or(|a| a.len() != 5)
        || p[7].as_array().is_none_or(|a| a.len() != 8)
        || p[9].as_array().is_none_or(|a| a.len() != 3)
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
        "action",
        "action_len",
        "input",
        "input_len",
        "stack",
        "stack_rows",
        "pending",
        "successor",
        "successor_members",
        "run_members",
        "seen",
        "peek",
        "predecessor_seen",
        "unsupported",
        "refusal",
        "unsupported_counts",
    ];
    // v4 additionally observes that none of the batch's items exists yet.
    let planned = version == 4;
    if x.len() != names.len() + usize::from(planned)
        || names.iter().any(|n| !x.contains_key(*n))
        || (planned && !x.get("planned_free").is_some_and(Value::is_boolean))
        || x["v"] != capture
    {
        return false;
    }
    let observed =
        |v: &Value, limit: usize| v == false || v.as_str().is_some_and(|s| s.len() <= limit);
    let decimal = |v: &Value, max: u64| {
        v.as_str().is_some_and(|s| {
            s.parse::<u64>()
                .is_ok_and(|n| n <= max && n.to_string() == s)
        })
    };
    if !["action_len", "input_len"]
        .iter()
        .all(|n| x[*n] == false || decimal(&x[*n], (1 << 53) - 1))
        || !decimal(&x["metadata_fields"], (1 << 53) - 1)
        || !decimal(&x["stack"], i32::MAX as u64)
        || !["action", "input", "seen", "peek", "predecessor_seen"]
            .iter()
            .all(|n| {
                let limit = if matches!(*n, "action" | "input") {
                    MAX_ORDINARY_OUTPUT_BYTES
                } else {
                    65536
                };
                observed(&x[*n], limit)
            })
        || !observed(&x["successor"], 262144)
        || !observed(&x["refusal"], 128)
    {
        return false;
    }
    let Some(md) = x["md"].as_array().filter(|a| a.len() == 16) else {
        return false;
    };
    if !md
        .iter()
        .enumerate()
        .all(|(i, v)| observed(v, if i == 0 || i == 6 { 262144 } else { 128 }))
    {
        return false;
    }
    let Some(pending) = x["pending"].as_array().filter(|a| a.len() == 2) else {
        return false;
    };
    if !decimal(&pending[0], (1 << 53) - 1) || !pending[1].is_boolean() {
        return false;
    }
    for (name, size) in [
        ("successor_members", 4),
        ("unsupported", 10),
        ("unsupported_counts", 4),
    ] {
        if x[name]
            .as_array()
            .is_none_or(|a| a.len() != size || !a.iter().all(|v| observed(v, 65536)))
        {
            return false;
        }
    }
    for (name, max, limit) in [
        ("stack_rows", crate::MAX_STEP_COUNT as u64, 1024),
        ("run_members", 6, 128),
    ] {
        let Some(rows) = x[name].as_array().filter(|a| a.len() == 2) else {
            return false;
        };
        let Some(n) = rows[0].as_u64().filter(|n| *n <= max) else {
            return false;
        };
        // Redis cjson encodes an empty list as {}, exactly as version 1 heads.
        if n == 0 {
            if rows[1] != serde_json::json!({}) {
                return false;
            }
        } else if rows[1].as_array().is_none_or(|a| {
            a.len() != n as usize
                || !a
                    .iter()
                    .all(|v| v.as_str().is_some_and(|s| s.len() <= limit))
        }) {
            return false;
        }
    }
    true
}
