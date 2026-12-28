//! Inactive C coordinator. All authority stays under the existing State mutex.
use super::*;
use crate::operation_store::{
    self as store, OperationKind, OperationSnapshot, terminal_store as sql,
};
use native_step_state::{
    operation_inspect::{OperationInspection, OperationProof},
    queue::{FinalizingOwner, PreparedQueueOperation, QueueOutcome, ScanMode},
    terminal::{
        GoDriverOutputDataV1, GoErrorFieldDataV1, PinnedEventIdentityV1, TerminalBinding,
        TerminalInputV1, TerminalOutputV1, TerminalPayload, TerminalStatus,
        history_result_output_from_driver_data, standard_error_from_driver_data,
    },
};
use sdk_transport::sdk_response::{
    ParsedOutput, SdkDisposition, SdkResponseError, SdkResponseFailure,
};
use serde_json::Value;

#[derive(Debug, PartialEq, Eq)]
pub enum TerminalDispatchResult {
    Idle,
    Waiting,
    Unresolved,
    Durable { run_id: String },
    Reconciled { run_id: String },
}
/// How the run ends: the SDK's final result, or a non-retriable failure.
enum RunEnd {
    Completed(ParsedOutput),
    /// No Go driver response carries an error: a generic message.
    Failed(String),
    /// Go DriverResponse.StandardError() (as `error_json`) and Output of a
    /// failed SDK request. `fallback` is used when the payload cannot carry
    /// them.
    DriverFailed {
        error_json: String,
        output: TerminalOutputV1,
        fallback: String,
    },
    /// Go executor.Cancel: Finalize with Optional.Cancel and an empty driver
    /// response, so function.finished has neither `result` nor `error`.
    Cancelled,
}
struct ArmFence {
    closed: Arc<AtomicBool>,
    confirmed: bool,
}
impl ArmFence {
    fn new(s: &State) -> Self {
        Self {
            closed: s.policy.closed.clone(),
            confirmed: false,
        }
    }
    fn confirm(&mut self) {
        self.confirmed = true;
    }
}
impl Drop for ArmFence {
    fn drop(&mut self) {
        if !self.confirmed {
            self.closed.store(true, Ordering::SeqCst);
        }
    }
}
impl EffectDispatcher {
    /// Only an actual sealed RunComplete proposal supplies completion authority.
    /// Request/Blocked SDK failures belong to D and never enter this method.
    pub async fn complete_owned_sdk(
        &self,
        proposal: OwnedSdkProposal,
    ) -> Result<TerminalDispatchResult, OwnedSdkError> {
        let (response, owner, invocation) = proposal.into_terminal_parts();
        let SdkDisposition::RunComplete(output) = response.disposition else {
            return Err(OwnedSdkError::Dispatch(DispatchError::Invariant));
        };
        self.finish_owned(owner, invocation, RunEnd::Completed(output))
            .await
    }

    /// Finalizes the run as Failed with a non-retriable error. Go:
    /// executor.finalize with a failing driver response (function.failed).
    pub async fn fail_owned_sdk(
        &self,
        authority: OwnedSdkAuthority,
        message: String,
    ) -> Result<TerminalDispatchResult, OwnedSdkError> {
        let (owner, invocation) = authority.into_parts();
        self.finish_owned(owner, invocation, RunEnd::Failed(message))
            .await
    }

    /// Finalizes the run as Failed after an SDK request failed for good.
    /// Go: HandleResponse with a non-retryable resp.Err -> Finalize; the
    /// function.finished/failed `error` is resp.StandardError() and its
    /// `result` resp.Output (functionFinishedData.setResponse). `message` is
    /// stored instead when Go has no driver response for the failure
    /// (generator parse errors, Rust-only profile refusals).
    pub async fn fail_owned_sdk_response(
        &self,
        authority: OwnedSdkAuthority,
        failure: &SdkResponseFailure,
        message: String,
    ) -> Result<TerminalDispatchResult, OwnedSdkError> {
        let end = match driver_failure(failure) {
            Some((err, output)) => driver_end(&err, &output, message),
            None => RunEnd::Failed(message),
        };
        let (owner, invocation) = authority.into_parts();
        self.finish_owned(owner, invocation, end).await
    }

    /// Finalizes the run as Failed on an error the executor raised itself
    /// while handling an opcode. Go: HandleResponse's fail-early path sets the
    /// response's error to `name` and its output to the serialized
    /// StandardError under "error".
    pub async fn fail_owned_sdk_opcode(
        &self,
        authority: OwnedSdkAuthority,
        name: &str,
        message: &str,
        stack: &str,
    ) -> Result<TerminalDispatchResult, OwnedSdkError> {
        let mut error = serde_json::json!({
            "error": format!("{name}: {message}"),
            "name": name,
            "message": message,
        });
        let mut fallback = format!("{name}: {message}");
        // Go StandardError omits an empty stack.
        if !stack.is_empty() {
            error["stack"] = stack.into();
            fallback = format!("{fallback}: {stack}");
        }
        let output =
            GoDriverOutputDataV1::RawJson(serde_json::json!({ "error": error }).to_string());
        let end = driver_end(name, &output, fallback);
        let (owner, invocation) = authority.into_parts();
        self.finish_owned(owner, invocation, end).await
    }

    /// Finalizes a run with an executor-generated Go StandardError whose
    /// `error`, `name`, and `message` fields are already known.
    pub async fn fail_owned_sdk_standard(
        &self,
        authority: OwnedSdkAuthority,
        name: &str,
        error: &str,
        message: &str,
    ) -> Result<TerminalDispatchResult, OwnedSdkError> {
        let output = standard_error_output(error, name, message);
        let end = driver_end(name, &output, error.to_owned());
        let (owner, invocation) = authority.into_parts();
        self.finish_owned(owner, invocation, end).await
    }

    /// Finalizes the run as Cancelled after a matching cancellation event
    /// (Go executor.Cancel -> Finalize with Optional.Cancel). No SDK response
    /// is used: a response already received for this item is discarded.
    pub async fn cancel_owned_sdk(
        &self,
        authority: OwnedSdkAuthority,
    ) -> Result<TerminalDispatchResult, OwnedSdkError> {
        let (owner, invocation) = authority.into_parts();
        self.finish_owned(owner, invocation, RunEnd::Cancelled)
            .await
    }

    async fn finish_owned(
        &self,
        owner: ObservedOwner,
        mut invocation: super::owned_sdk::SdkInvocationGuard,
        end: RunEnd,
    ) -> Result<TerminalDispatchResult, OwnedSdkError> {
        self.bounded(move |state| {
            Box::pin(async move {
                if !Arc::ptr_eq(&invocation.closed, &state.policy.closed)
                    || !state
                        .sdk_invocations
                        .get(&owner.item_key())
                        .and_then(std::sync::Weak::upgrade)
                        .is_some_and(|r| Arc::ptr_eq(&r, &invocation._reservation))
                {
                    return Err(DispatchError::Closed);
                }
                let authority = state.http_authority(owner).await?;
                let (facts, running) = state.http_facts(authority.owner.run_id()).await?;
                if !running {
                    return Err(DispatchError::Closed);
                }
                let authority = state.http_authority(authority.owner).await?;
                let history_fields = authority.owner.native.history_item_fields();
                let (attempt, group_id) = history_fields.ok_or(DispatchError::Invariant)?;
                let now = state.time().await?;
                let text = format!(
                    "{}Z",
                    crate::intake::sqlite_timestamp(now).replace(' ', "T")
                );
                let source = &facts.retained.source;
                let event = source.event().map_err(|_| DispatchError::Invariant)?;
                let pins = if matches!(
                    event.name.as_str(),
                    "inngest/function.finished" | "inngest/function.failed"
                ) {
                    vec![]
                } else {
                    let id = || {
                        crate::intake::random_ulid(now)
                            .map(|v| crate::intake::ulid_string(&v))
                            .map_err(|_| DispatchError::Invariant)
                    };
                    let mut pins = vec![PinnedEventIdentityV1 {
                        external_id: id()?,
                        internal_id: id()?,
                    }];
                    if !matches!(end, RunEnd::Completed(_)) {
                        // function.failed / function.cancelled reuse the run id.
                        pins.push(PinnedEventIdentityV1 {
                            external_id: source.identity().run_id.clone(),
                            internal_id: id()?,
                        });
                    }
                    pins
                };
                let binding = TerminalBinding::from_data(
                    facts.retained.facts.clone(),
                    facts
                        .retained
                        .witness
                        .metadata()
                        .get("id")
                        .ok_or(DispatchError::Invariant)?
                        .clone(),
                )
                .map_err(|_| DispatchError::Invariant)?;
                // Projection, representation and recursion are decided once before T1.
                let terminal = match end {
                    RunEnd::Completed(output) => TerminalPayload::new(
                        &binding,
                        TerminalInputV1 {
                            status: TerminalStatus::Completed,
                            finished_at_ms: now,
                            finished_at: text,
                            output: terminal_output(output)?,
                            error_json: None,
                            pinned_ids: pins,
                            attempt,
                            group_id: group_id.clone(),
                            history_result: None,
                        },
                    )
                    .map_err(|_| DispatchError::Invariant)?,
                    RunEnd::Failed(message) => {
                        generic_failure(&binding, now, text, pins, message, attempt, group_id.clone())?
                    }
                    RunEnd::Cancelled => TerminalPayload::new(
                        &binding,
                        TerminalInputV1 {
                            status: TerminalStatus::Cancelled,
                            finished_at_ms: now,
                            finished_at: text,
                            output: TerminalOutputV1::Absent,
                            error_json: None,
                            pinned_ids: pins,
                            attempt: 0,
                            group_id: Some(uuid::Uuid::new_v4().to_string()),
                            history_result: None,
                        },
                    )
                    .map_err(|_| DispatchError::Invariant)?,
                    // Untyped error_json: the SQL retention seal admits no
                    // typed error_encoding.
                    RunEnd::DriverFailed {
                        error_json,
                        output,
                        fallback,
                    } => match TerminalPayload::new(
                        &binding,
                        TerminalInputV1 {
                            status: TerminalStatus::Failed,
                            finished_at_ms: now,
                            finished_at: text.clone(),
                            output,
                            error_json: Some(error_json),
                            pinned_ids: pins.clone(),
                            attempt,
                            group_id: group_id.clone(),
                            history_result: None,
                        },
                    ) {
                        Ok(terminal) => terminal,
                        Err(e) => {
                            eprintln!(
                                "inngest-service: SDK error not representable ({e:?}); storing {fallback:?}"
                            );
                            generic_failure(
                                &binding,
                                now,
                                text,
                                pins,
                                fallback,
                                attempt,
                                group_id.clone(),
                            )?
                        }
                    },
                };
                let prepared = state
                    .queue
                    .prepare_terminal(&authority.owner.native, &terminal)
                    .await;
                let prepared = state.preparation(prepared)?.ok_or(DispatchError::Closed)?;
                state.reserve_send()?;
                let at = state.time().await?;
                if prepared
                    .stored()
                    .envelope()
                    .send_deadline_ms
                    .saturating_sub(at)
                    < 7000
                {
                    return Err(DispatchError::Closed);
                }
                let admission = state.schedule_admission(&facts, at)?;
                // Failures before arming touch no shared state and stay with
                // this run (its invocation is marked spent). From here on an
                // unconfirmed exit closes the coordinator.
                let mut fence = ArmFence::new(state);
                let armed = state
                    .policy
                    .sql(store::arm_trusted(
                        &state.pool,
                        prepared.stored(),
                        &admission,
                    ))
                    .await?;
                let store::ArmResult::Inserted(permit) = armed else {
                    return Ok(TerminalDispatchResult::Unresolved);
                };
                let armed = permit.consume();
                let original = armed.snapshot();
                state.reserve_send()?;
                let _outcome = state.queue.apply(&prepared, &mut state.policy).await;
                let Some(proof) = state.terminal_proof(original).await? else {
                    return Ok(TerminalDispatchResult::Unresolved);
                };
                let confirmed = state
                    .policy
                    .sql(sql::commit_t2(&state.pool, original, &proof))
                    .await?;
                invocation.consume_terminal(&confirmed);
                let run_id = crate::intake::ulid_string(&terminal.payload().source.run_id);
                if state.policy.closed() {
                    fence.confirm();
                    return Ok(TerminalDispatchResult::Durable { run_id });
                }
                let Some(owner) =
                    prepared.finalizing_owner(&QueueOutcome::Already(proof.result().clone()))
                else {
                    return Err(DispatchError::Invariant);
                };
                // T2 consumes SDK authority, but cleanup preparation and its
                // SQL acknowledgement still belong to this same C unit.
                let result = state.cleanup_confirmed(confirmed, owner).await?;
                fence.confirm();
                Ok(result)
            })
        })
        .await
        .map_err(OwnedSdkError::Dispatch)
    }
    /// Cold positive history recovery, never another SDK invocation or T1 resend.
    pub async fn recover_terminal(&self) -> Result<TerminalDispatchResult, DispatchError> {
        self.bounded(|s| Box::pin(s.recover_terminal())).await
    }
}

/// Go `StandardError.Serialize("error")`: struct field order is part of the
/// output string returned by the legacy functionRun GraphQL resolver.
fn standard_error_output(error: &str, name: &str, message: &str) -> GoDriverOutputDataV1 {
    let quote = |value: &str| {
        native_step_state::go_json::go_json(&Value::String(value.to_owned()))
            .expect("a string always has a Go-compatible JSON encoding")
    };
    GoDriverOutputDataV1::RawJson(format!(
        "{{\"error\":{{\"error\":{},\"name\":{},\"message\":{}}}}}",
        quote(error),
        quote(name),
        quote(message)
    ))
}
impl State {
    pub(super) async fn inspect_terminal_receipts(
        &mut self,
        runs: &[[u8; 16]],
    ) -> Result<(), DispatchError> {
        for run in runs {
            let original = self.policy.sql(sql::original_t1(&self.pool, *run)).await?;
            let proof = self
                .terminal_proof(&original)
                .await?
                .ok_or(DispatchError::Invariant)?;
            self.policy
                .sql(sql::verify_t2(&self.pool, &original, &proof))
                .await?;
        }
        Ok(())
    }
    async fn terminal_proof(
        &mut self,
        s: &OperationSnapshot,
    ) -> Result<Option<OperationProof>, DispatchError> {
        match self
            .operation_inspector
            .inspect_operation(s.operation())
            .await
        {
            Ok(OperationInspection::Proven(p)) => Ok(Some(p)),
            Ok(OperationInspection::Wait { .. }) => Ok(None),
            // Native terminal expired-absence is deliberately uncertain. Never carry.
            _ => {
                self.policy.close();
                Err(DispatchError::Invariant)
            }
        }
    }
    pub(super) async fn recover_c_snapshot(
        &mut self,
        s: &OperationSnapshot,
    ) -> Result<bool, DispatchError> {
        // Ordinary A/B admission can recover C while holding this same State.
        // A dropped SQL acknowledgement must close it before that mutex unlocks.
        let mut fence = ArmFence::new(self);
        let result: Result<bool, DispatchError> = async {
            let Some(proof) = self.terminal_proof(s).await? else {
                return Ok(false);
            };
            if s.operation().envelope().kind == OperationKind::TerminalIntent {
                self.policy
                    .sql(sql::commit_t2(&self.pool, s, &proof))
                    .await?;
            } else {
                let original = self
                    .policy
                    .sql(sql::original_t1(
                        &self.pool,
                        s.operation().envelope().source.run_id,
                    ))
                    .await?;
                let Some(t1) = self.terminal_proof(&original).await? else {
                    return Ok(false);
                };
                let confirmed = self
                    .policy
                    .sql(sql::verify_t2(&self.pool, &original, &t1))
                    .await?;
                if s.operation().envelope().kind == OperationKind::FinalizeCleanup {
                    self.policy
                        .sql(sql::commit_t4(&self.pool, s, &proof, &confirmed))
                        .await?;
                } else {
                    self.policy
                        .sql(sql::confirm_finalizing(&self.pool, s, &proof, &confirmed))
                        .await?;
                }
            }
            Ok(true)
        }
        .await;
        if result.is_ok() {
            fence.confirm();
        }
        result
    }

    async fn send_finalizing(
        &mut self,
        p: &PreparedQueueOperation,
        confirmed: &sql::ConfirmedT2,
    ) -> Result<Option<OperationProof>, DispatchError> {
        self.reserve_send()?;
        let now = self.time().await?;
        if p.stored().envelope().send_deadline_ms.saturating_sub(now) < 7000 {
            return Ok(None);
        }
        let mut fence = ArmFence::new(self);
        let arm = self
            .policy
            .sql(sql::arm_finalizing(&self.pool, p.stored(), confirmed, now))
            .await?;
        let store::ArmResult::Inserted(permit) = arm else {
            return Ok(None);
        };
        let original = permit.consume();
        let snapshot = original.snapshot();
        if snapshot.operation() != p.stored()
            || snapshot.revision() != 0
            || snapshot.state() != store::OperationState::Pending
        {
            return Err(DispatchError::Invariant);
        }
        self.reserve_send()?;
        let _outcome = self.queue.apply(p, &mut self.policy).await;
        let Some(proof) = self.terminal_proof(snapshot).await? else {
            return Ok(None);
        };
        if p.stored().envelope().kind == OperationKind::FinalizeCleanup {
            self.policy
                .sql(sql::commit_t4(&self.pool, snapshot, &proof, confirmed))
                .await?;
        } else {
            self.policy
                .sql(sql::confirm_finalizing(
                    &self.pool, snapshot, &proof, confirmed,
                ))
                .await?;
        }
        fence.confirm();
        Ok(Some(proof))
    }
    async fn cleanup_confirmed(
        &mut self,
        confirmed: sql::ConfirmedT2,
        mut owner: FinalizingOwner,
    ) -> Result<TerminalDispatchResult, DispatchError> {
        let run_id = owner.run_id().to_owned();
        let now = self.time().await?;
        if owner.state().exp.saturating_sub(now) < 7000 {
            return Ok(TerminalDispatchResult::Durable { run_id });
        }
        // A live finalizing tuple can renew only through its own durable journal.
        if owner.state().exp.saturating_sub(now) < 12000 {
            let p = self.queue.prepare_finalizing_renew(&owner).await;
            let Some(p) = self.preparation(p)? else {
                return Ok(TerminalDispatchResult::Durable { run_id });
            };
            let Some(proof) = self.send_finalizing(&p, &confirmed).await? else {
                return Ok(TerminalDispatchResult::Unresolved);
            };
            owner = p
                .finalizing_owner(&QueueOutcome::Already(proof.result().clone()))
                .ok_or(DispatchError::Invariant)?;
        }
        let p = self
            .queue
            .prepare_cleanup(&owner, confirmed.binding())
            .await;
        let Some(p) = self.preparation(p)? else {
            return Ok(TerminalDispatchResult::Durable { run_id });
        };
        if self.send_finalizing(&p, &confirmed).await?.is_some() {
            Ok(TerminalDispatchResult::Reconciled { run_id })
        } else {
            Ok(TerminalDispatchResult::Unresolved)
        }
    }
    async fn recover_terminal(&mut self) -> Result<TerminalDispatchResult, DispatchError> {
        // Read every SQL obligation before choosing ANY C mutation. Closed
        // processes may prove history, but never clear a fence or gain a send.
        let mut fence = ArmFence::new(self);
        let receipts = self
            .policy
            .sql(sql::execution_inventory(&self.pool))
            .await?;
        let pending = self
            .policy
            .sql(store::pending_operations(&self.pool))
            .await?;
        let schedules = self
            .policy
            .sql(schedule_store::pending_prepared(&self.pool, 33))
            .await?;
        if receipts.len() + pending.len() + schedules.len() > 32 {
            return Err(DispatchError::Store);
        }
        for s in &pending {
            if !is_c_operation(s.operation()) {
                return Ok(TerminalDispatchResult::Waiting);
            }
            if !self.recover_c_snapshot(s).await? {
                return Ok(TerminalDispatchResult::Waiting);
            }
        }
        let receipts = self
            .policy
            .sql(sql::execution_inventory(&self.pool))
            .await?;
        if receipts.is_empty() {
            fence.confirm();
            return Ok(TerminalDispatchResult::Idle);
        }
        let run = receipts[0];
        let run_id = crate::intake::ulid_string(&run);
        let original = self.policy.sql(sql::original_t1(&self.pool, run)).await?;
        let Some(proof) = self.terminal_proof(&original).await? else {
            return Ok(TerminalDispatchResult::Waiting);
        };
        let confirmed = self
            .policy
            .sql(sql::verify_t2(&self.pool, &original, &proof))
            .await?;
        if self.policy.closed()
            || self
                .policy
                .sql(schedule_store::has_recovery_fence(&self.pool))
                .await?
        {
            self.policy.close();
            fence.confirm();
            return Ok(TerminalDispatchResult::Durable { run_id });
        }
        // Pending A still requires full ordinary scan/inspection before cleanup.
        let scan = self.scan().await?;
        if scan.ordinary_waiting || scan.recovery.is_some() || scan.rows.iter().any(|r| r.absent) {
            fence.confirm();
            return Ok(TerminalDispatchResult::Waiting);
        }
        // Reuse a still-current T1 tuple. Preparation validates exact live state;
        // otherwise discover finalizing-only candidates without ordinary admission.
        let t1 = PreparedQueueOperation::from_bytes(
            original.operation().as_bytes(),
            original.operation().sha256(),
        )
        .map_err(|_| DispatchError::Invariant)?;
        if let Some(owner) = t1.finalizing_owner(&QueueOutcome::Already(proof.result().clone()))
            && owner.state().exp.saturating_sub(self.time().await?) >= 7000
        {
            let out = self.cleanup_confirmed(confirmed, owner).await?;
            fence.confirm();
            return Ok(out);
        }
        let facts = self.trusted(&run_id).await?;
        for mode in [ScanMode::Ready, ScanMode::Expired, ScanMode::Ready] {
            let candidates = self
                .queue
                .scan_finalizing(mode)
                .await
                .map_err(|_| DispatchError::Native)?;
            for c in candidates {
                if c.run_id() != run_id {
                    continue;
                }
                if c.terminal().as_bytes() != confirmed.terminal().as_bytes() {
                    return Err(DispatchError::Invariant);
                }
                let p = match mode {
                    ScanMode::Ready => self.queue.prepare_finalizing_claim(&facts.native, c).await,
                    ScanMode::Expired => {
                        self.queue
                            .prepare_finalizing_scavenge(&facts.native, c)
                            .await
                    }
                };
                let Some(p) = self.preparation(p)? else {
                    continue;
                };
                let Some(proof) = self.send_finalizing(&p, &confirmed).await? else {
                    return Ok(TerminalDispatchResult::Unresolved);
                };
                let Some(owner) =
                    p.finalizing_owner(&QueueOutcome::Already(proof.result().clone()))
                else {
                    // Scavenge clears an expired finalizing owner. A separate
                    // actual Ready claim, with its own journal, acquires the
                    // next finalizing tuple; scavenge itself grants no owner.
                    if matches!(mode, ScanMode::Expired) && proof.result().state.exp == 0 {
                        continue;
                    }
                    return Err(DispatchError::Invariant);
                };
                let out = self.cleanup_confirmed(confirmed, owner).await?;
                fence.confirm();
                return Ok(out);
            }
        }
        fence.confirm();
        Ok(TerminalDispatchResult::Durable { run_id })
    }
}
pub(super) fn is_c_operation(op: &store::StoredOperation) -> bool {
    matches!(
        op.envelope().kind,
        OperationKind::TerminalIntent | OperationKind::FinalizeCleanup
    ) || matches!(
        op.envelope().kind,
        OperationKind::Claim | OperationKind::Renew | OperationKind::Scavenge
    ) && serde_json::from_str::<serde_json::Value>(&op.envelope().semantic.mutation)
        .ok()
        .is_some_and(|m| !m["finalizing"].is_null())
}

/// The terminal payload of a failure without a Go driver error.
fn generic_failure(
    binding: &TerminalBinding,
    now: i64,
    finished_at: String,
    pins: Vec<PinnedEventIdentityV1>,
    message: String,
    attempt: i64,
    group_id: Option<String>,
) -> Result<TerminalPayload, DispatchError> {
    // Plain object-of-strings error_json: the untyped projection admits only
    // string fields.
    let message: String = message
        .chars()
        .map(|c| {
            if "<>&\u{2028}\u{2029}".contains(c) {
                '?'
            } else {
                c
            }
        })
        .collect();
    let error_json = serde_json::to_string(&std::collections::BTreeMap::from([
        ("message", message.as_str()),
        ("name", "Error"),
    ]))
    .map_err(|_| DispatchError::Invariant)?;
    TerminalPayload::new(
        binding,
        TerminalInputV1 {
            status: TerminalStatus::Failed,
            finished_at_ms: now,
            finished_at,
            output: TerminalOutputV1::Text(message),
            error_json: Some(error_json),
            pinned_ids: pins,
            attempt,
            group_id,
            history_result: None,
        },
    )
    .map_err(|_| DispatchError::Invariant)
}

/// The end of a run that failed with a driver response error `err` and
/// `output`; `fallback` is stored when Go's forms cannot be represented.
fn driver_end(err: &str, output: &GoDriverOutputDataV1, fallback: String) -> RunEnd {
    let fields = standard_error_from_driver_data(Some(err), output)
        .and_then(|error| error.string_fields_json())
        .map_err(|e| e.to_string())
        .and_then(|error_json| {
            history_result_output_from_driver_data(Some(err), output)
                .map(|output| (error_json, output))
                .map_err(|e| format!("{e:?}"))
        });
    match fields {
        Ok((error_json, output)) => RunEnd::DriverFailed {
            error_json,
            output,
            fallback,
        },
        Err(error) => {
            eprintln!(
                "inngest-service: SDK error not representable ({error}); storing {fallback:?}"
            );
            RunEnd::Failed(fallback)
        }
    }
}

/// Go httpdriver.HandleHttpResponse for a failed non-generator response:
/// the DriverResponse Err (SetError) and Output (ParseResponse(body), or
/// state.FatalUpstreamError for a non-SDK non-2xx, which decode already
/// built). None where Go has no such driver response: generator parse
/// errors and Rust-only profile refusals.
fn driver_failure(failure: &SdkResponseFailure) -> Option<(String, GoDriverOutputDataV1)> {
    if !matches!(
        failure.error,
        SdkResponseError::HttpStatus(_)
            | SdkResponseError::NoRetry
            | SdkResponseError::RetryAt
            | SdkResponseError::NotSdk
    ) {
        return None;
    }
    let output = match failure.output.as_ref()? {
        ParsedOutput::Empty => GoDriverOutputDataV1::Nil,
        // ParseResponse's map[string]any.
        ParsedOutput::Object(raw) => GoDriverOutputDataV1::Map(
            serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(raw)
                .ok()?
                .into_iter()
                .map(|(k, v)| (k, GoErrorFieldDataV1::Json(v)))
                .collect(),
        ),
        ParsedOutput::RawJson(raw) => {
            GoDriverOutputDataV1::RawJson(String::from_utf8(raw.clone()).ok()?)
        }
        ParsedOutput::Text(text) => GoDriverOutputDataV1::Text(text.clone()),
    };
    let source = &failure.source;
    let success = (200..300).contains(&source.status);
    // The order of SetError calls in HandleHttpResponse; the last one wins.
    let mut err = (!success).then(|| format!("invalid status code: {}", source.status));
    if source.no_retry {
        err = Some("NonRetriableError".to_owned());
    }
    if source.retry_at_ms.is_some() {
        // queue.RetryAtError keeps its cause's message ("retry at" for nil).
        err = Some(err.unwrap_or_else(|| "retry at".to_owned()));
    }
    if success && !source.is_sdk {
        // httpdriver.ErrNotSDK (syscode.Error.Error() is its Message).
        err = Some("The response did not come from an Inngest SDK".to_owned());
    }
    Some((err?, output))
}

fn terminal_output(output: ParsedOutput) -> Result<TerminalOutputV1, DispatchError> {
    Ok(match output {
        ParsedOutput::Empty => TerminalOutputV1::Empty,
        ParsedOutput::Object(b) => {
            TerminalOutputV1::Object(String::from_utf8(b).map_err(|_| DispatchError::Invariant)?)
        }
        ParsedOutput::RawJson(b) => {
            TerminalOutputV1::RawJson(String::from_utf8(b).map_err(|_| DispatchError::Invariant)?)
        }
        ParsedOutput::Text(s) => TerminalOutputV1::Text(s),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sdk_transport::sdk_http::SdkHttpResponse;

    fn failure(
        status: u16,
        is_sdk: bool,
        no_retry: bool,
        retry_at: bool,
        body: &str,
    ) -> SdkResponseFailure {
        sdk_transport::sdk_response::decode(SdkHttpResponse {
            status,
            body: body.as_bytes().to_vec(),
            sdk_version: is_sdk.then(|| "js:v4.26.2".to_owned()),
            request_version: 2,
            is_sdk,
            no_retry,
            retry_after: retry_at.then(|| "120".to_owned()),
            retry_at_ms: retry_at.then_some(1_800_000_120_000),
            content_type: Some("application/json".to_owned()),
        })
        .unwrap_err()
    }

    /// The `error_json` Go would publish for the failure, or None.
    fn error_json(failure: &SdkResponseFailure) -> Option<String> {
        let (err, output) = driver_failure(failure)?;
        Some(
            standard_error_from_driver_data(Some(&err), &output)
                .and_then(|e| e.string_fields_json())
                .unwrap(),
        )
    }

    #[test]
    fn driver_failure_err_follows_go_handle_http_response() {
        const BODY: &str = r#"{"name":"Error","message":"boom"}"#;
        let err = |f: SdkResponseFailure| driver_failure(&f).map(|(err, _)| err);
        // SetError order: status, then NonRetriableError, RetryAtError keeps
        // its cause, ErrNotSDK for a 2xx that is not from an SDK.
        assert_eq!(
            err(failure(500, true, false, false, BODY)).as_deref(),
            Some("invalid status code: 500")
        );
        assert_eq!(
            err(failure(400, true, true, false, BODY)).as_deref(),
            Some("NonRetriableError")
        );
        assert_eq!(
            err(failure(500, true, false, true, BODY)).as_deref(),
            Some("invalid status code: 500")
        );
        assert_eq!(
            err(failure(200, true, true, false, BODY)).as_deref(),
            Some("NonRetriableError")
        );
        assert_eq!(
            err(failure(200, true, false, true, BODY)).as_deref(),
            Some("retry at")
        );
        assert_eq!(
            err(failure(200, false, false, false, BODY)).as_deref(),
            Some("The response did not come from an Inngest SDK")
        );
        // A generator parse error has no Go driver response.
        assert_eq!(err(failure(206, true, false, false, "[{")), None);
    }

    #[test]
    fn sdk_error_body_becomes_the_go_standard_error() {
        // TS SDK 4.x function-rejected body: name, message and stack win over
        // the defaults; `error` is resp.Err. Keys are sorted and strings use
        // Go's escaping, as in the published function.finished event.
        let body = r#"{"name":"NonRetriableError","message":"child <boom>","stack":"NonRetriableError: child <boom>\n    at fn","__serialized":true}"#;
        assert_eq!(
            error_json(&failure(400, true, true, false, body)).unwrap(),
            r#"{"error":"NonRetriableError","message":"child \u003cboom\u003e","name":"NonRetriableError","stack":"NonRetriableError: child \u003cboom\u003e\n    at fn"}"#
        );
        // An {"error": {...}} body: Go processErrorFields reads the inner map.
        assert_eq!(
            error_json(&failure(
                500,
                true,
                false,
                false,
                r#"{"error":{"name":"TypeError","message":"x is undefined"}}"#
            ))
            .unwrap(),
            r#"{"error":"invalid status code: 500","message":"x is undefined","name":"TypeError"}"#
        );
        // A non-SDK upstream error: decode built Go's FatalUpstreamError.
        let upstream = error_json(&failure(502, false, false, false, "bad gateway")).unwrap();
        assert!(
            upstream.starts_with(
                r#"{"error":"Your server returned HTTP 502 before the SDK responded.","message":"Your server returned HTTP 502 before the SDK responded.","name":"Server returned a fatal error","stack":"#
            ),
            "{upstream}"
        );
    }

    // DATA adapter only, not sealed SDK authority. The native codec cannot
    // catch a service adapter changing Empty to raw null or compacting tokens.
    #[test]
    fn terminal_adapter_preserves_exact_decoder_representation_and_bytes() {
        for (input, expected) in [
            (ParsedOutput::Empty, TerminalOutputV1::Empty),
            (
                ParsedOutput::Object(b"{\"v\":1.0}".to_vec()),
                TerminalOutputV1::Object("{\"v\":1.0}".into()),
            ),
            (
                ParsedOutput::RawJson(b" null ".to_vec()),
                TerminalOutputV1::RawJson(" null ".into()),
            ),
            (
                ParsedOutput::RawJson(b"[9007199254740993,1e0]".to_vec()),
                TerminalOutputV1::RawJson("[9007199254740993,1e0]".into()),
            ),
            (
                ParsedOutput::Text("quoted \"text\"".into()),
                TerminalOutputV1::Text("quoted \"text\"".into()),
            ),
        ] {
            assert_eq!(terminal_output(input).unwrap(), expected);
        }
    }

    #[test]
    fn generated_limit_errors_keep_go_standard_error_fields() {
        for (error, name, message) in [
            (
                "function has too many steps",
                "InngestErrFunctionOverflowed",
                "The function run exceeded the step limit of 1 steps.",
            ),
            (
                "InngestErrStateOverflowed: The function run exceeded the state size limit of 17 bytes.",
                "InngestErrStateOverflowed",
                "The function run exceeded the state size limit of 17 bytes.",
            ),
        ] {
            let output = standard_error_output(error, name, message);
            let GoDriverOutputDataV1::RawJson(raw_output) = output else {
                panic!("generated limit error should be raw JSON");
            };
            assert_eq!(
                raw_output,
                format!(
                    "{{\"error\":{{\"error\":\"{error}\",\"name\":\"{name}\",\"message\":\"{message}\"}}}}"
                )
            );
            let RunEnd::DriverFailed { error_json, .. } = driver_end(
                name,
                &GoDriverOutputDataV1::RawJson(raw_output),
                error.to_owned(),
            ) else {
                panic!("Go StandardError must remain a driver failure");
            };
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&error_json).unwrap(),
                serde_json::json!({"error": error, "name": name, "message": message})
            );
        }
    }
}
