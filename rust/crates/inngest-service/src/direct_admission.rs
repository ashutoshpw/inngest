//! Atomic direct queue admission for function semaphores, step concurrency,
//! and start throttles. The caller verifies the exact native queue lease and
//! retained SQL owner before invoking the Lua transaction here.

use native_step_state::{
    queue_consumer::RunInfo,
    queue_item::{Item, KIND_EDGE, KIND_EDGE_ERROR, KIND_SLEEP, KIND_START, QueueItem},
    queue_store::{QueueKeys, QueueStore, WakeRequeueOutcome},
    schedule::{ScheduleConcurrencyV1, ScheduleConstraintsV1},
};
use redis::{Script, aio::ConnectionLike};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, SqlitePool};
use std::{
    collections::BTreeMap,
    sync::LazyLock,
    time::{SystemTime, UNIX_EPOCH},
};
use ulid::Ulid;

const MAX_BUCKETS: usize = 8;
const MAX_CAPACITY: i64 = i32::MAX as i64;
const WAITER_SCAN_LIMIT: isize = 31;
#[cfg(test)]
const MAX_HANDOFF_SCAN_PAGES: usize = 128;
#[cfg(test)]
const PRIORITY_HANDOFF_PROTOCOL_VERSION: u8 = 1;
#[cfg(test)]
const DEFAULT_PRIORITY_HANDOFF_EPOCH: u64 = 1;

#[cfg(test)]
pub(crate) fn priority_handoff_protocol_value_for_test(epoch: u64) -> String {
    format!("priority-handoff:v{PRIORITY_HANDOFF_PROTOCOL_VERSION}:{epoch}")
}

static ACQUIRE: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_admission_acquire.lua")));
static RENEW: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_admission_renew.lua")));
static RELEASE: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_admission_release.lua")));
static REMOVE_WAITER: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_admission_waiter_remove.lua")));
#[cfg(test)]
static RESERVE_WAITER: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_admission_handoff_scan.lua")));

/// Same wire shape as the persistent `RunHold` used by direct fn concurrency.
/// Keeping the shape identical lets the terminal recovery/release path consume
/// a hold written atomically with the other start constraints.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FunctionHold {
    pub version: u8,
    pub account_id: String,
    pub function_id: String,
    pub buckets: Vec<FunctionBucket>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FunctionBucket {
    pub usage: String,
    pub capacity: String,
    pub limit: i64,
    pub weight: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AdmissionOutcome {
    Admitted,
    AlreadyHeld,
    Limited {
        retry_at_ms: Option<i64>,
        capacity_wakeup: Option<CapacityWakeup>,
    },
    Terminal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CapacityWakeup {
    pub usage: String,
    pub generation: i64,
}

#[derive(Debug)]
pub(crate) enum AdmissionError {
    Invalid(&'static str),
    Sql(sqlx::Error),
    Queue(native_step_state::queue_store::QueueError),
    RetainedSource(crate::operation_store::StoreError),
    Redis(redis::RedisError),
    Script(&'static str),
}

impl std::fmt::Display for AdmissionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
            Self::Sql(error) => write!(formatter, "direct admission SQL: {error}"),
            Self::Queue(error) => write!(formatter, "direct admission queue: {error}"),
            Self::RetainedSource(error) => write!(formatter, "direct admission source: {error}"),
            Self::Redis(error) => write!(formatter, "direct admission Valkey: {error}"),
            Self::Script(message) => write!(formatter, "direct admission: {message}"),
        }
    }
}

impl std::error::Error for AdmissionError {}

impl From<sqlx::Error> for AdmissionError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<native_step_state::queue_store::QueueError> for AdmissionError {
    fn from(error: native_step_state::queue_store::QueueError) -> Self {
        Self::Queue(error)
    }
}

impl From<redis::RedisError> for AdmissionError {
    fn from(error: redis::RedisError) -> Self {
        Self::Redis(error)
    }
}

#[derive(Clone)]
pub(crate) struct DirectAdmission<C> {
    pool: SqlitePool,
    connection: C,
    queue_keys: QueueKeys,
    #[cfg(test)]
    priority_handoff_protocol: Option<String>,
}

impl<C> DirectAdmission<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    pub(crate) fn new(pool: SqlitePool, connection: C, queue_keys: QueueKeys) -> Self {
        Self {
            pool,
            connection,
            queue_keys,
            #[cfg(test)]
            priority_handoff_protocol: None,
        }
    }

    #[cfg(test)]
    /// Enables the inactive handoff protocol for deterministic Valkey tests.
    /// Production use requires an explicit mixed-worker rollout fence.
    pub(crate) fn with_priority_handoff_for_test(mut self) -> Self {
        self.priority_handoff_protocol = Some(priority_handoff_protocol_value_for_test(
            DEFAULT_PRIORITY_HANDOFF_EPOCH,
        ));
        self
    }

    #[cfg(test)]
    pub(crate) fn with_priority_handoff_epoch_for_test(mut self, epoch: u64) -> Self {
        self.priority_handoff_protocol = Some(priority_handoff_protocol_value_for_test(epoch));
        self
    }

    #[cfg(test)]
    pub(crate) fn with_priority_handoff_protocol_for_test(mut self, protocol: String) -> Self {
        self.priority_handoff_protocol = Some(protocol);
        self
    }

    #[cfg(test)]
    pub(crate) fn handoff_protocol_key_for_test(&self) -> String {
        format!(
            "{{{}}}:direct:admission-handoff:protocol",
            self.queue_keys.prefix
        )
    }

    /// Validates a live queue claim and direct SQL owner, then atomically
    /// acquires every applicable constraint. Function holds and throttles are
    /// start-only; custom concurrency is acquired for each step item.
    pub(crate) async fn admit_claimed(
        &self,
        info: &RunInfo,
        item: &Item,
        function_hold: Option<FunctionHold>,
    ) -> Result<AdmissionOutcome, AdmissionError> {
        let claimed = self.verify_claim(info, item).await?;
        if self.has_terminal_receipt(&item.identifier.run_id).await? {
            return Ok(AdmissionOutcome::Terminal);
        }
        let constraints = match self.verify_direct_run(item).await {
            Ok(constraints) => constraints,
            Err(_) if self.has_terminal_receipt(&item.identifier.run_id).await? => {
                // A concurrent finalizer can commit after the first receipt
                // read but before the SQL owner/status check.
                return Ok(AdmissionOutcome::Terminal);
            }
            Err(error) => return Err(error),
        };

        let is_start = item.kind == KIND_START;
        if function_hold.is_some() && !is_start {
            return Err(AdmissionError::Invalid(
                "function hold was supplied for a non-start item",
            ));
        }
        if function_hold.as_ref().is_some_and(|hold| {
            hold.account_id != item.identifier.account_id
                || hold.function_id != item.identifier.function_id
                || hold.version != 1
                || hold.buckets.is_empty()
                || hold.buckets.len() > MAX_BUCKETS
                || hold.buckets.iter().any(|bucket| {
                    bucket.usage.is_empty()
                        || bucket.capacity.is_empty()
                        || !(1..=MAX_CAPACITY).contains(&bucket.limit)
                        || !(1..=MAX_CAPACITY).contains(&bucket.weight)
                })
        }) {
            return Err(AdmissionError::Invalid("function hold binding is invalid"));
        }
        if item
            .semaphores
            .iter()
            .chain(&item.identifier.semaphores)
            .any(|semaphore| semaphore.release == 0)
        {
            return Err(AdmissionError::Invalid(
                "direct worker has no current capacity for an auto-release semaphore",
            ));
        }
        if !is_start && !item.semaphores.is_empty() {
            return Err(AdmissionError::Invalid(
                "direct step carries an unsupported item semaphore",
            ));
        }
        if is_start {
            validate_function_semaphores(item, function_hold.as_ref())?;
        } else {
            self.validate_persisted_function_semaphores(item).await?;
        }

        let buckets = step_buckets(item, constraints.as_ref())?;
        let throttle = if is_start {
            constraints
                .as_ref()
                .and_then(|constraints| constraints.throttle.as_ref())
                .map(ThrottleInput::from_snapshot)
                .transpose()?
        } else {
            None
        };

        let current = info
            .current_lease_id()
            .await
            .ok_or(AdmissionError::Invalid("queue claim has no current lease"))?;
        let lease_until_ms = lease_timestamp(&current)?;
        let holder = holder_field(&info.job_id, &item.identifier.run_id)?;
        let plan = AdmissionPlan {
            version: 1,
            run_id: item.identifier.run_id.clone(),
            account_id: item.identifier.account_id.clone(),
            function_id: item.identifier.function_id.clone(),
            app_id: item.identifier.app_id.clone(),
            function_version: item.identifier.function_version,
            event_id: item.identifier.event_id.clone(),
            env_id: item.env_id.clone(),
            kind: item.kind.clone(),
            job_id: info.job_id.clone(),
            generation_id: info.generation_id,
            queue_score: claimed.score(now_ms()),
            holder,
            lease_id: current.clone(),
            lease_until_ms,
            start: is_start,
            function_hold,
            buckets,
            throttle,
            #[cfg(test)]
            priority_handoff: self.priority_handoff_protocol.is_some(),
        };
        let outcome = self.execute_plan(&plan).await?;
        let after = info
            .current_lease_id()
            .await
            .ok_or(AdmissionError::Invalid(
                "queue lease was lost during admission",
            ))?;
        if after != current {
            // The queue consumer may renew while the Lua transaction runs.
            // The run and item are still the same claim, so transfer the step
            // lease to the published token before returning. Function holds
            // and throttle admission are already committed atomically and
            // must remain paired with this valid start.
            if matches!(self.renew_claimed(info, item).await, Ok(true)) {
                return Ok(outcome);
            }
            let _ = self.release_holder(&plan.holder, &current).await;
            return Err(AdmissionError::Invalid(
                "queue lease changed during admission",
            ));
        }
        if let Err(error) = self.verify_claim(info, item).await {
            let _ = self.release_holder(&plan.holder, &current).await;
            return Err(error);
        }
        Ok(outcome)
    }

    async fn validate_persisted_function_semaphores(
        &self,
        item: &Item,
    ) -> Result<(), AdmissionError> {
        if item.identifier.semaphores.is_empty() {
            return Ok(());
        }
        let run_field = format!("run:{}", item.identifier.run_id);
        let mut connection = self.connection.clone();
        let raw: Option<String> = redis::cmd("HGET")
            .arg(self.state_key())
            .arg(run_field)
            .query_async(&mut connection)
            .await?;
        let raw = raw.ok_or(AdmissionError::Invalid(
            "direct run is missing its persisted function semaphore hold",
        ))?;
        let hold: FunctionHold = serde_json::from_str(&raw)
            .map_err(|_| AdmissionError::Script("stored function hold is malformed"))?;
        if hold.version != 1
            || hold.account_id != item.identifier.account_id
            || hold.function_id != item.identifier.function_id
            || hold.buckets.is_empty()
            || hold.buckets.len() > MAX_BUCKETS
            || hold.buckets.iter().any(|bucket| {
                bucket.usage.is_empty()
                    || bucket.capacity.is_empty()
                    || !(1..=MAX_CAPACITY).contains(&bucket.limit)
                    || !(1..=MAX_CAPACITY).contains(&bucket.weight)
            })
        {
            return Err(AdmissionError::Invalid(
                "persisted function hold does not match the direct run",
            ));
        }
        validate_function_semaphores(item, Some(&hold))
    }

    /// Renews an admitted item's step capacities against the consumer's latest
    /// claim token. Function-wide holds do not expire here.
    pub(crate) async fn renew_claimed(
        &self,
        info: &RunInfo,
        item: &Item,
    ) -> Result<bool, AdmissionError> {
        self.verify_claim(info, item).await?;
        let holder = holder_field(&info.job_id, &item.identifier.run_id)?;
        let mut connection = self.connection.clone();
        let raw: Option<String> = redis::cmd("HGET")
            .arg(self.holds_key())
            .arg(&holder)
            .query_async(&mut connection)
            .await?;
        let Some(raw) = raw else { return Ok(true) };
        let mut record: StepLeaseRecord = serde_json::from_str(&raw)
            .map_err(|_| AdmissionError::Script("stored step lease is malformed"))?;
        if record.run_id != item.identifier.run_id || record.job_id != info.job_id {
            return Err(AdmissionError::Script("step lease holder binding changed"));
        }
        let token = info
            .current_lease_id()
            .await
            .ok_or(AdmissionError::Invalid(
                "queue lease was lost during renewal",
            ))?;
        let deadline = lease_timestamp(&token)?;
        if deadline <= now_ms() {
            return Err(AdmissionError::Invalid(
                "queue lease expired during renewal",
            ));
        }
        record.lease_id = token;
        record.lease_until_ms = deadline;
        let updated = serde_json::to_string(&record)
            .map_err(|_| AdmissionError::Invalid("step lease could not be encoded"))?;
        let bucket_keys = record
            .buckets
            .iter()
            .map(|bucket| self.step_key(&bucket.digest))
            .collect::<Vec<_>>();
        let mut connection = self.connection.clone();
        let mut script = RENEW.prepare_invoke();
        script.key(self.holds_key());
        for key in &bucket_keys {
            script.key(key);
        }
        script.arg(&holder).arg(raw).arg(updated).arg(deadline);
        #[cfg(test)]
        if let Some(protocol) = &self.priority_handoff_protocol {
            script.key(self.handoff_protocol_key_for_test());
            script.arg("1").arg(protocol);
        }
        let result: String = script.invoke_async(&mut connection).await?;
        match result.as_str() {
            "RENEWED" | "ALREADY_RENEWED" => Ok(true),
            "MISSING" | "STALE" | "EXPIRED" => Ok(false),
            "EPOCH_MISMATCH" => Err(AdmissionError::Script(
                "priority handoff protocol epoch changed",
            )),
            _ => Err(AdmissionError::Script(
                "renew script returned an unknown result",
            )),
        }
    }

    /// Releases the step portion of an admission after its callback finishes.
    /// The exact queue token fences a delayed release from a replacement lease.
    pub(crate) async fn release_claimed(
        &self,
        info: &RunInfo,
        item: &Item,
    ) -> Result<bool, AdmissionError> {
        self.verify_claim(info, item).await?;
        let holder = holder_field(&info.job_id, &item.identifier.run_id)?;
        let mut connection = self.connection.clone();
        let before: Option<String> = redis::cmd("HGET")
            .arg(self.holds_key())
            .arg(&holder)
            .query_async(&mut connection)
            .await?;
        if before.is_none() {
            return Ok(false);
        }
        // The native consumer renews the queue token while this callback is
        // running. Mirror that newest token into the step lease before the
        // normal callback path releases it, otherwise a completion between
        // queue renewal and the next heartbeat could leave the old lease
        // charged until scavenging.
        if !self.renew_claimed(info, item).await? {
            return Err(AdmissionError::Invalid(
                "step capacity lease was lost before release",
            ));
        }
        let Some(token) = info.current_lease_id().await else {
            return Err(AdmissionError::Invalid(
                "queue claim was lost before step capacity release",
            ));
        };
        if self.release_holder(&holder, &token).await? {
            Ok(true)
        } else {
            Err(AdmissionError::Invalid(
                "step capacity lease changed before release",
            ))
        }
    }

    async fn release_holder(&self, holder: &str, token: &str) -> Result<bool, AdmissionError> {
        let mut connection = self.connection.clone();
        let raw: Option<String> = redis::cmd("HGET")
            .arg(self.holds_key())
            .arg(holder)
            .query_async(&mut connection)
            .await?;
        let Some(raw) = raw else { return Ok(false) };
        let record: StepLeaseRecord = serde_json::from_str(&raw)
            .map_err(|_| AdmissionError::Script("stored step lease is malformed"))?;
        if record.lease_id != token {
            return Ok(false);
        }
        let bucket_keys = record
            .buckets
            .iter()
            .map(|bucket| self.step_key(&bucket.digest))
            .collect::<Vec<_>>();
        let generation_keys = record
            .buckets
            .iter()
            .map(|bucket| self.waiter_keys(&bucket.usage).generation)
            .collect::<Vec<_>>();
        #[cfg(test)]
        let waiter_keys = record
            .buckets
            .iter()
            .map(|bucket| self.waiter_keys(&bucket.usage))
            .collect::<Vec<_>>();
        let mut connection = self.connection.clone();
        let mut script = RELEASE.prepare_invoke();
        script.key(self.state_key()).key(self.holds_key());
        #[cfg(test)]
        if self.priority_handoff_protocol.is_some() {
            script.key(self.handoff_protocol_key_for_test());
        }
        for key in &bucket_keys {
            script.key(key);
        }
        for key in &generation_keys {
            script.key(key);
        }
        #[cfg(test)]
        if self.priority_handoff_protocol.is_some() {
            for keys in &waiter_keys {
                script
                    .key(&keys.waiters)
                    .key(&keys.pending)
                    .key(&keys.reservation)
                    .key(&keys.cursor);
            }
        }
        script.arg(holder).arg(raw).arg(token);
        #[cfg(test)]
        if let Some(protocol) = &self.priority_handoff_protocol {
            script.arg("1").arg(protocol);
        }
        let result: String = script.invoke_async(&mut connection).await?;
        match result.as_str() {
            "RELEASED" => {
                for bucket in &record.buckets {
                    if let Err(error) = self.wake_waiters_for_usage(&bucket.usage).await {
                        // The release and capacity-generation increment already
                        // committed in Lua. Limited queue items retain their
                        // Retry::Always fallback deadline, so a failed scan must
                        // not turn accepted SDK work into another callback attempt.
                        eprintln!(
                            "direct admission: capacity waiter scan failed; queued retry will use its fallback: {error}"
                        );
                    }
                }
                Ok(true)
            }
            "ALREADY_RELEASED" | "STALE" => Ok(false),
            "EPOCH_MISMATCH" => Err(AdmissionError::Script(
                "priority handoff protocol epoch changed",
            )),
            _ => Err(AdmissionError::Script(
                "release script returned an unknown result",
            )),
        }
    }

    #[cfg(test)]
    pub(crate) async fn release_holder_for_test(
        &self,
        holder: &str,
        token: &str,
    ) -> Result<bool, AdmissionError> {
        self.release_holder(holder, token).await
    }

    async fn execute_plan(&self, plan: &AdmissionPlan) -> Result<AdmissionOutcome, AdmissionError> {
        #[cfg(test)]
        if self.priority_handoff_protocol.is_some() {
            let mut usages = plan
                .buckets
                .iter()
                .map(|bucket| bucket.usage.as_str())
                .collect::<Vec<_>>();
            if let Some(hold) = &plan.function_hold {
                usages.extend(hold.buckets.iter().map(|bucket| bucket.usage.as_str()));
            }
            usages.sort_unstable();
            usages.dedup();
            for usage in usages {
                if let Err(error) = self.wake_priority_handoff_waiter(usage).await {
                    // Pending reservations block lower-priority admission even
                    // when recovery fails. A later admission resumes the cursor.
                    eprintln!(
                        "direct admission: on-demand capacity waiter recovery failed: {error}"
                    );
                }
            }
        }
        #[cfg(test)]
        let encoded = {
            let mut encoded_plan = plan.clone();
            encoded_plan.priority_handoff = self.priority_handoff_protocol.is_some();
            serde_json::to_string(&encoded_plan)
        }
        .map_err(|_| AdmissionError::Invalid("admission plan could not be encoded"))?;
        #[cfg(not(test))]
        let encoded = serde_json::to_string(plan)
            .map_err(|_| AdmissionError::Invalid("admission plan could not be encoded"))?;
        let mut connection = self.connection.clone();
        let mut script = ACQUIRE.prepare_invoke();
        script
            .key(self.state_key())
            .key(self.terminal_receipts_key())
            .key(self.holds_key())
            .key(self.queue_keys.queue_item());
        for bucket in &plan.buckets {
            script.key(self.step_key(&bucket.digest));
        }
        let step_waiters = plan
            .buckets
            .iter()
            .map(|bucket| self.waiter_keys(&bucket.usage))
            .collect::<Vec<_>>();
        for keys in &step_waiters {
            script.key(&keys.waiters);
        }
        for keys in &step_waiters {
            script.key(&keys.priority);
        }
        for keys in &step_waiters {
            script.key(&keys.metadata);
        }
        for keys in &step_waiters {
            script.key(&keys.generation);
        }
        let function_waiters = plan
            .function_hold
            .as_ref()
            .into_iter()
            .flat_map(|hold| &hold.buckets)
            .map(|bucket| self.waiter_keys(&bucket.usage))
            .collect::<Vec<_>>();
        for keys in &function_waiters {
            script.key(&keys.waiters);
        }
        for keys in &function_waiters {
            script.key(&keys.priority);
        }
        for keys in &function_waiters {
            script.key(&keys.metadata);
        }
        for keys in &function_waiters {
            script.key(&keys.generation);
        }
        let throttle_key = plan.throttle.as_ref().map_or_else(
            || self.state_key(),
            |throttle| self.throttle_key(&plan.account_id, &throttle.key),
        );
        script.key(throttle_key);
        #[cfg(test)]
        if self.priority_handoff_protocol.is_some() {
            let all_waiters = step_waiters
                .iter()
                .chain(function_waiters.iter())
                .collect::<Vec<_>>();
            for keys in &all_waiters {
                script.key(&keys.eligibility);
            }
            for keys in &all_waiters {
                script.key(&keys.pending);
            }
            for keys in &all_waiters {
                script.key(&keys.reservation);
            }
            for keys in &all_waiters {
                script.key(&keys.cursor);
            }
            script.key(&self.handoff_manifest_key(&plan.job_id));
            script.key(self.handoff_protocol_key_for_test());
        }
        script.arg(encoded);
        #[cfg(test)]
        if let Some(protocol) = &self.priority_handoff_protocol {
            script.arg(protocol);
        }
        let raw_result: String = script.invoke_async(&mut connection).await?;
        let (result, pruned_buckets) = match raw_result.strip_prefix("PRUNED:") {
            Some(pruned) => {
                let (indexes, result) = pruned.split_once('|').ok_or(AdmissionError::Script(
                    "pruned capacity response is malformed",
                ))?;
                let mut parsed = Vec::new();
                for index in indexes.split(',') {
                    let index = index
                        .parse::<usize>()
                        .ok()
                        .filter(|index| *index > 0 && *index <= plan.buckets.len())
                        .ok_or(AdmissionError::Script(
                            "pruned capacity response points outside its plan",
                        ))?;
                    if parsed.contains(&index) {
                        return Err(AdmissionError::Script(
                            "pruned capacity response repeats a bucket",
                        ));
                    }
                    parsed.push(index);
                }
                if parsed.is_empty() {
                    return Err(AdmissionError::Script(
                        "pruned capacity response has no buckets",
                    ));
                }
                (result.to_owned(), parsed)
            }
            None if raw_result.contains('|') => {
                return Err(AdmissionError::Script(
                    "acquire script returned a malformed response",
                ));
            }
            None => (raw_result, Vec::new()),
        };
        for index in pruned_buckets {
            let bucket = plan.buckets.get(index - 1).ok_or(AdmissionError::Script(
                "pruned capacity response points outside its plan",
            ))?;
            if let Err(error) = self.wake_waiters_for_usage(&bucket.usage).await {
                // Pruning and generation updates already committed in Lua.
                // A failed scan leaves the retry fallback intact, as for an
                // explicit release, and must not retry an admitted callback.
                eprintln!(
                    "direct admission: capacity waiter scan after expiry prune failed; queued retry will use its fallback: {error}"
                );
            }
        }
        if result == "ADMITTED" {
            return Ok(AdmissionOutcome::Admitted);
        }
        if result == "ALREADY_HELD" {
            return Ok(AdmissionOutcome::AlreadyHeld);
        }
        if result == "TERMINAL" {
            return Ok(AdmissionOutcome::Terminal);
        }
        if result == "LIMITED" || result == "PRUNE_MORE" || result == "LEASE_CONFLICT" {
            return Ok(AdmissionOutcome::Limited {
                retry_at_ms: None,
                capacity_wakeup: None,
            });
        }
        let capacity_limit = result
            .strip_prefix("LIMITED:")
            .or_else(|| result.strip_prefix("PRUNE_MORE:"));
        if let Some(limited) = capacity_limit {
            let mut fields = limited.split(':');
            let kind = fields.next();
            let index = fields
                .next()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|value| *value > 0);
            let generation = fields.next().and_then(|value| value.parse::<i64>().ok());
            if fields.next().is_some() {
                return Err(AdmissionError::Script(
                    "capacity wake response has extra fields",
                ));
            }
            let (kind, index, generation) = match (kind, index, generation) {
                (Some(kind @ ("STEP" | "FUNCTION")), Some(index), Some(generation))
                    if generation >= 0 =>
                {
                    (kind, index, generation)
                }
                _ => {
                    return Err(AdmissionError::Script(
                        "capacity wake response is malformed",
                    ));
                }
            };
            if result.starts_with("PRUNE_MORE:") && kind != "STEP" {
                return Err(AdmissionError::Script(
                    "prune-more response is not a step capacity wake",
                ));
            }
            let usage = match kind {
                "STEP" => plan
                    .buckets
                    .get(index - 1)
                    .map(|bucket| bucket.usage.clone()),
                "FUNCTION" => plan
                    .function_hold
                    .as_ref()
                    .and_then(|hold| hold.buckets.get(index - 1))
                    .map(|bucket| bucket.usage.clone()),
                _ => None,
            }
            .ok_or(AdmissionError::Script(
                "capacity wake response points outside its plan",
            ))?;
            return Ok(AdmissionOutcome::Limited {
                retry_at_ms: None,
                capacity_wakeup: Some(CapacityWakeup { usage, generation }),
            });
        }
        if let Some(retry) = result.strip_prefix("THROTTLED:") {
            let retry_at_ms = retry
                .parse::<i64>()
                .map_err(|_| AdmissionError::Script("throttle retry time is malformed"))?;
            return Ok(AdmissionOutcome::Limited {
                retry_at_ms: Some(retry_at_ms),
                capacity_wakeup: None,
            });
        }
        Err(AdmissionError::Script(match result.as_str() {
            "INVALID_PLAN" => "admission plan is invalid",
            "CAPACITY_MISMATCH" => "function semaphore capacity is not synchronized",
            "RUN_BINDING_MISMATCH" => "run already has a different function hold",
            "HOLDER_MISMATCH" => "queue item already has a conflicting step lease",
            "CORRUPT_STATE" => "stored admission state is malformed",
            "LEASE_EXPIRED" => "queue claim expired before admission",
            "QUEUE_CLAIM_CHANGED" => "queue claim changed before atomic admission",
            "HANDOFF_EPOCH_MISMATCH" => "priority handoff protocol epoch changed",
            _ => "acquire script returned an unknown result",
        }))
    }

    async fn has_terminal_receipt(&self, run_id: &str) -> Result<bool, AdmissionError> {
        Ulid::from_string(run_id)
            .map_err(|_| AdmissionError::Invalid("queue item run ID is malformed"))?;
        let mut connection = self.connection.clone();
        let exists: i64 = redis::cmd("HEXISTS")
            .arg(self.terminal_receipts_key())
            .arg(run_id)
            .query_async(&mut connection)
            .await?;
        Ok(exists == 1)
    }

    pub(crate) fn state_key(&self) -> String {
        format!("{{{}}}:direct:fn-concurrency", self.queue_keys.prefix)
    }
    fn terminal_receipts_key(&self) -> String {
        format!("{{{}}}:direct:terminal:receipts", self.queue_keys.prefix)
    }
    pub(crate) fn holds_key(&self) -> String {
        format!("{{{}}}:direct:step-holds", self.queue_keys.prefix)
    }
    pub(crate) fn step_key(&self, digest: &str) -> String {
        format!("{{{}}}:direct:step-bucket:{digest}", self.queue_keys.prefix)
    }
    pub(crate) fn throttle_key(&self, account_id: &str, key: &str) -> String {
        format!(
            "{{{}}}:direct:throttle:{}",
            self.queue_keys.prefix,
            digest(&format!("{account_id}:{key}"))
        )
    }

    fn waiter_keys(&self, usage: &str) -> WaiterKeys {
        let suffix = digest(usage);
        let prefix = format!(
            "{{{}}}:direct:admission-waiters:{suffix}",
            self.queue_keys.prefix
        );
        WaiterKeys {
            waiters: prefix.clone(),
            priority: format!("{prefix}:priority"),
            metadata: format!("{prefix}:meta"),
            generation: format!("{prefix}:generation"),
            #[cfg(test)]
            eligibility: format!("{prefix}:eligible"),
            #[cfg(test)]
            pending: format!("{prefix}:pending"),
            #[cfg(test)]
            reservation: format!("{prefix}:reservation"),
            #[cfg(test)]
            cursor: format!("{prefix}:cursor"),
        }
    }

    #[cfg(test)]
    fn handoff_manifest_key(&self, job_id: &str) -> String {
        format!(
            "{{{}}}:direct:admission-waiter-plan:{}",
            self.queue_keys.prefix,
            digest(job_id)
        )
    }

    pub(crate) fn capacity_generation_key(&self, usage: &str) -> String {
        self.waiter_keys(usage).generation
    }

    #[cfg(test)]
    pub(crate) fn handoff_release_keys_for_test(
        &self,
        usage: &str,
    ) -> (String, String, String, String) {
        let keys = self.waiter_keys(usage);
        (keys.waiters, keys.pending, keys.reservation, keys.cursor)
    }

    /// Called only after a requeued item is durably stored. If capacity was
    /// released between the failed admission and this queue mutation, advance
    /// just this exact retry now instead of waiting for its fallback time.
    pub(crate) async fn wake_settled_retry(
        &self,
        item: &QueueItem,
        wakeup: &CapacityWakeup,
    ) -> Result<bool, AdmissionError> {
        #[cfg(test)]
        if self.priority_handoff_protocol.is_some() {
            return self.wake_priority_handoff_waiter(&wakeup.usage).await;
        }
        self.wake_exact_waiter(
            &item.id,
            &item.data.identifier.run_id,
            item.generation_id,
            wakeup,
        )
        .await
    }

    pub(crate) async fn wake_waiters_for_usage(&self, usage: &str) -> Result<bool, AdmissionError> {
        #[cfg(test)]
        if self.priority_handoff_protocol.is_some() {
            return self.wake_priority_handoff_waiter(usage).await;
        }
        let keys = self.waiter_keys(usage);
        let mut connection = self.connection.clone();
        let expired: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(&keys.waiters)
            .arg("-inf")
            .arg(now_ms())
            .arg("LIMIT")
            .arg(0)
            .arg(WAITER_SCAN_LIMIT)
            .query_async(&mut connection)
            .await?;
        for job_id in expired {
            let mut connection = self.connection.clone();
            let metadata: Option<String> = redis::cmd("HGET")
                .arg(&keys.metadata)
                .arg(&job_id)
                .query_async(&mut connection)
                .await?;
            if let Some(metadata) = metadata {
                self.remove_waiter(&keys, &job_id, &metadata).await?;
            } else {
                self.remove_waiter_without_metadata(&keys, &job_id).await?;
            }
        }
        let mut connection = self.connection.clone();
        let current_generation: Option<String> = redis::cmd("GET")
            .arg(&keys.generation)
            .query_async(&mut connection)
            .await?;
        let Some(current_generation) = current_generation else {
            return Ok(false);
        };
        let current_generation = current_generation
            .parse::<i64>()
            .map_err(|_| AdmissionError::Script("capacity wake generation is malformed"))?;
        let queue = QueueStore::new(self.connection.clone(), self.queue_keys.clone());
        let now = now_ms();
        let mut offset = 0isize;
        loop {
            let end = offset + WAITER_SCAN_LIMIT;
            let mut connection = self.connection.clone();
            let jobs: Vec<(String, f64)> = redis::cmd("ZRANGE")
                .arg(&keys.priority)
                .arg(offset)
                .arg(end)
                .arg("WITHSCORES")
                .query_async(&mut connection)
                .await?;
            if jobs.is_empty() {
                return Ok(false);
            }
            let page_len = jobs.len() as isize;
            let mut removed = 0isize;
            let mut priority_changed = false;
            for (job_id, indexed_score) in jobs {
                let mut connection = self.connection.clone();
                let metadata: Option<String> = redis::cmd("HGET")
                    .arg(&keys.metadata)
                    .arg(&job_id)
                    .query_async(&mut connection)
                    .await?;
                let Some(metadata) = metadata else {
                    self.remove_waiter_without_metadata(&keys, &job_id).await?;
                    removed += 1;
                    continue;
                };
                let Some(waiter) = ParsedWaiter::parse(&metadata) else {
                    self.remove_waiter(&keys, &job_id, &metadata).await?;
                    removed += 1;
                    continue;
                };
                if waiter.capacity_generation >= current_generation {
                    continue;
                }
                if self.has_terminal_receipt(&waiter.run_id).await? {
                    self.remove_waiter(&keys, &job_id, &metadata).await?;
                    removed += 1;
                    continue;
                }
                let stored = match queue.load(&job_id).await {
                    Ok(stored) => stored,
                    Err(native_step_state::queue_store::QueueError::ItemNotFound) => {
                        self.remove_waiter(&keys, &job_id, &metadata).await?;
                        removed += 1;
                        continue;
                    }
                    Err(error) => return Err(AdmissionError::Queue(error)),
                };
                if stored.data.identifier.run_id != waiter.run_id {
                    self.remove_waiter(&keys, &job_id, &metadata).await?;
                    removed += 1;
                    continue;
                }
                if stored.generation_id < waiter.queue_generation {
                    // The callback received the capacity result but the consumer
                    // has not committed its retry yet. Its post-settle hook will
                    // check this same durable generation after requeue.
                    continue;
                }
                if stored.generation_id > waiter.queue_generation {
                    self.remove_waiter(&keys, &job_id, &metadata).await?;
                    removed += 1;
                    continue;
                }

                // The priority index is captured from the claimed item before
                // its delayed retry is stored. Recompute the same ready score
                // from the durable queue payload after requeue; if the payload
                // changed, repair the index and restart in score order.
                let mut score_item = stored.clone();
                score_item.at_ms = now;
                let durable_score = score_item.score(now);
                if indexed_score != durable_score as f64 {
                    let _: () = redis::cmd("ZADD")
                        .arg(&keys.priority)
                        .arg(durable_score)
                        .arg(&job_id)
                        .query_async(&mut connection)
                        .await?;
                    priority_changed = true;
                    break;
                }

                let outcome = queue
                    .wake_requeued_if(&job_id, &waiter.run_id, waiter.queue_generation, now)
                    .await?;
                match outcome {
                    WakeRequeueOutcome::Woken => {
                        self.remove_waiter(&keys, &job_id, &metadata).await?;
                        return Ok(true);
                    }
                    WakeRequeueOutcome::Leased
                    | WakeRequeueOutcome::Missing
                    | WakeRequeueOutcome::Stale => {
                        self.remove_waiter(&keys, &job_id, &metadata).await?;
                        removed += 1;
                    }
                }
            }
            if priority_changed {
                offset = 0;
                continue;
            }
            if page_len <= WAITER_SCAN_LIMIT {
                return Ok(false);
            }
            // Removed stale rows shift later entries toward the front of the
            // index. Advance only past valid rows still present in this page.
            offset += page_len - removed;
        }
    }

    #[cfg(test)]
    async fn wake_priority_handoff_waiter(&self, usage: &str) -> Result<bool, AdmissionError> {
        let protocol = self
            .priority_handoff_protocol
            .as_deref()
            .ok_or(AdmissionError::Invalid(
                "priority handoff protocol is disabled",
            ))?;
        let protocol_key = self.handoff_protocol_key_for_test();
        let keys = self.waiter_keys(usage);
        let queue = QueueStore::new(self.connection.clone(), self.queue_keys.clone());
        for _ in 0..MAX_HANDOFF_SCAN_PAGES {
            let mut connection = self.connection.clone();
            let mut script = RESERVE_WAITER.prepare_invoke();
            script
                .key(self.state_key())
                .key(self.terminal_receipts_key())
                .key(self.queue_keys.queue_item())
                .key(&keys.waiters)
                .key(&keys.priority)
                .key(&keys.metadata)
                .key(&keys.generation)
                .key(&keys.eligibility)
                .key(&keys.pending)
                .key(&keys.reservation)
                .key(&keys.cursor)
                .key(&protocol_key);
            script.arg(protocol);
            let raw: String = script.invoke_async(&mut connection).await?;
            let response: HandoffScanResponse = serde_json::from_str(&raw)
                .map_err(|_| AdmissionError::Script("handoff scan response is malformed"))?;
            match response.status.as_str() {
                "NO_PENDING" | "DONE" => return Ok(false),
                "CONTINUE" => continue,
                "CORRUPT" => {
                    return Err(AdmissionError::Script(
                        "handoff scan found malformed capacity state",
                    ));
                }
                "EPOCH_MISMATCH" => {
                    return Err(AdmissionError::Script(
                        "priority handoff protocol epoch changed",
                    ));
                }
                "RESERVED" => {
                    if response.settled != Some(true) {
                        return Ok(false);
                    }
                    let job_id = response
                        .job_id
                        .as_deref()
                        .ok_or(AdmissionError::Script("handoff reservation has no job ID"))?;
                    let run_id = response
                        .run_id
                        .as_deref()
                        .ok_or(AdmissionError::Script("handoff reservation has no run ID"))?;
                    let queue_generation = response.queue_generation.ok_or(
                        AdmissionError::Script("handoff reservation has no queue generation"),
                    )?;
                    let outcome = queue
                        .wake_requeued_if_with_protocol_fence(
                            job_id,
                            run_id,
                            queue_generation,
                            now_ms(),
                            Some((&protocol_key, protocol)),
                        )
                        .await?;
                    match outcome {
                        WakeRequeueOutcome::Woken => return Ok(true),
                        WakeRequeueOutcome::Leased => return Ok(false),
                        WakeRequeueOutcome::Missing | WakeRequeueOutcome::Stale => continue,
                    }
                }
                _ => {
                    return Err(AdmissionError::Script(
                        "handoff scan returned an unknown result",
                    ));
                }
            }
        }
        Ok(false)
    }

    async fn wake_exact_waiter(
        &self,
        job_id: &str,
        run_id: &str,
        queue_generation: i64,
        wakeup: &CapacityWakeup,
    ) -> Result<bool, AdmissionError> {
        let keys = self.waiter_keys(&wakeup.usage);
        let mut connection = self.connection.clone();
        let metadata: Option<String> = redis::cmd("HGET")
            .arg(&keys.metadata)
            .arg(job_id)
            .query_async(&mut connection)
            .await?;
        let Some(metadata) = metadata else {
            return Ok(false);
        };
        let Some(waiter) = ParsedWaiter::parse(&metadata) else {
            self.remove_waiter(&keys, job_id, &metadata).await?;
            return Ok(false);
        };
        if waiter.run_id != run_id
            || waiter.queue_generation != queue_generation
            || waiter.capacity_generation != wakeup.generation
        {
            return Ok(false);
        }
        if self.has_terminal_receipt(run_id).await? {
            self.remove_waiter(&keys, job_id, &metadata).await?;
            return Ok(false);
        }
        let current_generation: Option<String> = redis::cmd("GET")
            .arg(&keys.generation)
            .query_async(&mut connection)
            .await?;
        let Some(current_generation) = current_generation else {
            return Ok(false);
        };
        let current_generation = current_generation
            .parse::<i64>()
            .map_err(|_| AdmissionError::Script("capacity wake generation is malformed"))?;
        if current_generation <= wakeup.generation {
            return Ok(false);
        }
        let queue = QueueStore::new(self.connection.clone(), self.queue_keys.clone());
        let outcome = queue
            .wake_requeued_if(job_id, run_id, queue_generation, now_ms())
            .await?;
        match outcome {
            WakeRequeueOutcome::Woken => {
                self.remove_waiter(&keys, job_id, &metadata).await?;
                Ok(true)
            }
            WakeRequeueOutcome::Missing
            | WakeRequeueOutcome::Leased
            | WakeRequeueOutcome::Stale => {
                self.remove_waiter(&keys, job_id, &metadata).await?;
                Ok(false)
            }
        }
    }

    async fn remove_waiter(
        &self,
        keys: &WaiterKeys,
        job_id: &str,
        expected_metadata: &str,
    ) -> Result<(), AdmissionError> {
        let mut connection = self.connection.clone();
        let mut script = REMOVE_WAITER.prepare_invoke();
        script
            .key(&keys.waiters)
            .key(&keys.priority)
            .key(&keys.metadata)
            .key(&keys.generation)
            .arg(job_id)
            .arg(expected_metadata);
        #[cfg(test)]
        if let Some(protocol) = &self.priority_handoff_protocol {
            script
                .key(&keys.eligibility)
                .key(&keys.cursor)
                .key(self.handoff_protocol_key_for_test())
                .arg("1")
                .arg(protocol);
        }
        let result: String = script.invoke_async(&mut connection).await?;
        if result == "EPOCH_MISMATCH" {
            return Err(AdmissionError::Script(
                "priority handoff protocol epoch changed",
            ));
        }
        Ok(())
    }

    async fn remove_waiter_without_metadata(
        &self,
        keys: &WaiterKeys,
        job_id: &str,
    ) -> Result<(), AdmissionError> {
        let mut connection = self.connection.clone();
        let mut script = REMOVE_WAITER.prepare_invoke();
        script
            .key(&keys.waiters)
            .key(&keys.priority)
            .key(&keys.metadata)
            .key(&keys.generation)
            .arg(job_id)
            .arg("");
        #[cfg(test)]
        if let Some(protocol) = &self.priority_handoff_protocol {
            script
                .key(&keys.eligibility)
                .key(&keys.cursor)
                .key(self.handoff_protocol_key_for_test())
                .arg("1")
                .arg(protocol);
        }
        let result: String = script.invoke_async(&mut connection).await?;
        if result == "EPOCH_MISMATCH" {
            return Err(AdmissionError::Script(
                "priority handoff protocol epoch changed",
            ));
        }
        Ok(())
    }

    async fn verify_claim(&self, info: &RunInfo, item: &Item) -> Result<QueueItem, AdmissionError> {
        let before = info
            .current_lease_id()
            .await
            .ok_or(AdmissionError::Invalid("queue claim has no current lease"))?;
        let store = QueueStore::new(self.connection.clone(), self.queue_keys.clone());
        let stored = store
            .load(&info.job_id)
            .await
            .map_err(|_| AdmissionError::Invalid("queue item lease is missing"))?;
        let after = info
            .current_lease_id()
            .await
            .ok_or(AdmissionError::Invalid("queue claim was lost"))?;
        if before != after
            || stored.id != info.job_id
            || stored.generation_id != info.generation_id
            || stored.lease_id.as_deref() != Some(after.as_str())
            || lease_timestamp(&after)? <= now_ms()
            || serde_json::to_value(&stored.data).ok() != serde_json::to_value(item).ok()
        {
            return Err(AdmissionError::Invalid(
                "queue item claim changed before admission",
            ));
        }
        Ok(stored)
    }

    async fn verify_direct_run(
        &self,
        item: &Item,
    ) -> Result<Option<ScheduleConstraintsV1>, AdmissionError> {
        if !matches!(
            item.kind.as_str(),
            KIND_START | KIND_EDGE | KIND_EDGE_ERROR | KIND_SLEEP
        ) {
            return Err(AdmissionError::Invalid(
                "queue item kind does not support admission",
            ));
        }
        let run = Ulid::from_string(&item.identifier.run_id)
            .map_err(|_| AdmissionError::Invalid("queue item run ID is malformed"))?;
        let mut connection = self.pool.acquire().await?;
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
        let retained = crate::operation_store::retained_source_in(&mut transaction, run.to_bytes())
            .await
            .map_err(AdmissionError::RetainedSource)?;
        let source = &retained.source;
        let outbox_id = match retained.facts.authority {
            native_step_state::operation::SourceAuthority::Schedule { outbox_id } => outbox_id,
            native_step_state::operation::SourceAuthority::Adoption { .. } => {
                return Err(AdmissionError::Invalid(
                    "direct admission requires a schedule owner",
                ));
            }
        };
        if source.identity().run_id != item.identifier.run_id
            || source.identity().account_id != item.identifier.account_id
            || source.identity().env_id != item.env_id
            || source.identity().function_id != item.identifier.function_id
            || source.identity().app_id != item.identifier.app_id
            || source.internal_event_id() != &item.identifier.event_id
            || i64::from(source.function().version) != item.identifier.function_version
        {
            return Err(AdmissionError::Invalid(
                "queue item differs from its retained source",
            ));
        }
        let authorized: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1 FROM native_run_owners ro
                 JOIN native_outbox o ON o.id = ro.outbox_id
                 JOIN native_run_status n ON n.run_id = ?
                 WHERE ro.run_id = ? AND ro.outbox_id = ? AND ro.owner = 'direct'
                   AND o.kind = 'schedule_run' AND o.account_id = ? AND o.workspace_id = ?
                   AND n.function_id = ? AND n.status IN ('queued', 'running')
                   AND n.blocked_reason IS NULL
                   AND NOT EXISTS(SELECT 1 FROM native_finalizations t WHERE t.run_id = n.run_id)
                   AND NOT EXISTS(SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id)
             )",
        )
        .bind(run.to_bytes().as_slice())
        .bind(&item.identifier.run_id)
        .bind(outbox_id)
        .bind(&item.identifier.account_id)
        .bind(&item.env_id)
        .bind(&item.identifier.function_id)
        .fetch_one(&mut *transaction)
        .await?;
        if authorized != 1 {
            return Err(AdmissionError::Invalid(
                "run is not an active direct-owned run",
            ));
        }
        let constraints = source.constraints().cloned();
        transaction.commit().await?;
        Ok(constraints)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AdmissionPlan {
    version: u8,
    run_id: String,
    account_id: String,
    function_id: String,
    app_id: String,
    function_version: i64,
    event_id: String,
    env_id: String,
    kind: String,
    job_id: String,
    generation_id: i64,
    queue_score: i64,
    holder: String,
    lease_id: String,
    lease_until_ms: i64,
    start: bool,
    function_hold: Option<FunctionHold>,
    buckets: Vec<StepBucket>,
    throttle: Option<ThrottleInput>,
    #[cfg(test)]
    priority_handoff: bool,
}

#[derive(Clone, Debug)]
struct WaiterKeys {
    waiters: String,
    priority: String,
    metadata: String,
    generation: String,
    #[cfg(test)]
    eligibility: String,
    #[cfg(test)]
    pending: String,
    #[cfg(test)]
    reservation: String,
    #[cfg(test)]
    cursor: String,
}

#[cfg(test)]
#[derive(Deserialize)]
struct HandoffScanResponse {
    status: String,
    job_id: Option<String>,
    run_id: Option<String>,
    queue_generation: Option<i64>,
    settled: Option<bool>,
}

#[derive(Clone, Debug)]
struct ParsedWaiter {
    run_id: String,
    queue_generation: i64,
    capacity_generation: i64,
}

impl ParsedWaiter {
    fn parse(raw: &str) -> Option<Self> {
        let mut fields = raw.split('|');
        let run_id = fields.next()?.to_owned();
        let queue_generation = fields.next()?.parse::<i64>().ok()?;
        let capacity_generation = fields.next()?.parse::<i64>().ok()?;
        if fields.next().is_some()
            || Ulid::from_string(&run_id).is_err()
            || queue_generation < 1
            || capacity_generation < 0
        {
            return None;
        }
        Some(Self {
            run_id,
            queue_generation,
            capacity_generation,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct StepBucket {
    digest: String,
    usage: String,
    limit: i64,
    weight: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct StoredStepBucket {
    digest: String,
    usage: String,
    weight: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct StepLeaseRecord {
    version: u8,
    run_id: String,
    job_id: String,
    lease_id: String,
    lease_until_ms: i64,
    buckets: Vec<StoredStepBucket>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ThrottleInput {
    key: String,
    limit: i64,
    burst: i64,
    period_ms: i64,
}

fn validate_function_semaphores(
    item: &Item,
    hold: Option<&FunctionHold>,
) -> Result<(), AdmissionError> {
    let semaphores = item
        .semaphores
        .iter()
        .chain(&item.identifier.semaphores)
        .filter(|semaphore| semaphore.release != 0)
        .collect::<Vec<_>>();
    if semaphores.is_empty() {
        return Ok(());
    }
    let hold = hold.ok_or(AdmissionError::Invalid(
        "start item has an unhandled manual semaphore",
    ))?;
    for semaphore in semaphores {
        if semaphore.id.is_empty() || !(1..=MAX_CAPACITY).contains(&semaphore.weight) {
            return Err(AdmissionError::Invalid(
                "function semaphore metadata is malformed",
            ));
        }
        let usage = format!(
            "usage:{}:{}:{}",
            item.identifier.account_id, semaphore.id, semaphore.evaluated_key_hash
        );
        let matches = hold
            .buckets
            .iter()
            .filter(|bucket| bucket.usage == usage && bucket.weight == semaphore.weight)
            .count();
        if matches != 1 {
            return Err(AdmissionError::Invalid(
                "manual semaphore is not represented by the function hold",
            ));
        }
    }
    Ok(())
}

impl ThrottleInput {
    fn from_snapshot(
        throttle: &native_step_state::schedule::ScheduleThrottleV1,
    ) -> Result<Self, AdmissionError> {
        if throttle.key.is_empty()
            || !(1..=MAX_CAPACITY).contains(&throttle.limit)
            || throttle.burst < 0
            || throttle.burst > MAX_CAPACITY
            || throttle.period < 0
        {
            return Err(AdmissionError::Invalid("throttle snapshot is malformed"));
        }
        let period_ms = throttle
            .period
            .checked_mul(1_000)
            .ok_or(AdmissionError::Invalid("throttle period overflowed"))?;
        Ok(Self {
            key: throttle.key.clone(),
            limit: throttle.limit,
            burst: throttle.burst,
            period_ms,
        })
    }
}

fn step_buckets(
    item: &Item,
    constraints: Option<&ScheduleConstraintsV1>,
) -> Result<Vec<StepBucket>, AdmissionError> {
    let mut buckets = BTreeMap::<String, StepBucket>::new();
    let mut keys = constraints
        .into_iter()
        .flat_map(|constraints| constraints.buckets.iter().cloned())
        .collect::<Vec<_>>();
    keys.extend(
        item.effective_concurrency_keys()
            .iter()
            .map(|key| ScheduleConcurrencyV1 {
                key: key.key.clone(),
                hash: key.hash.clone(),
                limit: key.limit,
            }),
    );
    for key in keys {
        if key.limit == 0 {
            continue;
        }
        if !(1..=MAX_CAPACITY).contains(&key.limit) {
            return Err(AdmissionError::Invalid(
                "step concurrency item is malformed",
            ));
        }
        let mut components = key.key.split(':');
        let scope = components.next().unwrap_or_default();
        let entity = components.next().unwrap_or_default();
        let evaluated = components.next().unwrap_or_default();
        match scope {
            "p" if evaluated.is_empty() && entity == item.identifier.function_id => {
                if components.next().is_some() || !key.hash.is_empty() {
                    return Err(AdmissionError::Invalid(
                        "partition concurrency key is malformed",
                    ));
                }
            }
            "f" | "e" | "a" => {
                if components.next().is_some() || evaluated.is_empty() || key.hash.is_empty() {
                    return Err(AdmissionError::Invalid("step concurrency key is malformed"));
                }
                let expected = match scope {
                    "f" => item.identifier.function_id.as_str(),
                    "e" => item.env_id.as_str(),
                    "a" => item.identifier.account_id.as_str(),
                    _ => unreachable!(),
                };
                if entity != expected {
                    return Err(AdmissionError::Invalid(
                        "step concurrency key crossed its tenant scope",
                    ));
                }
            }
            _ => return Err(AdmissionError::Invalid("step concurrency scope is invalid")),
        }
        let fingerprint = digest(&format!("{}:{}", item.identifier.account_id, key.key));
        let usage = format!("step-usage:{fingerprint}");
        match buckets.get_mut(&fingerprint) {
            Some(existing) if existing.limit == key.limit => {
                existing.weight = existing
                    .weight
                    .checked_add(1)
                    .filter(|weight| *weight <= MAX_CAPACITY)
                    .ok_or(AdmissionError::Invalid(
                        "step concurrency weight overflowed",
                    ))?;
            }
            Some(_) => {
                return Err(AdmissionError::Invalid(
                    "duplicate step concurrency limits conflict",
                ));
            }
            None => {
                buckets.insert(
                    fingerprint.clone(),
                    StepBucket {
                        digest: fingerprint,
                        usage,
                        limit: key.limit,
                        weight: 1,
                    },
                );
            }
        }
    }
    if buckets.len() > MAX_BUCKETS {
        return Err(AdmissionError::Invalid(
            "step concurrency count exceeds its bound",
        ));
    }
    Ok(buckets.into_values().collect())
}

fn holder_field(job_id: &str, run_id: &str) -> Result<String, AdmissionError> {
    if job_id.is_empty() || job_id.len() > 1024 || job_id.contains('|') {
        return Err(AdmissionError::Invalid("queue job ID is invalid"));
    }
    Ok(format!("item:{}", digest(&format!("{run_id}:{job_id}"))))
}

fn digest(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

fn lease_timestamp(lease_id: &str) -> Result<i64, AdmissionError> {
    Ulid::from_string(lease_id)
        .map(|lease| lease.timestamp_ms() as i64)
        .map_err(|_| AdmissionError::Invalid("queue lease ID is malformed"))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::{
        net::TcpListener,
        path::PathBuf,
        process::{Child, Command, Stdio},
        time::{Duration, Instant},
    };

    struct TestValkey {
        child: Child,
        _directory: tempfile::TempDir,
        address: std::net::SocketAddr,
        password: String,
    }

    impl Drop for TestValkey {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl TestValkey {
        async fn start() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);
            let password = uuid::Uuid::new_v4().to_string();
            let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
                });
            let child = Command::new(binary)
                .args([
                    "--bind",
                    "127.0.0.1",
                    "--port",
                    &address.port().to_string(),
                    "--requirepass",
                    &password,
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "always",
                    "--save",
                    "",
                    "--dir",
                    directory.path().to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let store = Self {
                child,
                _directory: directory,
                address,
                password,
            };
            let end = Instant::now() + Duration::from_secs(5);
            loop {
                if store.connection().await.is_ok() {
                    return store;
                }
                assert!(Instant::now() < end, "Valkey did not start");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        async fn connection(&self) -> redis::RedisResult<redis::aio::MultiplexedConnection> {
            let client = redis::Client::open(format!(
                "redis://:{}@{}:{}/",
                self.password,
                self.address.ip(),
                self.address.port()
            ))?;
            client.get_multiplexed_async_connection().await
        }
    }

    async fn admission(store: &TestValkey) -> DirectAdmission<redis::aio::MultiplexedConnection> {
        let pool = SqlitePoolOptions::new()
            .connect("sqlite::memory:")
            .await
            .unwrap();
        DirectAdmission::new(
            pool,
            store.connection().await.unwrap(),
            QueueKeys {
                prefix: "admission-test".into(),
            },
        )
    }

    #[tokio::test]
    async fn capacity_release_wakes_highest_scored_waiter_not_oldest_waiter() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let queue = QueueStore::new(admission.connection.clone(), admission.queue_keys.clone());
        let now = now_ms();
        let account_id = "33333333-3333-4333-8333-333333333333";
        let function_id = "22222222-2222-4222-8222-222222222222";
        let low_run_id = Ulid::from_parts((now + 100) as u64, 0).to_string();
        let high_run_id = Ulid::from_parts((now + 200) as u64, 0).to_string();
        let low = queue
            .enqueue(
                Item {
                    job_id: Some("a-low-priority-waiter".into()),
                    kind: KIND_EDGE.into(),
                    priority_factor: Some(0),
                    identifier: native_step_state::run_state::Identifier {
                        run_id: low_run_id.clone(),
                        function_id: function_id.into(),
                        account_id: account_id.into(),
                        ..native_step_state::run_state::Identifier::default()
                    },
                    ..Item::default()
                },
                now + 60_000,
                now,
                None,
            )
            .await
            .unwrap();
        let high = queue
            .enqueue(
                Item {
                    job_id: Some("z-high-priority-waiter".into()),
                    kind: KIND_EDGE.into(),
                    priority_factor: Some(600),
                    identifier: native_step_state::run_state::Identifier {
                        run_id: high_run_id.clone(),
                        function_id: function_id.into(),
                        account_id: account_id.into(),
                        ..native_step_state::run_state::Identifier::default()
                    },
                    ..Item::default()
                },
                now + 60_000,
                now,
                None,
            )
            .await
            .unwrap();
        assert!(high.score(now) < low.score(now));

        let keys = admission.waiter_keys("same-function-capacity");
        let mut connection = valkey.connection().await.unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.waiters)
            .arg(now + 60_000)
            .arg(&low.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.priority)
            .arg(low.score(now))
            .arg(&low.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.waiters)
            .arg(now + 60_001)
            .arg(&high.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.priority)
            .arg(high.score(now))
            .arg(&high.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(&keys.metadata)
            .arg(&low.id)
            .arg(format!("{low_run_id}|{}|0", low.generation_id))
            .arg(&high.id)
            .arg(format!("{high_run_id}|{}|0", high.generation_id))
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&keys.generation)
            .arg("1")
            .query_async(&mut connection)
            .await
            .unwrap();

        assert!(
            admission
                .wake_waiters_for_usage("same-function-capacity")
                .await
                .unwrap()
        );
        assert_eq!(queue.load(&low.id).await.unwrap().at_ms, now + 60_000);
        let woken_at = queue.load(&high.id).await.unwrap().at_ms;
        assert_eq!(
            woken_at,
            high.score(now),
            "the selected waiter must retain its priority-adjusted queue score"
        );
        let waiter_count: usize = redis::cmd("ZCARD")
            .arg(&keys.waiters)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(waiter_count, 1);
    }

    #[tokio::test]
    async fn legacy_waiter_fallback_retry_registers_the_priority_index() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let queue = QueueStore::new(admission.connection.clone(), admission.queue_keys.clone());
        let now = now_ms();
        let run_id = Ulid::from_parts((now - 10_000) as u64, 0).to_string();
        let enqueued = queue
            .enqueue(priority_item("legacy-waiter", &run_id, 0), now, now, None)
            .await
            .unwrap();
        let lease_id = queue
            .lease(&enqueued, Duration::from_secs(30), now)
            .await
            .unwrap();
        let claimed = queue.load(&enqueued.id).await.unwrap();
        assert_eq!(claimed.lease_id.as_deref(), Some(lease_id.as_str()));

        let bucket = step_bucket("f:function-a:legacy-waiter", 1);
        let retry_at = now + 60_000;
        let first_plan = test_plan(
            &run_id,
            &claimed.id,
            "legacy-holder",
            &lease_id,
            now + 30_000,
            vec![bucket.clone()],
            None,
            None,
            false,
        );
        let keys = admission.waiter_keys(&bucket.usage);
        let bucket_key = admission.step_key(&bucket.digest);
        let mut connection = valkey.connection().await.unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&bucket_key)
            .arg(now + 30_000)
            .arg("existing-holder|1")
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .arg(1)
            .query_async(&mut connection)
            .await
            .unwrap();
        let limited = execute_test_plan(&admission, &first_plan).await.unwrap();
        let AdmissionOutcome::Limited {
            capacity_wakeup: Some(wakeup),
            ..
        } = limited
        else {
            panic!("initial step claim should be limited");
        };
        let old_retry = queue.requeue(claimed, retry_at, now).await.unwrap();

        // Model a waiter persisted by the previous binary: the expiry zset,
        // metadata and generation keys exist, but no priority member was
        // written. Capacity release must leave the durable retry untouched;
        // its normal retry deadline remains the fallback.
        let _: () = redis::cmd("ZREM")
            .arg(&keys.priority)
            .arg(&old_retry.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("INCR")
            .arg(&keys.generation)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: i64 = redis::cmd("ZREM")
            .arg(&bucket_key)
            .arg("existing-holder|1")
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: i64 = redis::cmd("HDEL")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(
            !admission
                .wake_waiters_for_usage(&wakeup.usage)
                .await
                .unwrap()
        );
        let untouched = queue.load(&old_retry.id).await.unwrap();
        assert_eq!(untouched.generation_id, old_retry.generation_id);
        assert_eq!(untouched.at_ms, retry_at);

        // When the fallback claim reaches admission, current code registers
        // its priority score atomically alongside the waiter metadata.
        let retry_lease = token(now + 90_000);
        let mut retry_plan = test_plan(
            &run_id,
            &old_retry.id,
            "legacy-holder",
            &retry_lease,
            now + 90_000,
            vec![bucket.clone()],
            None,
            None,
            false,
        );
        retry_plan.generation_id = old_retry.generation_id;
        let mut score_item = old_retry.clone();
        score_item.at_ms = now;
        retry_plan.queue_score = score_item.score(now);

        let _: () = redis::cmd("ZADD")
            .arg(&bucket_key)
            .arg(now + 30_000)
            .arg("existing-holder|1")
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .arg(1)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(matches!(
            execute_test_plan(&admission, &retry_plan).await.unwrap(),
            AdmissionOutcome::Limited {
                capacity_wakeup: Some(_),
                ..
            }
        ));
        let indexed_score: Option<f64> = redis::cmd("ZSCORE")
            .arg(&keys.priority)
            .arg(&old_retry.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(indexed_score, Some(retry_plan.queue_score as f64));

        let mut retry_claim = old_retry;
        retry_claim.lease_id = Some(retry_lease);
        let _: () = redis::cmd("HSET")
            .arg(admission.queue_keys.queue_item())
            .arg(&retry_claim.id)
            .arg(serde_json::to_string(&retry_claim).unwrap())
            .query_async(&mut connection)
            .await
            .unwrap();
        let retry_waiting = queue.requeue(retry_claim, retry_at, now).await.unwrap();
        let _: i64 = redis::cmd("ZREM")
            .arg(&bucket_key)
            .arg("existing-holder|1")
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: i64 = redis::cmd("HDEL")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: i64 = redis::cmd("INCR")
            .arg(&keys.generation)
            .query_async(&mut connection)
            .await
            .unwrap();

        assert!(
            admission
                .wake_waiters_for_usage(&wakeup.usage)
                .await
                .unwrap()
        );
        let woken = queue.load(&retry_waiting.id).await.unwrap();
        assert_eq!(woken.generation_id, retry_waiting.generation_id);
        assert_eq!(woken.at_ms, retry_plan.queue_score);
    }

    #[tokio::test]
    async fn expiry_prune_preflights_later_bucket_type_before_mutation() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let queue = QueueStore::new(admission.connection.clone(), admission.queue_keys.clone());
        let now = now_ms();
        let first = step_bucket("f:function-a:expiry-preflight-first", 2);
        let second = step_bucket("f:function-a:expiry-preflight-second", 2);
        let first_key = admission.step_key(&first.digest);
        let second_key = admission.step_key(&second.digest);
        let waiter_keys = admission.waiter_keys(&first.usage);
        let expired_until = now - 1;
        let expired_holder = "expired-holder-first";
        let expired_record = StepLeaseRecord {
            version: 1,
            run_id: Ulid::from_parts((now - 30_000) as u64, 0).to_string(),
            job_id: expired_holder.into(),
            lease_id: token(expired_until),
            lease_until_ms: expired_until,
            buckets: vec![StoredStepBucket {
                digest: first.digest.clone(),
                usage: first.usage.clone(),
                weight: 1,
            }],
        };

        let mut connection = valkey.connection().await.unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&first_key)
            .arg(expired_until)
            .arg(format!("{expired_holder}|1"))
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.state_key())
            .arg(&first.usage)
            .arg(1)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.holds_key())
            .arg(expired_holder)
            .arg(serde_json::to_string(&expired_record).unwrap())
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&waiter_keys.generation)
            .arg(7)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&second_key)
            .arg("wrong-type")
            .query_async(&mut connection)
            .await
            .unwrap();

        let waiter_run_id = Ulid::from_parts((now - 20_000) as u64, 0).to_string();
        let waiter = queue
            .enqueue(
                priority_item("expiry-preflight-waiter", &waiter_run_id, 0),
                now + 60_000,
                now,
                None,
            )
            .await
            .unwrap();
        let waiter_metadata = format!("{waiter_run_id}|{}|7", waiter.generation_id);
        let waiter_score = waiter.score(now);
        let _: () = redis::cmd("ZADD")
            .arg(&waiter_keys.waiters)
            .arg(now + 60_000)
            .arg(&waiter.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&waiter_keys.priority)
            .arg(waiter_score)
            .arg(&waiter.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(&waiter_keys.metadata)
            .arg(&waiter.id)
            .arg(&waiter_metadata)
            .query_async(&mut connection)
            .await
            .unwrap();

        let run_id = Ulid::from_parts((now - 10_000) as u64, 0).to_string();
        let plan = test_plan(
            &run_id,
            "expiry-preflight-candidate",
            "candidate-holder",
            &token(now + 30_000),
            now + 30_000,
            vec![first.clone(), second],
            None,
            None,
            false,
        );
        seed_test_queue_claim(&admission, &plan).await.unwrap();
        let queue_claim_before: String = redis::cmd("HGET")
            .arg(admission.queue_keys.queue_item())
            .arg(&plan.job_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let result = admission.execute_plan(&plan).await;
        assert!(
            result.is_err(),
            "malformed second bucket must fail admission"
        );

        let first_members: Vec<String> = redis::cmd("ZRANGE")
            .arg(&first_key)
            .arg(0)
            .arg(-1)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(first_members, vec![format!("{expired_holder}|1")]);
        let used: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&first.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(used.as_deref(), Some("1"));
        let generation: Option<String> = redis::cmd("GET")
            .arg(&waiter_keys.generation)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(generation.as_deref(), Some("7"));
        let expired_holder_record: Option<String> = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg(expired_holder)
            .query_async(&mut connection)
            .await
            .unwrap();
        let expected_expired_record = serde_json::to_string(&expired_record).unwrap();
        assert_eq!(
            expired_holder_record.as_deref(),
            Some(expected_expired_record.as_str())
        );
        let candidate_holder_record: Option<String> = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg(&plan.holder)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(candidate_holder_record, None);
        let candidate_lease: Option<f64> = redis::cmd("ZSCORE")
            .arg(&first_key)
            .arg(format!("{}|{}", plan.holder, first.weight))
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(candidate_lease, None);
        let waiter_count: usize = redis::cmd("ZCARD")
            .arg(&waiter_keys.waiters)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(waiter_count, 1);
        let priority_score: Option<f64> = redis::cmd("ZSCORE")
            .arg(&waiter_keys.priority)
            .arg(&waiter.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(priority_score, Some(waiter_score as f64));
        let metadata: Option<String> = redis::cmd("HGET")
            .arg(&waiter_keys.metadata)
            .arg(&waiter.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(metadata.as_deref(), Some(waiter_metadata.as_str()));
        assert_eq!(queue.load(&waiter.id).await.unwrap().at_ms, waiter.at_ms);
        let queue_claim_after: String = redis::cmd("HGET")
            .arg(admission.queue_keys.queue_item())
            .arg(&plan.job_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(queue_claim_after, queue_claim_before);
        let malformed_bucket: Option<String> = redis::cmd("GET")
            .arg(&second_key)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(malformed_bucket.as_deref(), Some("wrong-type"));
    }

    #[tokio::test]
    async fn expiry_prune_advances_generation_and_wakes_retry_across_prune_bound() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let queue = QueueStore::new(admission.connection.clone(), admission.queue_keys.clone());
        let now = now_ms();
        let bucket = step_bucket("f:function-a:expiry-prune", 1);
        let bucket_key = admission.step_key(&bucket.digest);
        let keys = admission.waiter_keys(&bucket.usage);
        let expired_until = now - 1;
        let expired_record = StepLeaseRecord {
            version: 1,
            run_id: Ulid::from_parts((now - 30_000) as u64, 0).to_string(),
            job_id: "expired-holder-000".into(),
            lease_id: token(expired_until),
            lease_until_ms: expired_until,
            buckets: vec![StoredStepBucket {
                digest: bucket.digest.clone(),
                usage: bucket.usage.clone(),
                weight: 1,
            }],
        };

        let mut connection = valkey.connection().await.unwrap();
        let mut seed = redis::pipe();
        for index in 0..257 {
            seed.cmd("ZADD")
                .arg(&bucket_key)
                .arg(expired_until)
                .arg(format!("expired-holder-{index:03}|1"))
                .ignore();
        }
        let _: () = seed.query_async(&mut connection).await.unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .arg(257)
            .query_async(&mut connection)
            .await
            .unwrap();
        for index in [0, 256] {
            let holder = format!("expired-holder-{index:03}");
            let mut record = expired_record.clone();
            record.job_id = holder.clone();
            let _: () = redis::cmd("HSET")
                .arg(admission.holds_key())
                .arg(holder)
                .arg(serde_json::to_string(&record).unwrap())
                .query_async(&mut connection)
                .await
                .unwrap();
        }

        let waiter_run_id = Ulid::from_parts((now - 20_000) as u64, 0).to_string();
        let waiter = queue
            .enqueue(
                priority_item("expiry-prune-waiter", &waiter_run_id, 0),
                now + 60_000,
                now,
                None,
            )
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.waiters)
            .arg(now + 60_000)
            .arg(&waiter.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.priority)
            .arg(waiter.score(now))
            .arg(&waiter.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(&keys.metadata)
            .arg(&waiter.id)
            .arg(format!("{waiter_run_id}|{}|0", waiter.generation_id))
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&keys.generation)
            .arg(0)
            .query_async(&mut connection)
            .await
            .unwrap();

        let current_run_id = Ulid::from_parts((now - 10_000) as u64, 0).to_string();
        let initial = queue
            .enqueue(
                priority_item("expiry-prune-current", &current_run_id, 0),
                now,
                now,
                None,
            )
            .await
            .unwrap();
        let lease_id = queue
            .lease(&initial, Duration::from_secs(30), now)
            .await
            .unwrap();
        let claimed = queue.load(&initial.id).await.unwrap();
        let mut first_plan = test_plan(
            &current_run_id,
            &claimed.id,
            "item:expiry-prune-current",
            &lease_id,
            lease_timestamp(&lease_id).unwrap(),
            vec![bucket.clone()],
            None,
            None,
            false,
        );
        first_plan.generation_id = claimed.generation_id;
        first_plan.queue_score = claimed.score(now);

        seed_test_queue_claim(&admission, &first_plan)
            .await
            .unwrap();
        let first_wakeup = match admission.execute_plan(&first_plan).await.unwrap() {
            AdmissionOutcome::Limited {
                retry_at_ms: None,
                capacity_wakeup: Some(wakeup),
            } => wakeup,
            other => panic!("the first bounded prune should register a retry, got {other:?}"),
        };
        let _: () = redis::cmd("HSET")
            .arg(admission.queue_keys.queue_item())
            .arg(&claimed.id)
            .arg(serde_json::to_string(&claimed).unwrap())
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(first_wakeup.usage, bucket.usage);
        assert_eq!(first_wakeup.generation, 1);
        // Before pruning advanced the generation, this waiter stayed at its
        // fallback deadline because no capacity wake could pass the fence.
        let generation: Option<String> = redis::cmd("GET")
            .arg(&keys.generation)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(generation.as_deref(), Some("1"));
        let current_metadata: Option<String> = redis::cmd("HGET")
            .arg(&keys.metadata)
            .arg(&first_plan.job_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let current_metadata = current_metadata.unwrap();
        assert_eq!(
            current_metadata,
            format!(
                "{}|{}|{}",
                first_plan.run_id,
                first_plan.generation_id + 1,
                first_wakeup.generation
            )
        );
        assert_eq!(current_metadata.split('|').count(), 3);
        let remaining_expired: usize = redis::cmd("ZCARD")
            .arg(&bucket_key)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(remaining_expired, 1);
        let used: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(used.as_deref(), Some("1"));
        let expired_holder: Option<String> = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg("expired-holder-000")
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(expired_holder, None);
        let woken_waiter = queue.load(&waiter.id).await.unwrap();
        let mut expected_waiter = waiter.clone();
        expected_waiter.at_ms = now;
        assert_eq!(woken_waiter.at_ms, expected_waiter.score(now));

        // The second bounded pass removes the last expired member while this
        // retry is still leased. Its scan must leave the exact retry metadata
        // for the existing post-settle hook to consume after requeue.
        let trigger_run_id = Ulid::from_parts((now - 5_000) as u64, 0).to_string();
        let trigger_until = now + 30_000;
        let trigger = test_plan(
            &trigger_run_id,
            "expiry-prune-trigger",
            "item:expiry-prune-trigger",
            &token(trigger_until),
            trigger_until,
            vec![bucket.clone()],
            None,
            Some(ThrottleInput {
                key: "expiry-prune-trigger".into(),
                limit: 1,
                burst: 0,
                period_ms: 1_000,
            }),
            true,
        );
        let throttle_key = admission.throttle_key(&trigger.account_id, "expiry-prune-trigger");
        let _: () = redis::cmd("SET")
            .arg(&throttle_key)
            .arg(now + 10_000)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(matches!(
            execute_test_plan(&admission, &trigger).await.unwrap(),
            AdmissionOutcome::Limited {
                retry_at_ms: Some(_),
                capacity_wakeup: None,
            }
        ));
        let throttle_tat: Option<String> = redis::cmd("GET")
            .arg(&throttle_key)
            .query_async(&mut connection)
            .await
            .unwrap();
        let expected_tat = (now + 10_000).to_string();
        assert_eq!(throttle_tat.as_deref(), Some(expected_tat.as_str()));
        let trigger_marker: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(format!("start:{}", trigger.run_id))
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(trigger_marker, None);
        let trigger_hold: Option<String> = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg(&trigger.holder)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(trigger_hold, None);
        let generation: Option<String> = redis::cmd("GET")
            .arg(&keys.generation)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(generation.as_deref(), Some("2"));
        let remaining_expired: usize = redis::cmd("ZCARD")
            .arg(&bucket_key)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(remaining_expired, 0);
        let used: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(used, None);
        let last_expired_holder: Option<String> = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg("expired-holder-256")
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(last_expired_holder, None);

        let retry = queue
            .requeue(
                queue.load(&first_plan.job_id).await.unwrap(),
                now + 60_000,
                now,
            )
            .await
            .unwrap();
        assert!(
            admission
                .wake_settled_retry(&retry, &first_wakeup)
                .await
                .unwrap()
        );
        let woken_retry = queue.load(&retry.id).await.unwrap();
        assert_eq!(woken_retry.generation_id, retry.generation_id);
        let mut expected_retry = retry.clone();
        expected_retry.at_ms = now;
        assert_eq!(woken_retry.at_ms, expected_retry.score(now));

        let next_run_id = Ulid::from_parts((now - 4_000) as u64, 0).to_string();
        let next = test_plan(
            &next_run_id,
            "expiry-prune-next",
            "item:expiry-prune-next",
            &token(trigger_until),
            trigger_until,
            vec![bucket.clone()],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&admission, &next).await.unwrap(),
            AdmissionOutcome::Admitted
        );
        let used: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(used.as_deref(), Some("1"));
        let active_members: Vec<String> = redis::cmd("ZRANGE")
            .arg(&bucket_key)
            .arg(0)
            .arg(-1)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(active_members, vec![format!("{}|1", next.holder)]);
    }

    // These are queue-order checks only. The service_dispatch priority test
    // separately verifies which callback is actually admitted and runs first.
    #[tokio::test]
    async fn capacity_release_keeps_unregistered_high_priority_item_at_queue_head() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let queue = QueueStore::new(admission.connection.clone(), admission.queue_keys.clone());
        let now = now_ms();
        let low_run_id = Ulid::from_parts((now - 10_000) as u64, 0).to_string();
        let high_run_id = Ulid::from_parts((now - 9_000) as u64, 0).to_string();

        let low_initial = queue
            .enqueue(
                priority_item("low-priority", &low_run_id, 0),
                now,
                now,
                None,
            )
            .await
            .unwrap();
        queue
            .lease(&low_initial, Duration::from_secs(30), now)
            .await
            .unwrap();
        let low_leased = queue.load(&low_initial.id).await.unwrap();
        let low_waiting = queue.requeue(low_leased, now + 60_000, now).await.unwrap();
        let high = queue
            .enqueue(
                priority_item("high-priority", &high_run_id, 600),
                now,
                now,
                None,
            )
            .await
            .unwrap();
        assert!(high.score(now) < low_initial.score(now));

        let keys = admission.waiter_keys("same-function-capacity");
        let mut connection = valkey.connection().await.unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.waiters)
            .arg(now + 60_000)
            .arg(&low_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.priority)
            .arg(low_initial.score(now))
            .arg(&low_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(&keys.metadata)
            .arg(&low_waiting.id)
            .arg(format!("{}|{}|0", low_run_id, low_waiting.generation_id))
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&keys.generation)
            .arg("1")
            .query_async(&mut connection)
            .await
            .unwrap();

        assert!(
            admission
                .wake_waiters_for_usage("same-function-capacity")
                .await
                .unwrap()
        );
        let ready: Vec<String> = redis::cmd("ZRANGE")
            .arg(admission.queue_keys.ready_queue("function-a"))
            .arg(0)
            .arg(-1)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(ready.first(), Some(&high.id));
        assert!(ready.contains(&low_waiting.id));
        let high_waiter: i64 = redis::cmd("HEXISTS")
            .arg(&keys.metadata)
            .arg(&high.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(
            high_waiter, 0,
            "the higher-scored due item must remain outside the capacity waiter set"
        );
    }

    #[tokio::test]
    async fn capacity_release_priority_index_finds_high_item_past_expiry_page() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let queue = QueueStore::new(admission.connection.clone(), admission.queue_keys.clone());
        let now = now_ms();
        let usage = "same-function-capacity";
        let keys = admission.waiter_keys(usage);

        let mut low_items = Vec::new();
        for index in 0..40 {
            let run_id = Ulid::from_parts((now - 10_000 + index) as u64, 0).to_string();
            let initial = queue
                .enqueue(
                    priority_item(&format!("low-{index:02}"), &run_id, 0),
                    now,
                    now,
                    None,
                )
                .await
                .unwrap();
            let waiting = queue
                .requeue(initial.clone(), now + 60_000, now)
                .await
                .unwrap();
            low_items.push((run_id, initial, waiting));
        }

        // This item expires after the first page by waiter expiry, but its
        // queue score is higher priority than every earlier waiter.
        let high_run_id = Ulid::from_parts((now - 20_000) as u64, 0).to_string();
        let high_initial = queue
            .enqueue(
                priority_item("z-high-priority", &high_run_id, 1_000),
                now,
                now,
                None,
            )
            .await
            .unwrap();
        let high_waiting = queue
            .requeue(high_initial.clone(), now + 60_000, now)
            .await
            .unwrap();

        let mut connection = valkey.connection().await.unwrap();
        for (run_id, initial, waiting) in &low_items {
            let _: () = redis::cmd("ZADD")
                .arg(&keys.waiters)
                .arg(now + 50_000)
                .arg(&waiting.id)
                .query_async(&mut connection)
                .await
                .unwrap();
            let _: () = redis::cmd("ZADD")
                .arg(&keys.priority)
                .arg(initial.score(now))
                .arg(&waiting.id)
                .query_async(&mut connection)
                .await
                .unwrap();
            let _: () = redis::cmd("HSET")
                .arg(&keys.metadata)
                .arg(&waiting.id)
                .arg(format!("{run_id}|{}|0", waiting.generation_id))
                .query_async(&mut connection)
                .await
                .unwrap();
        }
        let _: () = redis::cmd("ZADD")
            .arg(&keys.waiters)
            .arg(now + 60_000)
            .arg(&high_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.priority)
            .arg(high_initial.score(now))
            .arg(&high_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(&keys.metadata)
            .arg(&high_waiting.id)
            .arg(format!("{high_run_id}|{}|0", high_waiting.generation_id))
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&keys.generation)
            .arg("1")
            .query_async(&mut connection)
            .await
            .unwrap();

        let waiter_rank: i64 = redis::cmd("ZRANK")
            .arg(&keys.waiters)
            .arg(&high_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(waiter_rank >= WAITER_SCAN_LIMIT as i64 + 1);
        assert!(admission.wake_waiters_for_usage(usage).await.unwrap());
        let ready: Vec<String> = redis::cmd("ZRANGE")
            .arg(admission.queue_keys.ready_queue("function-a"))
            .arg(0)
            .arg(-1)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(ready.first(), Some(&high_waiting.id));
    }

    #[tokio::test]
    async fn capacity_release_scans_past_stale_priority_pages() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let queue = QueueStore::new(admission.connection.clone(), admission.queue_keys.clone());
        let now = now_ms();
        let usage = "same-function-capacity";
        let keys = admission.waiter_keys(usage);
        let mut connection = valkey.connection().await.unwrap();

        // Stale top-ranked registrations occupy more than one bounded page.
        // Each is removed without hiding a live retry behind them.
        for index in 0..40 {
            let job_id = format!("stale-priority-{index:02}");
            let _: () = redis::cmd("ZADD")
                .arg(&keys.waiters)
                .arg(now + 50_000)
                .arg(&job_id)
                .query_async(&mut connection)
                .await
                .unwrap();
            let _: () = redis::cmd("ZADD")
                .arg(&keys.priority)
                .arg(-100_000 + index)
                .arg(&job_id)
                .query_async(&mut connection)
                .await
                .unwrap();
        }

        let live_run_id = Ulid::from_parts((now - 20_000) as u64, 0).to_string();
        let live_initial = queue
            .enqueue(
                priority_item("live-after-stale", &live_run_id, 0),
                now,
                now,
                None,
            )
            .await
            .unwrap();
        let live_waiting = queue
            .requeue(live_initial.clone(), now + 60_000, now)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.waiters)
            .arg(now + 60_000)
            .arg(&live_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg(&keys.priority)
            .arg(live_initial.score(now))
            .arg(&live_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(&keys.metadata)
            .arg(&live_waiting.id)
            .arg(format!("{live_run_id}|{}|0", live_waiting.generation_id))
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&keys.generation)
            .arg("1")
            .query_async(&mut connection)
            .await
            .unwrap();

        assert!(admission.wake_waiters_for_usage(usage).await.unwrap());
        let ready: Vec<String> = redis::cmd("ZRANGE")
            .arg(admission.queue_keys.ready_queue("function-a"))
            .arg(0)
            .arg(-1)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(ready.first(), Some(&live_waiting.id));
        let remaining: usize = redis::cmd("ZCARD")
            .arg(&keys.priority)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(remaining, 0);
    }

    #[tokio::test]
    async fn release_between_limit_and_requeue_preserves_unregistered_priority_head() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let queue = QueueStore::new(admission.connection.clone(), admission.queue_keys.clone());
        let now = now_ms();
        let bucket = step_bucket("f:function-a:release-requeue-priority", 1);
        let blocker_deadline = now + 30_000;
        let blocker = test_plan(
            "01JTEST00000000000000000031",
            "job-priority-blocker",
            "item:priority-blocker",
            &token(blocker_deadline),
            blocker_deadline,
            vec![bucket.clone()],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&admission, &blocker).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let low_run_id = Ulid::from_parts((now - 10_000) as u64, 0).to_string();
        let low_lease = token(now + 30_000);
        let mut low_plan = test_plan(
            &low_run_id,
            "in-flight-low",
            "item:in-flight-low",
            &low_lease,
            now + 30_000,
            vec![bucket],
            None,
            None,
            false,
        );
        low_plan.queue_score = QueueItem {
            at_ms: now,
            data: priority_item("in-flight-low", &low_run_id, 0),
            ..QueueItem::default()
        }
        .score(now);
        let wakeup = match execute_test_plan(&admission, &low_plan).await.unwrap() {
            AdmissionOutcome::Limited {
                capacity_wakeup: Some(wakeup),
                ..
            } => wakeup,
            other => panic!("expected capacity-limited low item, got {other:?}"),
        };
        // The atomic admission helper seeds only the fields read by its Lua
        // fence. Store a full queue record as the consumer does before
        // exercising the real post-settle requeue path below.
        let low_claim = QueueItem {
            id: low_plan.job_id.clone(),
            at_ms: now,
            wall_time_ms: now,
            function_id: low_plan.function_id.clone(),
            env_id: low_plan.env_id.clone(),
            data: priority_item("in-flight-low", &low_run_id, 0),
            lease_id: Some(low_plan.lease_id.clone()),
            generation_id: low_plan.generation_id,
            ..QueueItem::default()
        };
        let mut connection = valkey.connection().await.unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.queue_keys.queue_item())
            .arg(&low_plan.job_id)
            .arg(serde_json::to_string(&low_claim).unwrap())
            .query_async(&mut connection)
            .await
            .unwrap();
        let low_leased = queue.load(&low_plan.job_id).await.unwrap();

        let high_run_id = Ulid::from_parts((now - 9_000) as u64, 0).to_string();
        let high = queue
            .enqueue(
                priority_item("in-flight-high", &high_run_id, 600),
                now,
                now,
                None,
            )
            .await
            .unwrap();
        assert!(
            admission
                .release_holder_for_test(&blocker.holder, &blocker.lease_id)
                .await
                .unwrap()
        );

        let keys = admission.waiter_keys(&wakeup.usage);
        let mut connection = valkey.connection().await.unwrap();
        let registered: usize = redis::cmd("ZCARD")
            .arg(&keys.waiters)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(
            registered, 1,
            "release must not consume the pre-settle retry"
        );

        let low_requeued = queue.requeue(low_leased, now + 60_000, now).await.unwrap();
        assert!(
            admission
                .wake_settled_retry(&low_requeued, &wakeup)
                .await
                .unwrap()
        );
        let ready: Vec<String> = redis::cmd("ZRANGE")
            .arg(admission.queue_keys.ready_queue("function-a"))
            .arg(0)
            .arg(-1)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(ready.first(), Some(&high.id));
        assert!(ready.contains(&low_requeued.id));
        let scored: Vec<(String, f64)> = redis::cmd("ZRANGE")
            .arg(admission.queue_keys.ready_queue("function-a"))
            .arg(0)
            .arg(-1)
            .arg("WITHSCORES")
            .query_async(&mut connection)
            .await
            .unwrap();
        let high_score = scored
            .iter()
            .find(|(job_id, _)| job_id == &high.id)
            .map(|(_, score)| *score)
            .unwrap();
        let low_score = scored
            .iter()
            .find(|(job_id, _)| job_id == &low_requeued.id)
            .map(|(_, score)| *score)
            .unwrap();
        assert!(
            high_score < low_score,
            "the release-race wake must preserve priority scores, not claim low directly"
        );
    }

    fn priority_item(job_id: &str, run_id: &str, priority_factor: i64) -> Item {
        Item {
            job_id: Some(job_id.into()),
            kind: KIND_EDGE.into(),
            env_id: "workspace-a".into(),
            priority_factor: Some(priority_factor),
            identifier: native_step_state::run_state::Identifier {
                run_id: run_id.into(),
                account_id: "account-a".into(),
                function_id: "function-a".into(),
                app_id: "app-a".into(),
                function_version: 1,
                event_id: "01JTEST00000000000000000006".into(),
                ..native_step_state::run_state::Identifier::default()
            },
            ..Item::default()
        }
    }

    fn token(expires_at_ms: i64) -> String {
        Ulid::from_parts(expires_at_ms as u64, 0).to_string()
    }

    #[allow(clippy::too_many_arguments)]
    fn test_plan(
        run_id: &str,
        job_id: &str,
        holder: &str,
        lease_id: &str,
        until: i64,
        buckets: Vec<StepBucket>,
        function_hold: Option<FunctionHold>,
        throttle: Option<ThrottleInput>,
        start: bool,
    ) -> AdmissionPlan {
        AdmissionPlan {
            version: 1,
            run_id: run_id.into(),
            account_id: "account-a".into(),
            function_id: "function-a".into(),
            app_id: "app-a".into(),
            function_version: 1,
            event_id: "01JTEST00000000000000000006".into(),
            env_id: "workspace-a".into(),
            kind: if start { KIND_START } else { KIND_EDGE }.into(),
            job_id: job_id.into(),
            generation_id: 1,
            queue_score: 0,
            holder: holder.into(),
            lease_id: lease_id.into(),
            lease_until_ms: until,
            start,
            function_hold,
            buckets,
            throttle,
            #[cfg(test)]
            priority_handoff: false,
        }
    }

    fn step_bucket(key: &str, limit: i64) -> StepBucket {
        let digest = digest(key);
        StepBucket {
            usage: format!("step-usage:{digest}"),
            digest,
            limit,
            weight: 1,
        }
    }

    fn function_hold() -> FunctionHold {
        FunctionHold {
            version: 1,
            account_id: "account-a".into(),
            function_id: "function-a".into(),
            buckets: vec![FunctionBucket {
                usage: "usage:account-a:fn:function-a:".into(),
                capacity: "cap:account-a:fn:function-a".into(),
                limit: 1,
                weight: 1,
            }],
        }
    }

    async fn seed_test_queue_claim(
        admission: &DirectAdmission<redis::aio::MultiplexedConnection>,
        plan: &AdmissionPlan,
    ) -> Result<(), AdmissionError> {
        // The production script fences admission against the exact currently
        // leased queue row. Low-level Lua tests seed that row from their plan
        // so each test still exercises the same atomic guard.
        let queue_row = serde_json::json!({
            "id": plan.job_id,
            "leaseID": plan.lease_id,
            "genID": plan.generation_id,
            "wfID": plan.function_id,
            "wsID": plan.env_id,
            "data": {
                "kind": plan.kind,
                "wsID": plan.env_id,
                "identifier": {
                    "runID": plan.run_id,
                    "aID": plan.account_id,
                    "wID": plan.function_id,
                    "wsID": plan.env_id,
                    "appID": plan.app_id,
                    "wv": plan.function_version,
                    "evtID": plan.event_id,
                }
            }
        });
        let mut connection = admission.connection.clone();
        let _: () = redis::cmd("HSET")
            .arg(admission.queue_keys.queue_item())
            .arg(&plan.job_id)
            .arg(queue_row.to_string())
            .query_async(&mut connection)
            .await?;
        Ok(())
    }

    async fn execute_test_plan(
        admission: &DirectAdmission<redis::aio::MultiplexedConnection>,
        plan: &AdmissionPlan,
    ) -> Result<AdmissionOutcome, AdmissionError> {
        seed_test_queue_claim(admission, plan).await?;
        admission.execute_plan(plan).await
    }

    type PriorityFixture = (
        TestValkey,
        DirectAdmission<redis::aio::MultiplexedConnection>,
        crate::direct_fn_concurrency::DirectFnConcurrency<redis::aio::MultiplexedConnection>,
        QueueStore<redis::aio::MultiplexedConnection>,
    );

    async fn priority_fixture(prefix: &str) -> PriorityFixture {
        let valkey = TestValkey::start().await;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let keys = QueueKeys {
            prefix: prefix.into(),
        };
        let mut connection = valkey.connection().await.unwrap();
        let protocol_key = format!("{{{prefix}}}:direct:admission-handoff:protocol");
        let protocol = priority_handoff_protocol_value_for_test(DEFAULT_PRIORITY_HANDOFF_EPOCH);
        let _: String = redis::cmd("SET")
            .arg(protocol_key)
            .arg(protocol)
            .query_async(&mut connection)
            .await
            .unwrap();
        let admission = DirectAdmission::new(pool.clone(), connection.clone(), keys.clone())
            .with_priority_handoff_for_test();
        let function_concurrency = crate::direct_fn_concurrency::DirectFnConcurrency::new(
            pool,
            connection.clone(),
            keys.clone(),
        )
        .with_priority_handoff_for_test();
        let queue = QueueStore::new(connection, keys);
        (valkey, admission, function_concurrency, queue)
    }

    fn priority_start_item(job_id: &str, run_id: &str, factor: i64) -> Item {
        Item {
            job_id: Some(job_id.into()),
            kind: KIND_START.into(),
            env_id: "workspace-a".into(),
            priority_factor: Some(factor),
            identifier: native_step_state::run_state::Identifier {
                run_id: run_id.into(),
                account_id: "account-a".into(),
                function_id: "function-a".into(),
                app_id: "app-a".into(),
                function_version: 1,
                event_id: "01JTEST00000000000000000006".into(),
                env_id: "workspace-a".into(),
                ..native_step_state::run_state::Identifier::default()
            },
            ..Item::default()
        }
    }

    async fn enqueue_priority_start(
        queue: &QueueStore<redis::aio::MultiplexedConnection>,
        now: i64,
        job_id: &str,
        run_id: &str,
        factor: i64,
    ) -> QueueItem {
        queue
            .enqueue(priority_start_item(job_id, run_id, factor), now, now, None)
            .await
            .unwrap()
    }

    async fn lease_priority_start(
        queue: &QueueStore<redis::aio::MultiplexedConnection>,
        item: &QueueItem,
        now: i64,
    ) -> QueueItem {
        queue
            .lease(item, Duration::from_secs(30), now)
            .await
            .unwrap();
        queue.load(&item.id).await.unwrap()
    }

    fn priority_admission_plan(claim: &QueueItem, hold: FunctionHold, now: i64) -> AdmissionPlan {
        let lease_id = claim.lease_id.as_deref().unwrap();
        let until = Ulid::from_string(lease_id).unwrap().timestamp_ms() as i64;
        let mut plan = test_plan(
            &claim.data.identifier.run_id,
            &claim.id,
            &format!("item:{}:{}", claim.data.identifier.run_id, claim.id),
            lease_id,
            until,
            Vec::new(),
            Some(hold),
            None,
            true,
        );
        plan.account_id = claim.data.identifier.account_id.clone();
        plan.function_id = claim.data.identifier.function_id.clone();
        plan.app_id = claim.data.identifier.app_id.clone();
        plan.function_version = claim.data.identifier.function_version;
        plan.event_id = claim.data.identifier.event_id.clone();
        plan.env_id = claim.data.identifier.env_id.clone();
        plan.generation_id = claim.generation_id;
        plan.queue_score = claim.score(now);
        plan
    }

    fn priority_step_admission_plan(
        claim: &QueueItem,
        bucket: StepBucket,
        now: i64,
    ) -> AdmissionPlan {
        let lease_id = claim.lease_id.as_deref().unwrap();
        let until = Ulid::from_string(lease_id).unwrap().timestamp_ms() as i64;
        let mut plan = test_plan(
            &claim.data.identifier.run_id,
            &claim.id,
            &format!("item:{}:{}", claim.data.identifier.run_id, claim.id),
            lease_id,
            until,
            vec![bucket],
            None,
            None,
            true,
        );
        plan.account_id = claim.data.identifier.account_id.clone();
        plan.function_id = claim.data.identifier.function_id.clone();
        plan.app_id = claim.data.identifier.app_id.clone();
        plan.function_version = claim.data.identifier.function_version;
        plan.event_id = claim.data.identifier.event_id.clone();
        plan.env_id = claim.data.identifier.env_id.clone();
        plan.generation_id = claim.generation_id;
        plan.queue_score = claim.score(now);
        plan
    }

    async fn admit_priority_claim(
        admission: &DirectAdmission<redis::aio::MultiplexedConnection>,
        claim: &QueueItem,
        hold: FunctionHold,
        now: i64,
    ) -> (AdmissionOutcome, AdmissionPlan) {
        let plan = priority_admission_plan(claim, hold, now);
        let outcome = admission.execute_plan(&plan).await.unwrap();
        (outcome, plan)
    }

    async fn admit_priority_step_claim(
        admission: &DirectAdmission<redis::aio::MultiplexedConnection>,
        claim: &QueueItem,
        bucket: StepBucket,
        now: i64,
    ) -> (AdmissionOutcome, AdmissionPlan) {
        let plan = priority_step_admission_plan(claim, bucket, now);
        let outcome = admission.execute_plan(&plan).await.unwrap();
        (outcome, plan)
    }

    async fn occupy_function_slot(
        owner: &crate::direct_fn_concurrency::DirectFnConcurrency<
            redis::aio::MultiplexedConnection,
        >,
        holder_run: &str,
        hold: &FunctionHold,
    ) {
        owner
            .sync_registration(
                "account-a",
                "function-a",
                1,
                &serde_json::json!({"concurrency": {"fn": [{"limit": 1}]}}),
            )
            .await
            .unwrap();
        assert_eq!(
            owner
                .acquire_record_for_test(holder_run, hold.clone())
                .await
                .unwrap(),
            crate::direct_fn_concurrency::AcquireOutcome::Acquired
        );
    }

    async fn terminally_release_function_slot(
        admission: &DirectAdmission<redis::aio::MultiplexedConnection>,
        owner: &crate::direct_fn_concurrency::DirectFnConcurrency<
            redis::aio::MultiplexedConnection,
        >,
        prefix: &str,
        holder_run: &str,
        fail_after_write: bool,
    ) -> Result<
        crate::direct_fn_concurrency::ReleaseOutcome,
        crate::direct_fn_concurrency::DirectFnConcurrencyError,
    > {
        let receipt = format!("terminal-receipt:{holder_run}");
        let mut connection = admission.connection.clone();
        let _: () = redis::cmd("HSET")
            .arg(format!("{{{prefix}}}:direct:terminal:receipts"))
            .arg(holder_run)
            .arg(&receipt)
            .query_async(&mut connection)
            .await
            .unwrap();
        if fail_after_write {
            owner.fail_once_for_test(
                crate::direct_fn_concurrency::DirectFnConcurrencyFaultPoint::AfterReleaseWrite,
            );
        }
        owner
            .release_record_for_test(holder_run, "account-a", "function-a", receipt.as_bytes())
            .await
    }

    async fn set_priority_handoff_protocol(
        admission: &DirectAdmission<redis::aio::MultiplexedConnection>,
        protocol: Option<&str>,
    ) {
        let mut connection = admission.connection.clone();
        if let Some(protocol) = protocol {
            let _: String = redis::cmd("SET")
                .arg(admission.handoff_protocol_key_for_test())
                .arg(protocol)
                .query_async(&mut connection)
                .await
                .unwrap();
        } else {
            let _: i64 = redis::cmd("DEL")
                .arg(admission.handoff_protocol_key_for_test())
                .query_async(&mut connection)
                .await
                .unwrap();
        }
    }

    fn trace_priority(phase: &str, detail: serde_json::Value) {
        eprintln!(
            "priority-inversion-trace {phase} {}",
            serde_json::to_string(&detail).unwrap()
        );
    }

    #[tokio::test]
    async fn priority_handoff_rejects_missing_wrong_and_stale_protocol_epochs() {
        let (_valkey, admission, _owner, _queue) = priority_fixture("priority-epoch-invalid").await;
        let now = now_ms();
        let bucket = step_bucket("priority-epoch-invalid", 1);
        let run_id = Ulid::from_parts((now - 100) as u64, 81).to_string();
        let until = now + 30_000;
        let lease = token(until);
        let holder = format!("item:{run_id}:priority-epoch-invalid");
        let plan = test_plan(
            &run_id,
            "priority-epoch-invalid-job",
            &holder,
            &lease,
            until,
            vec![bucket.clone()],
            None,
            None,
            false,
        );

        for protocol in [
            None,
            Some("priority-handoff:v2:1"),
            Some("priority-handoff:v1:2"),
        ] {
            set_priority_handoff_protocol(&admission, protocol).await;
            let error = execute_test_plan(&admission, &plan)
                .await
                .expect_err("an opted-in worker must fail closed on a missing or changed epoch");
            assert_eq!(
                error.to_string(),
                "direct admission: priority handoff protocol epoch changed"
            );
        }

        let mut connection = admission.connection.clone();
        let usage: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let hold: Option<String> = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg(&holder)
            .query_async(&mut connection)
            .await
            .unwrap();
        let waiter_count: i64 = redis::cmd("ZCARD")
            .arg(admission.waiter_keys(&bucket.usage).waiters)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(usage, None);
        assert_eq!(hold, None);
        assert_eq!(waiter_count, 0);
    }

    #[tokio::test]
    async fn stale_priority_handoff_worker_cannot_admit_release_or_scan_after_epoch_change() {
        let (_valkey, admission, owner, queue) = priority_fixture("priority-epoch-stale").await;
        let now = now_ms();
        let step = step_bucket("priority-epoch-stale-step", 1);
        let step_run = Ulid::from_parts((now - 30) as u64, 82).to_string();
        let step_until = now + 30_000;
        let step_token = token(step_until);
        let step_holder = format!("item:{step_run}:priority-epoch-stale-step");
        let step_plan = test_plan(
            &step_run,
            "priority-epoch-stale-step-job",
            &step_holder,
            &step_token,
            step_until,
            vec![step.clone()],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&admission, &step_plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let stale_function_hold = FunctionHold {
            version: 1,
            account_id: "account-a".into(),
            function_id: "function-a".into(),
            buckets: vec![FunctionBucket {
                usage: "usage:account-a:fn:function-a:stale-epoch-release".into(),
                capacity: "cap:account-a:fn:function-a:stale-epoch-release".into(),
                limit: 1,
                weight: 1,
            }],
        };
        let mut connection = admission.connection.clone();
        let _: i64 = redis::cmd("HSET")
            .arg(admission.state_key())
            .arg(&stale_function_hold.buckets[0].capacity)
            .arg(1)
            .query_async(&mut connection)
            .await
            .unwrap();
        let stale_function_run = Ulid::from_parts((now - 20) as u64, 83).to_string();
        assert_eq!(
            owner
                .acquire_record_for_test(&stale_function_run, stale_function_hold.clone())
                .await
                .unwrap(),
            crate::direct_fn_concurrency::AcquireOutcome::Acquired
        );
        let stale_function_receipt = format!("terminal-receipt:{stale_function_run}");
        let _: i64 = redis::cmd("HSET")
            .arg(admission.terminal_receipts_key())
            .arg(&stale_function_run)
            .arg(&stale_function_receipt)
            .query_async(&mut connection)
            .await
            .unwrap();

        let shared_hold = function_hold();
        let shared_holder_run = Ulid::from_parts((now - 10) as u64, 84).to_string();
        occupy_function_slot(&owner, &shared_holder_run, &shared_hold).await;
        let high_run = Ulid::from_parts((now - 1_000) as u64, 85).to_string();
        let high_item =
            enqueue_priority_start(&queue, now, "priority-epoch-high", &high_run, 600).await;
        let high_claim = lease_priority_start(&queue, &high_item, now).await;
        let (limited, _) =
            admit_priority_claim(&admission, &high_claim, shared_hold.clone(), now).await;
        assert!(matches!(limited, AdmissionOutcome::Limited { .. }));
        let high_waiting = queue.requeue(high_claim, now + 60_000, now).await.unwrap();
        assert!(high_waiting.generation_id > 1);
        assert!(matches!(
            terminally_release_function_slot(
                &admission,
                &owner,
                "priority-epoch-stale",
                &shared_holder_run,
                true,
            )
            .await,
            Err(
                crate::direct_fn_concurrency::DirectFnConcurrencyError::Injected(
                    crate::direct_fn_concurrency::DirectFnConcurrencyFaultPoint::AfterReleaseWrite
                )
            )
        ));

        let waiter_keys = admission.waiter_keys(&shared_hold.buckets[0].usage);
        let pending_before: Option<String> = redis::cmd("GET")
            .arg(&waiter_keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        let priority_count_before: i64 = redis::cmd("ZCARD")
            .arg(&waiter_keys.priority)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(pending_before.is_some());

        let next_protocol = priority_handoff_protocol_value_for_test(2);
        set_priority_handoff_protocol(&admission, Some(&next_protocol)).await;

        let protocol_key = admission.handoff_protocol_key_for_test();
        let prior_protocol = priority_handoff_protocol_value_for_test(1);
        let waiting_before = queue.load(&high_waiting.id).await.unwrap();
        let wake_error = queue
            .wake_requeued_if_with_protocol_fence(
                &high_waiting.id,
                &high_run,
                high_waiting.generation_id,
                now,
                Some((&protocol_key, &prior_protocol)),
            )
            .await
            .expect_err("a stale scanner must not wake the queue item after epoch rotation");
        assert!(wake_error.to_string().contains("protocol epoch changed"));
        let waiting_after = queue.load(&high_waiting.id).await.unwrap();
        assert_eq!(waiting_after.at_ms, waiting_before.at_ms);
        assert_eq!(waiting_after.generation_id, waiting_before.generation_id);
        assert_eq!(waiting_after.lease_id, waiting_before.lease_id);

        let admission_bucket = step_bucket("priority-epoch-stale-new-admission", 1);
        let admission_run = Ulid::from_parts((now - 5) as u64, 86).to_string();
        let admission_until = now + 30_000;
        let admission_token = token(admission_until);
        let admission_holder = format!("item:{admission_run}:priority-epoch-stale-new-admission");
        let admission_plan = test_plan(
            &admission_run,
            "priority-epoch-stale-new-admission-job",
            &admission_holder,
            &admission_token,
            admission_until,
            vec![admission_bucket.clone()],
            None,
            None,
            false,
        );
        let admission_error = execute_test_plan(&admission, &admission_plan)
            .await
            .expect_err("the prior epoch must not admit a new hold");
        assert!(
            admission_error
                .to_string()
                .contains("protocol epoch changed")
        );

        let changed_registration = serde_json::json!({"concurrency": {"fn": [{"limit": 2}]}});
        let registration_error = owner
            .sync_registration("account-a", "function-a", 2, &changed_registration)
            .await
            .expect_err("the prior epoch must not change function capacity registration");
        assert!(
            registration_error
                .to_string()
                .contains("protocol epoch changed")
        );

        let release_error = admission
            .release_holder_for_test(&step_holder, &step_token)
            .await
            .expect_err("the prior epoch must not release a step hold");
        assert!(release_error.to_string().contains("protocol epoch changed"));

        let function_release_error = owner
            .release_record_for_test(
                &stale_function_run,
                "account-a",
                "function-a",
                stale_function_receipt.as_bytes(),
            )
            .await
            .expect_err("the prior epoch must not release a function hold");
        assert!(
            function_release_error
                .to_string()
                .contains("protocol epoch changed")
        );

        let scan_error = admission
            .wake_waiters_for_usage(&shared_hold.buckets[0].usage)
            .await
            .expect_err("the prior epoch must not mutate a pending handoff scan");
        assert!(scan_error.to_string().contains("protocol epoch changed"));

        let step_usage: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&step.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let step_record: Option<String> = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg(&step_holder)
            .query_async(&mut connection)
            .await
            .unwrap();
        let stale_function_usage: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&stale_function_hold.buckets[0].usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let stale_function_record: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(format!("run:{stale_function_run}"))
            .query_async(&mut connection)
            .await
            .unwrap();
        let registration_capacity: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&shared_hold.buckets[0].capacity)
            .query_async(&mut connection)
            .await
            .unwrap();
        let new_admission_usage: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&admission_bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let pending_after: Option<String> = redis::cmd("GET")
            .arg(&waiter_keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        let priority_count_after: i64 = redis::cmd("ZCARD")
            .arg(&waiter_keys.priority)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(step_usage.as_deref(), Some("1"));
        assert!(step_record.is_some());
        assert_eq!(stale_function_usage.as_deref(), Some("1"));
        assert!(stale_function_record.is_some());
        assert_eq!(registration_capacity.as_deref(), Some("1"));
        assert_eq!(new_admission_usage, None);
        assert_eq!(pending_after, pending_before);
        assert_eq!(priority_count_after, priority_count_before);

        let recovered_admission = DirectAdmission::new(
            admission.pool.clone(),
            admission.connection.clone(),
            admission.queue_keys.clone(),
        )
        .with_priority_handoff_epoch_for_test(2);
        let recovery_bucket = step_bucket("priority-epoch-recovery", 1);
        let recovery_run = Ulid::from_parts((now - 4) as u64, 89).to_string();
        let recovery_until = now + 30_000;
        let recovery_token = token(recovery_until);
        let recovery_holder = format!("item:{recovery_run}:priority-epoch-recovery");
        let recovery_plan = test_plan(
            &recovery_run,
            "priority-epoch-recovery-job",
            &recovery_holder,
            &recovery_token,
            recovery_until,
            vec![recovery_bucket.clone()],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&recovered_admission, &recovery_plan)
                .await
                .unwrap(),
            AdmissionOutcome::Admitted
        );

        let recovered_owner = crate::direct_fn_concurrency::DirectFnConcurrency::new(
            admission.pool.clone(),
            admission.connection.clone(),
            admission.queue_keys.clone(),
        )
        .with_priority_handoff_epoch_for_test(2);
        assert_eq!(
            recovered_owner
                .release_record_for_test(
                    &stale_function_run,
                    "account-a",
                    "function-a",
                    stale_function_receipt.as_bytes(),
                )
                .await
                .unwrap(),
            crate::direct_fn_concurrency::ReleaseOutcome::Released
        );
    }

    #[tokio::test]
    async fn priority_handoff_fresh_keyspace_isolated_from_legacy_worker_on_old_prefix() {
        // Legacy scripts do not read the epoch key. Isolation here comes from
        // giving opted-in work a fresh prefix that the paused legacy worker
        // cannot address.
        let valkey = TestValkey::start().await;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let old_keys = QueueKeys {
            prefix: "priority-legacy-old-prefix".into(),
        };
        let fresh_keys = QueueKeys {
            prefix: "priority-handoff-fresh-prefix".into(),
        };
        let mut connection = valkey.connection().await.unwrap();
        let fresh_protocol = format!(
            "{{{}}}:direct:admission-handoff:protocol",
            fresh_keys.prefix
        );
        let _: String = redis::cmd("SET")
            .arg(fresh_protocol)
            .arg(priority_handoff_protocol_value_for_test(
                DEFAULT_PRIORITY_HANDOFF_EPOCH,
            ))
            .query_async(&mut connection)
            .await
            .unwrap();
        let legacy = DirectAdmission::new(pool.clone(), connection.clone(), old_keys.clone());
        let fresh = DirectAdmission::new(pool, connection.clone(), fresh_keys.clone())
            .with_priority_handoff_for_test();
        let old_bucket = step_bucket("priority-legacy-shared-item", 1);
        let fresh_bucket = StepBucket {
            usage: old_bucket.usage.clone(),
            digest: old_bucket.digest.clone(),
            limit: old_bucket.limit,
            weight: old_bucket.weight,
        };
        let now = now_ms();
        let old_run = Ulid::from_parts((now - 20) as u64, 87).to_string();
        let old_until = now + 30_000;
        let old_token = token(old_until);
        let old_holder = format!("item:{old_run}:priority-legacy-old-prefix");
        let old_plan = test_plan(
            &old_run,
            "priority-legacy-old-job",
            &old_holder,
            &old_token,
            old_until,
            vec![old_bucket.clone()],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&legacy, &old_plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let fresh_run = Ulid::from_parts((now - 10) as u64, 88).to_string();
        let fresh_until = now + 30_000;
        let fresh_token = token(fresh_until);
        let fresh_holder = format!("item:{fresh_run}:priority-handoff-fresh-prefix");
        let fresh_plan = test_plan(
            &fresh_run,
            "priority-handoff-fresh-job",
            &fresh_holder,
            &fresh_token,
            fresh_until,
            vec![fresh_bucket.clone()],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&fresh, &fresh_plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        assert!(
            legacy
                .release_holder_for_test(&old_holder, &old_token)
                .await
                .unwrap()
        );
        let fresh_usage: Option<String> = redis::cmd("HGET")
            .arg(fresh.state_key())
            .arg(&fresh_bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let old_usage: Option<String> = redis::cmd("HGET")
            .arg(legacy.state_key())
            .arg(&old_bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(fresh_usage.as_deref(), Some("1"));
        assert_eq!(old_usage, None);
        assert_ne!(legacy.state_key(), fresh.state_key());
    }

    #[tokio::test]
    async fn priority_inversion_registered_waiter_release_before_scan() {
        let hold = function_hold();
        let (valkey, admission, owner, queue) = priority_fixture("priority-inversion-main").await;
        let now = now_ms();
        let holder_run = Ulid::from_parts((now - 10) as u64, 1).to_string();
        occupy_function_slot(&owner, &holder_run, &hold).await;

        let high_run = Ulid::from_parts((now - 1_000) as u64, 2).to_string();
        let low_run = Ulid::from_parts((now - 900) as u64, 3).to_string();
        let high_item =
            enqueue_priority_start(&queue, now, "priority-main-high", &high_run, 600).await;
        let low_item = enqueue_priority_start(&queue, now, "priority-main-low", &low_run, 0).await;
        let high_score = high_item.score(now);
        let low_score = low_item.score(now);
        assert!(
            high_score < low_score,
            "high item must have the better queue score"
        );

        let high_claim = lease_priority_start(&queue, &high_item, now).await;
        let (high_first, _high_plan) =
            admit_priority_claim(&admission, &high_claim, hold.clone(), now).await;
        let high_wakeup = match high_first {
            AdmissionOutcome::Limited {
                capacity_wakeup: Some(wakeup),
                ..
            } => wakeup,
            other => panic!("expected high start to register as a capacity waiter: {other:?}"),
        };
        let high_waiting = queue
            .requeue(high_claim.clone(), now + 60_000, now)
            .await
            .unwrap();
        let waiter_keys = admission.waiter_keys(&high_wakeup.usage);
        let mut connection = valkey.connection().await.unwrap();
        let waiter_metadata: Option<String> = redis::cmd("HGET")
            .arg(&waiter_keys.metadata)
            .arg(&high_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let expected_metadata = format!(
            "{}|{}|{}",
            high_run, high_waiting.generation_id, high_wakeup.generation
        );
        assert_eq!(waiter_metadata.as_deref(), Some(expected_metadata.as_str()));

        // The lower priority start is already leased while its admission call
        // is still pending. Release then stops at the injected post-write seam.
        let low_claim = lease_priority_start(&queue, &low_item, now).await;
        assert!(low_claim.lease_id.is_some());
        let release = terminally_release_function_slot(
            &admission,
            &owner,
            "priority-inversion-main",
            &holder_run,
            true,
        )
        .await;
        assert!(matches!(
            &release,
            Err(
                crate::direct_fn_concurrency::DirectFnConcurrencyError::Injected(
                    crate::direct_fn_concurrency::DirectFnConcurrencyFaultPoint::AfterReleaseWrite
                )
            )
        ));
        let generation_after_release: Option<String> = redis::cmd("GET")
            .arg(&waiter_keys.generation)
            .query_async(&mut connection)
            .await
            .unwrap();
        let pending_after_release: Option<String> = redis::cmd("GET")
            .arg(&waiter_keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        let usage_after_release: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&hold.buckets[0].usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let high_ready_score: Option<f64> = redis::cmd("ZSCORE")
            .arg(admission.queue_keys.ready_queue("function-a"))
            .arg(&high_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        trace_priority(
            "after_release_write_before_scan",
            serde_json::json!({
                "holder_run": holder_run,
                "high_run": high_run,
                "high_job": high_waiting.id,
                "high_queue_generation": high_waiting.generation_id,
                "high_capacity_generation": high_wakeup.generation,
                "high_waiter_metadata": waiter_metadata,
                "high_score": high_score,
                "low_run": low_run,
                "low_job": low_claim.id,
                "low_queue_generation": low_claim.generation_id,
                "low_score": low_score,
                "release": format!("{release:?}"),
                "usage_after_release": usage_after_release,
                "generation_after_release": generation_after_release,
                "pending_after_release": pending_after_release,
                "high_ready_score_before_scan": high_ready_score,
                "scan_called_by_release": false,
            }),
        );
        assert_eq!(generation_after_release.as_deref(), Some("1"));
        assert_eq!(pending_after_release.as_deref(), Some("1"));
        assert_eq!(usage_after_release, None);
        assert!(
            high_ready_score.is_some_and(|score| score > now as f64),
            "the fault must leave high delayed until a waiter scan"
        );

        let (low_outcome, low_plan) =
            admit_priority_claim(&admission, &low_claim, hold.clone(), now).await;
        trace_priority(
            "low_admission_triggers_recovery",
            serde_json::json!({
                "run": low_plan.run_id,
                "job": low_plan.job_id,
                "generation": low_plan.generation_id,
                "score": low_plan.queue_score,
                "outcome": format!("{low_outcome:?}"),
            }),
        );

        if matches!(&low_outcome, AdmissionOutcome::Limited { .. }) {
            let _ = queue
                .requeue(low_claim.clone(), now + 60_000, now)
                .await
                .unwrap();
        }
        let high_ready = queue.load(&high_waiting.id).await.unwrap();
        let wake_result = high_ready.at_ms <= now;
        assert!(
            wake_result,
            "the next admission must recover the interrupted release"
        );
        let high_retry_claim = lease_priority_start(&queue, &high_ready, now).await;
        let reservation_raw: Option<String> = redis::cmd("GET")
            .arg(&waiter_keys.reservation)
            .query_async(&mut connection)
            .await
            .unwrap();
        let reservation: serde_json::Value = serde_json::from_str(
            reservation_raw
                .as_deref()
                .expect("high waiter reservation was not written"),
        )
        .unwrap();
        assert_eq!(reservation["job_id"], high_waiting.id);
        assert_eq!(reservation["run_id"], high_run);
        assert_eq!(reservation["queue_generation"], high_waiting.generation_id);
        assert_eq!(reservation["score"], high_score);
        assert_eq!(reservation["capacity_generation"], 1);
        let (high_retry, high_retry_plan) =
            admit_priority_claim(&admission, &high_retry_claim, hold.clone(), now).await;
        trace_priority(
            "post_scan_high_retry",
            serde_json::json!({
                "run": high_retry_plan.run_id,
                "job": high_retry_plan.job_id,
                "generation": high_retry_plan.generation_id,
                "score": high_retry_plan.queue_score,
                "wake_returned": wake_result,
                "outcome": format!("{high_retry:?}"),
            }),
        );

        // Control 1: a higher priority item that is only ready, not registered
        // as a waiter, cannot reserve capacity from the already leased low item.
        let (_control_valkey, control_admission, control_owner, control_queue) =
            priority_fixture("priority-inversion-unregistered").await;
        let control_now = now_ms();
        let control_hold = function_hold();
        let control_holder = Ulid::from_parts((control_now - 10) as u64, 11).to_string();
        occupy_function_slot(&control_owner, &control_holder, &control_hold).await;
        let control_low_run = Ulid::from_parts((control_now - 900) as u64, 12).to_string();
        let control_high_run = Ulid::from_parts((control_now - 1_000) as u64, 13).to_string();
        let control_low = enqueue_priority_start(
            &control_queue,
            control_now,
            "priority-unregistered-low",
            &control_low_run,
            0,
        )
        .await;
        let control_low_claim =
            lease_priority_start(&control_queue, &control_low, control_now).await;
        let control_high = enqueue_priority_start(
            &control_queue,
            control_now,
            "priority-unregistered-high",
            &control_high_run,
            600,
        )
        .await;
        let control_release = terminally_release_function_slot(
            &control_admission,
            &control_owner,
            "priority-inversion-unregistered",
            &control_holder,
            true,
        )
        .await;
        assert!(matches!(
            &control_release,
            Err(
                crate::direct_fn_concurrency::DirectFnConcurrencyError::Injected(
                    crate::direct_fn_concurrency::DirectFnConcurrencyFaultPoint::AfterReleaseWrite
                )
            )
        ));
        let (control_low_outcome, control_low_plan) = admit_priority_claim(
            &control_admission,
            &control_low_claim,
            control_hold.clone(),
            control_now,
        )
        .await;
        let control_waiter_keys = control_admission.waiter_keys(&control_hold.buckets[0].usage);
        let mut control_connection = control_admission.connection.clone();
        let control_waiter_count: i64 = redis::cmd("ZCARD")
            .arg(&control_waiter_keys.waiters)
            .query_async(&mut control_connection)
            .await
            .unwrap();
        let control_high_ready: Option<f64> = redis::cmd("ZSCORE")
            .arg(control_admission.queue_keys.ready_queue("function-a"))
            .arg(&control_high.id)
            .query_async(&mut control_connection)
            .await
            .unwrap();
        trace_priority(
            "ready_but_unregistered_control",
            serde_json::json!({
                "high_run": control_high_run,
                "high_job": control_high.id,
                "high_score": control_high.score(control_now),
                "high_waiter_count": control_waiter_count,
                "high_ready_score": control_high_ready,
                "low_run": control_low_plan.run_id,
                "low_job": control_low_plan.job_id,
                "low_generation": control_low_plan.generation_id,
                "low_score": control_low_plan.queue_score,
                "low_outcome": format!("{control_low_outcome:?}"),
            }),
        );

        // Control 2 reverses the contested order: the normal release scans and
        // wakes registered high before low is leased, so high claims the slot.
        let (_inverse_valkey, inverse_admission, inverse_owner, inverse_queue) =
            priority_fixture("priority-inversion-scan-first").await;
        let inverse_now = now_ms();
        let inverse_hold = function_hold();
        let inverse_holder = Ulid::from_parts((inverse_now - 10) as u64, 21).to_string();
        occupy_function_slot(&inverse_owner, &inverse_holder, &inverse_hold).await;
        let inverse_high_run = Ulid::from_parts((inverse_now - 1_000) as u64, 22).to_string();
        let inverse_low_run = Ulid::from_parts((inverse_now - 900) as u64, 23).to_string();
        let inverse_high = enqueue_priority_start(
            &inverse_queue,
            inverse_now,
            "priority-scan-first-high",
            &inverse_high_run,
            600,
        )
        .await;
        let inverse_low = enqueue_priority_start(
            &inverse_queue,
            inverse_now,
            "priority-scan-first-low",
            &inverse_low_run,
            0,
        )
        .await;
        let inverse_high_claim =
            lease_priority_start(&inverse_queue, &inverse_high, inverse_now).await;
        let (inverse_wait_outcome, _) = admit_priority_claim(
            &inverse_admission,
            &inverse_high_claim,
            inverse_hold.clone(),
            inverse_now,
        )
        .await;
        assert!(matches!(
            inverse_wait_outcome,
            AdmissionOutcome::Limited { .. }
        ));
        let inverse_high_waiting = inverse_queue
            .requeue(inverse_high_claim, inverse_now + 60_000, inverse_now)
            .await
            .unwrap();
        let inverse_release = terminally_release_function_slot(
            &inverse_admission,
            &inverse_owner,
            "priority-inversion-scan-first",
            &inverse_holder,
            false,
        )
        .await;
        assert_eq!(
            inverse_release.unwrap(),
            crate::direct_fn_concurrency::ReleaseOutcome::Released
        );
        let mut inverse_connection = inverse_admission.connection.clone();
        let inverse_ready: Vec<String> = redis::cmd("ZRANGE")
            .arg(inverse_admission.queue_keys.ready_queue("function-a"))
            .arg(0)
            .arg(-1)
            .query_async(&mut inverse_connection)
            .await
            .unwrap();
        assert_eq!(inverse_ready.first(), Some(&inverse_high.id));
        assert!(inverse_ready.contains(&inverse_low.id));
        let inverse_high_ready = inverse_queue.load(&inverse_high_waiting.id).await.unwrap();
        let inverse_high_claim =
            lease_priority_start(&inverse_queue, &inverse_high_ready, inverse_now).await;
        let (inverse_high_outcome, inverse_high_plan) = admit_priority_claim(
            &inverse_admission,
            &inverse_high_claim,
            inverse_hold.clone(),
            inverse_now,
        )
        .await;
        trace_priority(
            "scan_first_control",
            serde_json::json!({
                "high_run": inverse_high_run,
                "high_job": inverse_high.id,
                "high_generation": inverse_high_plan.generation_id,
                "high_score": inverse_high_plan.queue_score,
                "low_run": inverse_low_run,
                "low_job": inverse_low.id,
                "low_score": inverse_low.score(inverse_now),
                "ready_order": inverse_ready,
                "release": "Released; release path completed waiter scan",
                "high_outcome": format!("{inverse_high_outcome:?}"),
            }),
        );

        assert!(
            matches!(low_outcome, AdmissionOutcome::Limited { .. }),
            "registered high-priority waiter must reserve the released slot; low returned {low_outcome:?}"
        );
        assert_eq!(high_retry, AdmissionOutcome::Admitted);
        assert_eq!(control_low_outcome, AdmissionOutcome::Admitted);
        assert_eq!(inverse_high_outcome, AdmissionOutcome::Admitted);
    }

    #[tokio::test]
    async fn priority_handoff_resumes_an_exhausted_scan_on_next_admission() {
        let hold = function_hold();
        let (_valkey, admission, owner, queue) = priority_fixture("priority-page-resume").await;
        let now = now_ms();
        let holder_run = Ulid::from_parts((now - 10) as u64, 61).to_string();
        occupy_function_slot(&owner, &holder_run, &hold).await;
        let high_run = Ulid::from_parts((now - 1_000) as u64, 62).to_string();
        let low_run = Ulid::from_parts((now - 900) as u64, 63).to_string();
        let high = enqueue_priority_start(&queue, now, "priority-pages-high", &high_run, 600).await;
        let low = enqueue_priority_start(&queue, now, "priority-pages-low", &low_run, 0).await;
        let high_claim = lease_priority_start(&queue, &high, now).await;
        let (limited, _) = admit_priority_claim(&admission, &high_claim, hold.clone(), now).await;
        assert!(matches!(limited, AdmissionOutcome::Limited { .. }));
        let high_waiting = queue.requeue(high_claim, now + 60_000, now).await.unwrap();
        let low_claim = lease_priority_start(&queue, &low, now).await;

        let keys = admission.waiter_keys(&hold.buckets[0].usage);
        let stale_count = MAX_HANDOFF_SCAN_PAGES * 31 + 32;
        let mut connection = admission.connection.clone();
        let mut waiter_add = redis::cmd("ZADD");
        waiter_add.arg(&keys.waiters);
        let mut priority_add = redis::cmd("ZADD");
        priority_add.arg(&keys.priority);
        for index in 0..stale_count {
            let stale_job = format!("priority-page-stale-{index:04}");
            waiter_add.arg(now + 60_000).arg(&stale_job);
            priority_add
                .arg(high.score(now) - 100_000 + index as i64)
                .arg(stale_job);
        }
        let _: i64 = waiter_add.query_async(&mut connection).await.unwrap();
        let _: i64 = priority_add.query_async(&mut connection).await.unwrap();

        assert_eq!(
            terminally_release_function_slot(
                &admission,
                &owner,
                "priority-page-resume",
                &holder_run,
                false,
            )
            .await
            .unwrap(),
            crate::direct_fn_concurrency::ReleaseOutcome::Released
        );
        let pending_after_bounded_release: Option<String> = redis::cmd("GET")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        let cursor_after_bounded_release: Option<String> = redis::cmd("GET")
            .arg(&keys.cursor)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_bounded_release.as_deref(), Some("1"));
        assert_eq!(cursor_after_bounded_release.as_deref(), Some("1|0"));
        let stale_left_after_release: i64 = redis::cmd("ZCARD")
            .arg(&keys.priority)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(stale_left_after_release, 33);

        let (low_outcome, _) =
            admit_priority_claim(&admission, &low_claim, hold.clone(), now).await;
        assert!(
            matches!(low_outcome, AdmissionOutcome::Limited { .. }),
            "admission must resume the persisted page cursor and reserve for high"
        );
        let high_ready = queue.load(&high_waiting.id).await.unwrap();
        assert!(high_ready.at_ms <= now);
        let high_retry_claim = lease_priority_start(&queue, &high_ready, now).await;
        let (high_retry, _) = admit_priority_claim(&admission, &high_retry_claim, hold, now).await;
        assert_eq!(high_retry, AdmissionOutcome::Admitted);
    }

    #[tokio::test]
    async fn priority_handoff_preserves_waiter_before_retry_settles() {
        let hold = function_hold();
        let (_valkey, admission, owner, queue) = priority_fixture("priority-pre-settle").await;
        let now = now_ms();
        let holder_run = Ulid::from_parts((now - 10) as u64, 51).to_string();
        occupy_function_slot(&owner, &holder_run, &hold).await;
        let high_run = Ulid::from_parts((now - 1_000) as u64, 52).to_string();
        let low_run = Ulid::from_parts((now - 900) as u64, 53).to_string();
        let high = enqueue_priority_start(&queue, now, "priority-pre-high", &high_run, 600).await;
        let low = enqueue_priority_start(&queue, now, "priority-pre-low", &low_run, 0).await;
        let high_claim = lease_priority_start(&queue, &high, now).await;
        let (limited, plan) =
            admit_priority_claim(&admission, &high_claim, hold.clone(), now).await;
        let wakeup = match limited {
            AdmissionOutcome::Limited {
                capacity_wakeup: Some(wakeup),
                ..
            } => wakeup,
            other => panic!("expected a registered high waiter, got {other:?}"),
        };
        let low_claim = lease_priority_start(&queue, &low, now).await;
        let release = terminally_release_function_slot(
            &admission,
            &owner,
            "priority-pre-settle",
            &holder_run,
            true,
        )
        .await;
        assert!(matches!(
            release,
            Err(
                crate::direct_fn_concurrency::DirectFnConcurrencyError::Injected(
                    crate::direct_fn_concurrency::DirectFnConcurrencyFaultPoint::AfterReleaseWrite
                )
            )
        ));

        let keys = admission.waiter_keys(&wakeup.usage);
        assert!(
            !admission
                .wake_waiters_for_usage(&wakeup.usage)
                .await
                .unwrap(),
            "a pre-settle reservation must not wake a still-leased queue row"
        );
        let row_while_leased = queue.load(&high_claim.id).await.unwrap();
        assert_eq!(row_while_leased.generation_id, high_claim.generation_id);
        assert!(row_while_leased.lease_id.is_some());
        let mut connection = admission.connection.clone();
        let reservation_raw: String = redis::cmd("GET")
            .arg(&keys.reservation)
            .query_async(&mut connection)
            .await
            .unwrap();
        let reservation: serde_json::Value = serde_json::from_str(&reservation_raw).unwrap();
        assert_eq!(reservation["job_id"], high_claim.id);
        assert_eq!(reservation["run_id"], high_run);
        assert_eq!(
            reservation["queue_generation"],
            high_claim.generation_id + 1
        );

        let (low_outcome, _) =
            admit_priority_claim(&admission, &low_claim, hold.clone(), now).await;
        assert!(
            matches!(low_outcome, AdmissionOutcome::Limited { .. }),
            "the lower-priority lease must remain blocked by the preserved waiter"
        );
        let still_reserved: Option<String> = redis::cmd("GET")
            .arg(&keys.reservation)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(still_reserved.as_deref(), Some(reservation_raw.as_str()));

        let high_waiting = queue.requeue(high_claim, now + 60_000, now).await.unwrap();
        assert_eq!(high_waiting.generation_id, plan.generation_id + 1);
        assert!(
            admission
                .wake_settled_retry(&high_waiting, &wakeup)
                .await
                .unwrap()
        );
        let high_ready = queue.load(&high_waiting.id).await.unwrap();
        assert!(high_ready.at_ms <= now);
        let high_retry_claim = lease_priority_start(&queue, &high_ready, now).await;
        let (high_retry, _) = admit_priority_claim(&admission, &high_retry_claim, hold, now).await;
        assert_eq!(high_retry, AdmissionOutcome::Admitted);
    }

    #[tokio::test]
    async fn priority_reservation_binds_full_multi_bucket_plan_and_clears_changes() {
        let (_valkey, admission, _owner, queue) =
            priority_fixture("priority-multi-requirements").await;
        let now = now_ms();
        let step_a = step_bucket("priority-multi-step-a", 1);
        let step_b = step_bucket("priority-multi-step-b", 1);
        let mut function_requirements = function_hold();
        function_requirements.buckets.push(FunctionBucket {
            usage: "usage:account-a:fn:function-a:priority-extra".into(),
            capacity: "cap:account-a:fn:function-a:priority-extra".into(),
            limit: 1,
            weight: 1,
        });
        let mut connection = admission.connection.clone();
        for bucket in &function_requirements.buckets {
            let _: i64 = redis::cmd("HSET")
                .arg(admission.state_key())
                .arg(&bucket.capacity)
                .arg(bucket.limit)
                .query_async(&mut connection)
                .await
                .unwrap();
        }

        let holder_run = Ulid::from_parts((now - 10) as u64, 71).to_string();
        let holder_until = now + 30_000;
        let holder_token = token(holder_until);
        let holder_field = format!("item:{holder_run}:priority-multi-holder");
        let holder_plan = test_plan(
            &holder_run,
            "priority-multi-holder",
            &holder_field,
            &holder_token,
            holder_until,
            vec![step_a.clone()],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&admission, &holder_plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let high_run = Ulid::from_parts((now - 1_000) as u64, 72).to_string();
        let high = enqueue_priority_start(&queue, now, "priority-multi-high", &high_run, 600).await;
        let high_claim = lease_priority_start(&queue, &high, now).await;
        let mut high_plan =
            priority_admission_plan(&high_claim, function_requirements.clone(), now);
        high_plan.buckets = vec![step_a.clone(), step_b.clone()];
        let limited = admission.execute_plan(&high_plan).await.unwrap();
        assert!(matches!(limited, AdmissionOutcome::Limited { .. }));
        let high_waiting = queue.requeue(high_claim, now + 60_000, now).await.unwrap();
        assert!(
            admission
                .release_holder_for_test(&holder_field, &holder_token)
                .await
                .unwrap()
        );
        let high_ready = queue.load(&high_waiting.id).await.unwrap();
        assert!(high_ready.at_ms <= now);
        let high_retry_claim = lease_priority_start(&queue, &high_ready, now).await;

        let mut gate_usages = vec![step_a.usage.clone(), step_b.usage.clone()];
        gate_usages.extend(
            function_requirements
                .buckets
                .iter()
                .map(|bucket| bucket.usage.clone()),
        );
        let mut expected_requirements = None;
        for usage in &gate_usages {
            let keys = admission.waiter_keys(usage);
            let raw: String = redis::cmd("GET")
                .arg(&keys.reservation)
                .query_async(&mut connection)
                .await
                .unwrap();
            let reservation: serde_json::Value = serde_json::from_str(&raw).unwrap();
            let requirements = reservation["requirements"].as_array().unwrap();
            assert_eq!(requirements.len(), 4);
            assert_eq!(reservation["job_id"], high_waiting.id);
            assert_eq!(reservation["run_id"], high_run);
            assert_eq!(reservation["queue_generation"], high_waiting.generation_id);
            if let Some(expected) = &expected_requirements {
                assert_eq!(&reservation["requirements"], expected);
            } else {
                expected_requirements = Some(reservation["requirements"].clone());
            }
        }
        let expected_requirements = expected_requirements.unwrap();
        for bucket in [&step_a, &step_b] {
            let requirement = expected_requirements
                .as_array()
                .unwrap()
                .iter()
                .find(|requirement| requirement["usage"] == bucket.usage)
                .unwrap();
            assert_eq!(requirement["limit"], bucket.limit);
            assert_eq!(requirement["weight"], bucket.weight);
            assert_eq!(requirement["capacity"], "");
        }
        for bucket in &function_requirements.buckets {
            let requirement = expected_requirements
                .as_array()
                .unwrap()
                .iter()
                .find(|requirement| requirement["usage"] == bucket.usage)
                .unwrap();
            assert_eq!(requirement["limit"], bucket.limit);
            assert_eq!(requirement["weight"], bucket.weight);
            assert_eq!(requirement["capacity"], bucket.capacity);
        }

        let changed_a = step_bucket("priority-multi-step-a", 2);
        let changed_c = step_bucket("priority-multi-step-c", 1);
        let mut changed_plan =
            priority_admission_plan(&high_retry_claim, function_requirements, now);
        changed_plan.buckets = vec![changed_a, changed_c];
        assert_eq!(
            admission.execute_plan(&changed_plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );
        for usage in gate_usages {
            let keys = admission.waiter_keys(&usage);
            let pending: Option<String> = redis::cmd("GET")
                .arg(&keys.pending)
                .query_async(&mut connection)
                .await
                .unwrap();
            let reservation: Option<String> = redis::cmd("GET")
                .arg(&keys.reservation)
                .query_async(&mut connection)
                .await
                .unwrap();
            assert_eq!(pending, None, "old pending gate remained for {usage}");
            assert_eq!(reservation, None, "old reservation remained for {usage}");
        }
        let manifest: Option<String> = redis::cmd("GET")
            .arg(admission.handoff_manifest_key(&high_retry_claim.id))
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(manifest, None);
    }

    #[tokio::test]
    async fn priority_handoff_reserves_step_capacity_for_registered_waiter() {
        let (_valkey, admission, _owner, queue) = priority_fixture("priority-step-handoff").await;
        let now = now_ms();
        let bucket = step_bucket("priority-step-handoff-key", 1);
        let holder_run = Ulid::from_parts((now - 10) as u64, 31).to_string();
        let holder_until = now + 30_000;
        let holder_token = token(holder_until);
        let holder_field = format!("item:{holder_run}:priority-step-holder");
        let holder_plan = test_plan(
            &holder_run,
            "priority-step-holder",
            &holder_field,
            &holder_token,
            holder_until,
            vec![bucket.clone()],
            None,
            None,
            true,
        );
        assert_eq!(
            execute_test_plan(&admission, &holder_plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let high_run = Ulid::from_parts((now - 1_000) as u64, 32).to_string();
        let low_run = Ulid::from_parts((now - 900) as u64, 33).to_string();
        let high = enqueue_priority_start(&queue, now, "priority-step-high", &high_run, 600).await;
        let low = enqueue_priority_start(&queue, now, "priority-step-low", &low_run, 0).await;
        let high_claim = lease_priority_start(&queue, &high, now).await;
        let (high_first, _) =
            admit_priority_step_claim(&admission, &high_claim, bucket.clone(), now).await;
        assert!(matches!(high_first, AdmissionOutcome::Limited { .. }));
        let high_waiting = queue.requeue(high_claim, now + 60_000, now).await.unwrap();
        let low_claim = lease_priority_start(&queue, &low, now).await;

        assert!(
            admission
                .release_holder_for_test(&holder_field, &holder_token)
                .await
                .unwrap()
        );
        let high_ready = queue.load(&high_waiting.id).await.unwrap();
        assert!(high_ready.at_ms <= now);
        let high_retry_claim = lease_priority_start(&queue, &high_ready, now).await;
        let (low_outcome, _) =
            admit_priority_step_claim(&admission, &low_claim, bucket.clone(), now).await;
        let (high_retry, _) =
            admit_priority_step_claim(&admission, &high_retry_claim, bucket, now).await;

        assert!(matches!(low_outcome, AdmissionOutcome::Limited { .. }));
        assert_eq!(high_retry, AdmissionOutcome::Admitted);
    }

    #[tokio::test]
    async fn stale_priority_reservation_does_not_starve_next_admission() {
        let (_valkey, admission, owner, queue) =
            priority_fixture("priority-stale-reservation").await;
        let now = now_ms();
        let hold = function_hold();
        let holder_run = Ulid::from_parts((now - 10) as u64, 41).to_string();
        occupy_function_slot(&owner, &holder_run, &hold).await;
        let high_run = Ulid::from_parts((now - 1_000) as u64, 42).to_string();
        let low_run = Ulid::from_parts((now - 900) as u64, 43).to_string();
        let high = enqueue_priority_start(&queue, now, "priority-stale-high", &high_run, 600).await;
        let low = enqueue_priority_start(&queue, now, "priority-stale-low", &low_run, 0).await;

        let high_claim = lease_priority_start(&queue, &high, now).await;
        let (high_first, _) =
            admit_priority_claim(&admission, &high_claim, hold.clone(), now).await;
        assert!(matches!(high_first, AdmissionOutcome::Limited { .. }));
        let high_waiting = queue.requeue(high_claim, now + 60_000, now).await.unwrap();
        let low_claim = lease_priority_start(&queue, &low, now).await;
        let release = terminally_release_function_slot(
            &admission,
            &owner,
            "priority-stale-reservation",
            &holder_run,
            true,
        )
        .await;
        assert!(matches!(
            release,
            Err(
                crate::direct_fn_concurrency::DirectFnConcurrencyError::Injected(
                    crate::direct_fn_concurrency::DirectFnConcurrencyFaultPoint::AfterReleaseWrite
                )
            )
        ));
        let (low_first, _) = admit_priority_claim(&admission, &low_claim, hold.clone(), now).await;
        assert!(matches!(low_first, AdmissionOutcome::Limited { .. }));
        let low_waiting = queue.requeue(low_claim, now, now).await.unwrap();

        let waiter_keys = admission.waiter_keys(&hold.buckets[0].usage);
        let mut connection = admission.connection.clone();
        for index in 0..35 {
            let stale_job = format!("stale-priority-{index:02}");
            let _: () = redis::cmd("ZADD")
                .arg(&waiter_keys.waiters)
                .arg(now + 60_000)
                .arg(&stale_job)
                .query_async(&mut connection)
                .await
                .unwrap();
            let _: () = redis::cmd("ZADD")
                .arg(&waiter_keys.priority)
                .arg(high.score(now) - 1_000 + i64::from(index))
                .arg(&stale_job)
                .query_async(&mut connection)
                .await
                .unwrap();
        }
        assert!(
            admission
                .wake_waiters_for_usage(&hold.buckets[0].usage)
                .await
                .unwrap()
        );
        let raw: String = redis::cmd("HGET")
            .arg(admission.queue_keys.queue_item())
            .arg(&high_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let mut stale_queue_row: serde_json::Value = serde_json::from_str(&raw).unwrap();
        stale_queue_row["genID"] = serde_json::json!(high_waiting.generation_id + 1);
        let _: () = redis::cmd("HSET")
            .arg(admission.queue_keys.queue_item())
            .arg(&high_waiting.id)
            .arg(stale_queue_row.to_string())
            .query_async(&mut connection)
            .await
            .unwrap();

        assert!(
            admission
                .wake_waiters_for_usage(&hold.buckets[0].usage)
                .await
                .unwrap(),
            "the stale high waiter must be discarded so the valid low waiter can proceed"
        );
        let reservation_raw: Option<String> = redis::cmd("GET")
            .arg(&waiter_keys.reservation)
            .query_async(&mut connection)
            .await
            .unwrap();
        let reservation: serde_json::Value = serde_json::from_str(
            reservation_raw
                .as_deref()
                .expect("valid low waiter reservation was not written"),
        )
        .unwrap();
        assert_eq!(reservation["job_id"], low_waiting.id);
        let high_metadata: Option<String> = redis::cmd("HGET")
            .arg(&waiter_keys.metadata)
            .arg(&high_waiting.id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(high_metadata, None);
        let low_ready = queue.load(&low_waiting.id).await.unwrap();
        let low_retry_claim = lease_priority_start(&queue, &low_ready, now).await;
        let (low_retry, _) = admit_priority_claim(&admission, &low_retry_claim, hold, now).await;
        assert_eq!(low_retry, AdmissionOutcome::Admitted);
    }

    #[tokio::test]
    async fn identical_function_and_workspace_keys_are_isolated_by_account() {
        use native_step_state::{queue_item::Item, run_state::Identifier};

        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let constraints = ScheduleConstraintsV1 {
            buckets: vec![ScheduleConcurrencyV1 {
                key: "f:same-function:customer".into(),
                hash: "same-expression".into(),
                limit: 1,
            }],
            throttle: None,
        };
        let mut first = Item {
            kind: KIND_EDGE.into(),
            env_id: "same-workspace".into(),
            identifier: Identifier {
                function_id: "same-function".into(),
                account_id: "account-one".into(),
                ..Identifier::default()
            },
            ..Item::default()
        };
        let first_bucket = step_buckets(&first, Some(&constraints)).unwrap();
        first.identifier.account_id = "account-two".into();
        let second_bucket = step_buckets(&first, Some(&constraints)).unwrap();
        assert_ne!(first_bucket[0].digest, second_bucket[0].digest);
        assert_ne!(
            admission.throttle_key("account-one", "same-throttle"),
            admission.throttle_key("account-two", "same-throttle")
        );

        let throttle = Some(ThrottleInput {
            key: "same-throttle".into(),
            limit: 1,
            burst: 0,
            period_ms: 60_000,
        });
        let until = now_ms() + 30_000;
        let mut first_plan = test_plan(
            "01JTEST00000000000000000007",
            "job-account-one",
            "item:account-one",
            &token(until),
            until,
            first_bucket,
            None,
            throttle.clone(),
            true,
        );
        first_plan.account_id = "account-one".into();
        first_plan.function_id = "same-function".into();
        first_plan.env_id = "same-workspace".into();
        first_plan.app_id = "app-one".into();
        first_plan.event_id = "01JTEST00000000000000000017".into();

        let mut second_plan = test_plan(
            "01JTEST00000000000000000008",
            "job-account-two",
            "item:account-two",
            &token(until),
            until,
            second_bucket,
            None,
            throttle,
            true,
        );
        second_plan.account_id = "account-two".into();
        second_plan.function_id = "same-function".into();
        second_plan.env_id = "same-workspace".into();
        second_plan.app_id = "app-two".into();
        second_plan.event_id = "01JTEST00000000000000000018".into();

        assert_eq!(
            execute_test_plan(&admission, &first_plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );
        assert_eq!(
            execute_test_plan(&admission, &second_plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );
        let mut connection = valkey.connection().await.unwrap();
        for plan in [&first_plan, &second_plan] {
            let usage = &plan.buckets[0].usage;
            let used: Option<String> = redis::cmd("HGET")
                .arg(admission.state_key())
                .arg(usage)
                .query_async(&mut connection)
                .await
                .unwrap();
            assert_eq!(used.as_deref(), Some("1"));
            let throttle_key = admission.throttle_key(&plan.account_id, "same-throttle");
            let tat: Option<String> = redis::cmd("GET")
                .arg(throttle_key)
                .query_async(&mut connection)
                .await
                .unwrap();
            assert!(tat.is_some());
        }
    }

    #[test]
    fn function_scoped_step_limit_without_key_is_admitted_by_shape() {
        use native_step_state::{queue_item::Item, run_state::Identifier};

        let item = Item {
            kind: KIND_EDGE.into(),
            identifier: Identifier {
                function_id: "function-a".into(),
                account_id: "account-a".into(),
                ..Identifier::default()
            },
            ..Item::default()
        };
        let constraints = ScheduleConstraintsV1 {
            buckets: vec![ScheduleConcurrencyV1 {
                key: "p:function-a".into(),
                hash: String::new(),
                limit: 1,
            }],
            throttle: None,
        };
        let buckets = step_buckets(&item, Some(&constraints)).unwrap();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].weight, 1);
    }

    #[test]
    fn manual_semaphore_metadata_must_match_the_direct_function_hold() {
        use native_step_state::{
            queue_item::Item,
            run_state::{Identifier, Semaphore},
        };

        let semaphore = Semaphore {
            id: "fn:function-a".into(),
            evaluated_key_hash: String::new(),
            weight: 1,
            release: 1,
        };
        let item = Item {
            kind: KIND_START.into(),
            identifier: Identifier {
                function_id: "function-a".into(),
                account_id: "account-a".into(),
                semaphores: vec![semaphore.clone()],
                ..Identifier::default()
            },
            semaphores: vec![semaphore],
            ..Item::default()
        };
        let hold = function_hold();
        assert!(validate_function_semaphores(&item, Some(&hold)).is_ok());
        assert!(matches!(
            validate_function_semaphores(&item, None),
            Err(AdmissionError::Invalid(
                "start item has an unhandled manual semaphore"
            ))
        ));

        let mut mismatched = hold;
        mismatched.buckets[0].usage = "usage:account-a:fn:other-function:".into();
        assert!(matches!(
            validate_function_semaphores(&item, Some(&mismatched)),
            Err(AdmissionError::Invalid(
                "manual semaphore is not represented by the function hold"
            ))
        ));
    }

    async fn set_capacity(connection: &mut redis::aio::MultiplexedConnection, hold: &FunctionHold) {
        let bucket = &hold.buckets[0];
        let _: () = redis::cmd("HSET")
            .arg("{admission-test}:direct:fn-concurrency")
            .arg(&bucket.capacity)
            .arg(bucket.limit)
            .query_async(connection)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn joint_limit_does_not_consume_fn_hold_or_throttle() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let hold = function_hold();
        let bucket = step_bucket("f:function-a:step-customer", 1);
        let mut connection = valkey.connection().await.unwrap();
        set_capacity(&mut connection, &hold).await;
        let bucket_key = admission.step_key(&bucket.digest);
        let _: () = redis::cmd("ZADD")
            .arg(&bucket_key)
            .arg(now_ms() + 10_000)
            .arg("other-holder|1")
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .arg(1)
            .query_async(&mut connection)
            .await
            .unwrap();

        let plan = test_plan(
            "01JTEST00000000000000000000",
            "job-a",
            "item:a",
            &token(now_ms() + 30_000),
            now_ms() + 30_000,
            vec![bucket.clone()],
            Some(hold.clone()),
            Some(ThrottleInput {
                key: "throttle-a".into(),
                limit: 1,
                burst: 0,
                period_ms: 10_000,
            }),
            true,
        );
        let mut capacity_connection = valkey.connection().await.unwrap();
        set_capacity(&mut capacity_connection, &hold).await;
        assert!(matches!(
            execute_test_plan(&admission, &plan).await.unwrap(),
            AdmissionOutcome::Limited {
                retry_at_ms: None,
                capacity_wakeup: Some(_),
            }
        ));
        let usage: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&hold.buckets[0].usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let run: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg("run:01JTEST00000000000000000000")
            .query_async(&mut connection)
            .await
            .unwrap();
        let throttle: Option<String> = redis::cmd("GET")
            .arg(admission.throttle_key("account-a", "throttle-a"))
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(usage, None);
        assert_eq!(run, None);
        assert_eq!(throttle, None);
    }

    #[tokio::test]
    async fn lua_rejects_replaced_queue_lease_before_writing_any_capacity() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let until = now_ms() + 30_000;
        let hold = function_hold();
        let bucket = step_bucket("f:function-a:atomic-fence", 1);
        let plan = test_plan(
            "01JTEST00000000000000000019",
            "job-atomic-fence",
            "item:atomic-fence",
            &token(until),
            until,
            vec![bucket.clone()],
            Some(hold.clone()),
            Some(ThrottleInput {
                key: "atomic-fence-throttle".into(),
                limit: 1,
                burst: 0,
                period_ms: 60_000,
            }),
            true,
        );
        seed_test_queue_claim(&admission, &plan).await.unwrap();
        let replacement = serde_json::json!({
            "id": plan.job_id,
            "leaseID": token(until + 1_000),
            "genID": plan.generation_id + 1,
            "wfID": plan.function_id,
            "wsID": plan.env_id,
            "data": {
                "kind": plan.kind,
                "wsID": plan.env_id,
                "identifier": {
                    "runID": plan.run_id,
                    "aID": plan.account_id,
                    "wID": plan.function_id,
                    "wsID": plan.env_id,
                    "appID": plan.app_id,
                    "wv": plan.function_version,
                    "evtID": plan.event_id,
                }
            }
        });
        let mut connection = valkey.connection().await.unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.queue_keys.queue_item())
            .arg(&plan.job_id)
            .arg(replacement.to_string())
            .query_async(&mut connection)
            .await
            .unwrap();

        assert!(matches!(
            admission.execute_plan(&plan).await,
            Err(AdmissionError::Script(
                "queue claim changed before atomic admission"
            ))
        ));
        let held: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&hold.buckets[0].usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let step_used: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        let throttle: Option<String> = redis::cmd("GET")
            .arg(admission.throttle_key(&plan.account_id, "atomic-fence-throttle"))
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(held, None);
        assert_eq!(step_used, None);
        assert_eq!(throttle, None);
    }

    #[tokio::test]
    async fn same_lease_replay_is_idempotent_for_all_constraint_writes() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let until = now_ms() + 30_000;
        let bucket = step_bucket("f:function-a:replay", 1);
        let hold = function_hold();
        let plan = test_plan(
            "01JTEST00000000000000000025",
            "job-replay",
            "item:replay",
            &token(until),
            until,
            vec![bucket.clone()],
            Some(hold.clone()),
            Some(ThrottleInput {
                key: "replay-throttle".into(),
                limit: 1,
                burst: 0,
                period_ms: 60_000,
            }),
            true,
        );
        let mut capacity_connection = valkey.connection().await.unwrap();
        set_capacity(&mut capacity_connection, &hold).await;
        assert_eq!(
            execute_test_plan(&admission, &plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );
        let throttle_key = admission.throttle_key(&plan.account_id, "replay-throttle");
        let mut connection = valkey.connection().await.unwrap();
        let tat_before: String = redis::cmd("GET")
            .arg(&throttle_key)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(
            execute_test_plan(&admission, &plan).await.unwrap(),
            AdmissionOutcome::AlreadyHeld
        );
        let tat_after: String = redis::cmd("GET")
            .arg(&throttle_key)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(tat_after, tat_before);
        for usage_key in [&hold.buckets[0].usage, &bucket.usage] {
            let used: Option<String> = redis::cmd("HGET")
                .arg(admission.state_key())
                .arg(usage_key)
                .query_async(&mut connection)
                .await
                .unwrap();
            assert_eq!(used.as_deref(), Some("1"));
        }
    }

    #[tokio::test]
    async fn go_gcra_throttle_retries_without_consuming_twice_on_start_replay() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let mut connection = valkey.connection().await.unwrap();
        let until = now_ms() + 30_000;
        let throttle = Some(ThrottleInput {
            key: "same-key".into(),
            limit: 1,
            burst: 0,
            period_ms: 10_000,
        });
        let first = test_plan(
            "01JTEST00000000000000000001",
            "job-1",
            "item:1",
            &token(until),
            until,
            vec![],
            None,
            throttle.clone(),
            true,
        );
        assert_eq!(
            execute_test_plan(&admission, &first).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let second = test_plan(
            "01JTEST00000000000000000002",
            "job-2",
            "item:2",
            &token(until),
            until,
            vec![],
            None,
            throttle,
            true,
        );
        let AdmissionOutcome::Limited {
            retry_at_ms: Some(retry_at),
            capacity_wakeup: None,
        } = execute_test_plan(&admission, &second).await.unwrap()
        else {
            panic!("second start should be throttle limited");
        };
        assert!(retry_at > now_ms());

        let retry = test_plan(
            &first.run_id,
            &first.job_id,
            &first.holder,
            &token(until + 1_000),
            until + 1_000,
            vec![],
            None,
            first.throttle.clone(),
            true,
        );
        assert_eq!(
            execute_test_plan(&admission, &retry).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let marker_field = format!("start:{}", first.run_id);
        let marker: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&marker_field)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(marker.as_deref(), Some("account-a|function-a"));

        let terminal_key = admission.terminal_receipts_key();
        let terminal_bytes = b"sealed-terminal-bytes";
        let _: () = redis::cmd("HSET")
            .arg(&terminal_key)
            .arg(&first.run_id)
            .arg(terminal_bytes)
            .query_async(&mut connection)
            .await
            .unwrap();
        let release = Script::new(include_str!("direct_fn_concurrency_release.lua"));
        let stale: String = release
            .key(admission.state_key())
            .key(&terminal_key)
            .arg(format!("run:{}", first.run_id))
            .arg(&first.run_id)
            .arg(&first.account_id)
            .arg(&first.function_id)
            .arg(b"wrong-terminal-bytes")
            .invoke_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(stale, "TERMINAL_RECEIPT_MISMATCH");
        let marker: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&marker_field)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(marker.as_deref(), Some("account-a|function-a"));

        let released: String = release
            .key(admission.state_key())
            .key(&terminal_key)
            .arg(format!("run:{}", first.run_id))
            .arg(&first.run_id)
            .arg(&first.account_id)
            .arg(&first.function_id)
            .arg(terminal_bytes)
            .invoke_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(released, "ALREADY_RELEASED");
        let marker: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&marker_field)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(marker, None);
    }

    #[tokio::test]
    async fn go_gcra_limit_and_burst_match_the_configured_window() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let until = now_ms() + 30_000;
        let make_plan = |run_id: &str, job_id: &str, key: &str, burst| {
            test_plan(
                run_id,
                job_id,
                &format!("item:{job_id}"),
                &token(until),
                until,
                vec![],
                None,
                Some(ThrottleInput {
                    key: key.into(),
                    limit: 2,
                    burst,
                    period_ms: 10_000,
                }),
                true,
            )
        };

        let no_burst = "limit-two-no-burst";
        assert_eq!(
            execute_test_plan(
                &admission,
                &make_plan("01JTEST00000000000000000020", "job-20", no_burst, 0),
            )
            .await
            .unwrap(),
            AdmissionOutcome::Admitted
        );
        let limited_at_ms = now_ms();
        let no_burst_second = execute_test_plan(
            &admission,
            &make_plan("01JTEST00000000000000000021", "job-21", no_burst, 0),
        )
        .await
        .unwrap();
        let AdmissionOutcome::Limited {
            retry_at_ms: Some(retry_at),
            capacity_wakeup: None,
        } = no_burst_second
        else {
            panic!("a second request at the same time must exceed limit=2, burst=0");
        };
        assert!((limited_at_ms + 4_000..=limited_at_ms + 6_000).contains(&retry_at));

        let with_burst = "limit-two-one-burst";
        for (run_id, job_id) in [
            ("01JTEST00000000000000000022", "job-22"),
            ("01JTEST00000000000000000023", "job-23"),
        ] {
            assert_eq!(
                execute_test_plan(&admission, &make_plan(run_id, job_id, with_burst, 1))
                    .await
                    .unwrap(),
                AdmissionOutcome::Admitted
            );
        }
        assert!(matches!(
            execute_test_plan(
                &admission,
                &make_plan("01JTEST00000000000000000024", "job-24", with_burst, 1)
            )
            .await
            .unwrap(),
            AdmissionOutcome::Limited {
                retry_at_ms: Some(_),
                capacity_wakeup: None,
            }
        ));
    }

    #[tokio::test]
    async fn unconstrained_start_does_not_create_a_per_run_marker() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let mut connection = valkey.connection().await.unwrap();
        let until = now_ms() + 30_000;
        let plan = test_plan(
            "01JTEST00000000000000000003",
            "job-unconstrained",
            "item:unconstrained",
            &token(until),
            until,
            vec![],
            None,
            None,
            true,
        );
        assert_eq!(
            execute_test_plan(&admission, &plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );
        let marker: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(format!("start:{}", plan.run_id))
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(marker, None);
    }

    #[tokio::test]
    async fn lease_renewal_and_release_are_fenced_by_holder_token() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let bucket = step_bucket("f:function-a:step-customer", 1);
        let deadline = now_ms() + 5_000;
        let old_token = token(deadline);
        let plan = test_plan(
            "01JTEST00000000000000000003",
            "job-3",
            "item:3",
            &old_token,
            deadline,
            vec![bucket.clone()],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&admission, &plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let mut connection = valkey.connection().await.unwrap();
        let old_raw: String = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg(&plan.holder)
            .query_async(&mut connection)
            .await
            .unwrap();
        let old_record: StepLeaseRecord = serde_json::from_str(&old_raw).unwrap();
        let new_deadline = deadline + 5_000;
        let new_token = token(new_deadline);
        let mut new_record = old_record.clone();
        new_record.lease_id = new_token.clone();
        new_record.lease_until_ms = new_deadline;
        let updated_raw = serde_json::to_string(&new_record).unwrap();
        let result: String = RENEW
            .key(admission.holds_key())
            .key(admission.step_key(&bucket.digest))
            .arg(&plan.holder)
            .arg(&old_raw)
            .arg(&updated_raw)
            .arg(new_deadline)
            .invoke_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(result, "RENEWED");

        let stale_release: String = RELEASE
            .key(admission.state_key())
            .key(admission.holds_key())
            .key(admission.step_key(&bucket.digest))
            .key(admission.waiter_keys(&bucket.usage).generation)
            .arg(&plan.holder)
            .arg(&updated_raw)
            .arg(&old_token)
            .invoke_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(stale_release, "STALE");
        let used: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(used.as_deref(), Some("1"));

        let released: String = RELEASE
            .key(admission.state_key())
            .key(admission.holds_key())
            .key(admission.step_key(&bucket.digest))
            .key(admission.waiter_keys(&bucket.usage).generation)
            .arg(&plan.holder)
            .arg(&updated_raw)
            .arg(&new_token)
            .invoke_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(released, "RELEASED");
        let next_deadline = now_ms() + 20_000;
        let next = test_plan(
            "01JTEST00000000000000000004",
            "job-4",
            "item:4",
            &token(next_deadline),
            next_deadline,
            vec![bucket],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&admission, &next).await.unwrap(),
            AdmissionOutcome::Admitted
        );
    }

    #[tokio::test]
    async fn waiter_scan_failure_after_step_release_keeps_callback_successful() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let until = now_ms() + 30_000;
        let plan = test_plan(
            "01JTEST00000000000000000005",
            "job-release-wake-failure",
            "item:release-wake-failure",
            &token(until),
            until,
            vec![step_bucket("f:function-a:release-wake-failure", 1)],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&admission, &plan).await.unwrap(),
            AdmissionOutcome::Admitted
        );

        let bucket = &plan.buckets[0];
        let keys = admission.waiter_keys(&bucket.usage);
        let mut connection = valkey.connection().await.unwrap();
        let _: () = redis::cmd("SET")
            .arg(&keys.waiters)
            .arg("injected-wrong-type")
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&keys.generation)
            .arg(0)
            .query_async(&mut connection)
            .await
            .unwrap();

        assert!(
            admission
                .release_holder_for_test(&plan.holder, &plan.lease_id)
                .await
                .unwrap()
        );
        let used: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&bucket.usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(used, None);
        let generation: Option<String> = redis::cmd("GET")
            .arg(&keys.generation)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(generation.as_deref(), Some("1"));
    }

    #[tokio::test]
    async fn terminal_receipt_prevents_stale_reacquisition() {
        let valkey = TestValkey::start().await;
        let admission = admission(&valkey).await;
        let mut connection = valkey.connection().await.unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.terminal_receipts_key())
            .arg("01JTEST00000000000000000005")
            .arg("terminal")
            .query_async(&mut connection)
            .await
            .unwrap();
        let deadline = now_ms() + 30_000;
        let plan = test_plan(
            "01JTEST00000000000000000005",
            "job-5",
            "item:5",
            &token(deadline),
            deadline,
            vec![step_bucket("f:function-a:step", 1)],
            None,
            None,
            false,
        );
        assert_eq!(
            execute_test_plan(&admission, &plan).await.unwrap(),
            AdmissionOutcome::Terminal
        );
        let used: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&plan.buckets[0].usage)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(used, None);
    }

    #[test]
    fn claimed_lifecycle_api_is_available_for_the_next_integration_slice() {
        let _admit = DirectAdmission::<redis::aio::MultiplexedConnection>::admit_claimed;
        let _renew = DirectAdmission::<redis::aio::MultiplexedConnection>::renew_claimed;
        let _release = DirectAdmission::<redis::aio::MultiplexedConnection>::release_claimed;
    }
}
