//! Function flow control: the options a function registers (Go
//! `inngest.Function.Concurrency`, ...) and how the queue claim applies them.
//!
//! Go enforces concurrency when the queue leases an item: an item whose
//! function, custom key or throttle has no capacity stays queued and is tried
//! again later (`queue.Lease` constraint checks, partition/backlog refill).
//! Here the worker's claim scan asks [`FlowGate`] about each due item in queue
//! order and claims the first one that is admitted.
use crate::expression::{Expression, display_value, validate};
use native_step_state::queue::{ClaimGate, QueueCandidate, QueueClient};
use native_step_state::schedule::{
    ScheduleConcurrencyV1, ScheduleConstraintsV1, ScheduleError, ScheduleSourceV1,
    ScheduleThrottleV1,
};
use serde_json::{Map, Value, json};
use sqlx::SqlitePool;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::RwLock;
use xxhash_rust::xxh64::xxh64;

/// Go consts.MaxConcurrencyLimits.
const MAX_CONCURRENCY_LIMITS: usize = 2;
const ACCOUNT_ID: &str = "00000000-0000-4000-a000-000000000000";
const WORKSPACE_ID: &str = "00000000-0000-4000-b000-000000000000";

/// Go `util.XXHash` of a string: `strconv.FormatUint(xxhash.Sum64String(s), 36)`.
pub(crate) fn xxhash36(input: &str) -> String {
    let mut value = xxh64(input.as_bytes(), 0);
    if value == 0 {
        return "0".to_owned();
    }
    let mut digits = Vec::new();
    while value > 0 {
        digits.push(b"0123456789abcdefghijklmnopqrstuvwxyz"[(value % 36) as usize]);
        value /= 36;
    }
    digits.reverse();
    String::from_utf8(digits).expect("base36 digits are ASCII")
}

/// Go `enums.ConcurrencyScope`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    Fn,
    Env,
    Account,
}

impl Scope {
    fn parse(text: &str) -> Option<Self> {
        match text.to_ascii_lowercase().as_str() {
            "fn" => Some(Self::Fn),
            "env" => Some(Self::Env),
            "account" => Some(Self::Account),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Fn => "fn",
            Self::Env => "env",
            Self::Account => "account",
        }
    }

    /// Go `util.ConcurrencyScopePrefix`.
    fn prefix(self) -> &'static str {
        match self {
            Self::Fn => "f",
            Self::Env => "e",
            Self::Account => "a",
        }
    }
}

/// Snapshots the queue's step concurrency buckets and start throttle from the
/// canonical function config plus the accepted Event.Map. The retained source
/// then owns these facts across registration updates and schedule retries.
pub(crate) fn schedule_constraints(
    function_id: &str,
    account_id: &str,
    workspace_id: &str,
    concurrency: Option<&Value>,
    throttle_config: Option<&Value>,
    event: &Value,
) -> Result<Option<ScheduleConstraintsV1>, &'static str> {
    let entries = match concurrency.filter(|value| !value.is_null()) {
        None => &[][..],
        Some(Value::Array(entries)) => entries.as_slice(),
        Some(Value::Object(fields)) => match fields.get("step") {
            None | Some(Value::Null) => &[][..],
            Some(Value::Array(entries)) => entries.as_slice(),
            Some(_) => return Err("registered step concurrency is not an array"),
        },
        Some(_) => return Err("registered concurrency config is invalid"),
    };

    let mut buckets = Vec::with_capacity(entries.len());
    for entry in entries {
        let fields = entry
            .as_object()
            .ok_or("registered step concurrency entry is invalid")?;
        let limit = fields
            .get("limit")
            .and_then(Value::as_i64)
            .unwrap_or_default();
        if limit <= 0 {
            continue;
        }
        if limit > i32::MAX as i64 {
            return Err("registered step concurrency limit is too large");
        }
        let scope = match fields.get("scope").and_then(Value::as_str) {
            None => Scope::Fn,
            Some(scope) => {
                Scope::parse(scope).ok_or("registered step concurrency scope is invalid")?
            }
        };
        let key = match fields.get("key") {
            None | Some(Value::Null) => None,
            Some(Value::String(key)) => Some(key.as_str()),
            Some(_) => return Err("registered step concurrency key is invalid"),
        };
        let (key, hash) = match key {
            None if scope == Scope::Fn => (format!("p:{function_id}"), String::new()),
            None => return Err("scoped step concurrency requires a key"),
            Some(expression) => {
                let parsed = Expression::parse(expression)
                    .map_err(|_| "registered step concurrency expression is invalid")?;
                let evaluated = parsed
                    .value(event)
                    .map(|value| display_value(&value))
                    .unwrap_or_else(|_| "<nil>".to_owned());
                let scope_id = match scope {
                    Scope::Fn => function_id,
                    Scope::Env => workspace_id,
                    Scope::Account => account_id,
                };
                let hash = fields
                    .get("hash")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .map_or_else(|| xxhash36(expression), str::to_owned);
                (
                    format!("{}:{scope_id}:{}", scope.prefix(), xxhash36(&evaluated)),
                    hash,
                )
            }
        };
        buckets.push(ScheduleConcurrencyV1 { key, hash, limit });
    }
    if buckets.len() > MAX_CONCURRENCY_LIMITS {
        return Err("registered step concurrency exceeds its limit count");
    }

    let throttle = throttle_config
        .filter(|value| !value.is_null())
        .map(|config| {
            let parsed =
                Throttle::from_config(config).ok_or("registered throttle config is invalid")?;
            if parsed.limit > i32::MAX as u64 || parsed.burst > i32::MAX as u64 {
                return Err("registered throttle values are too large");
            }
            let key_expression = config.get("key").and_then(Value::as_str).unwrap_or("");
            Ok(ScheduleThrottleV1 {
                key: parsed.key(function_id, Some(event)),
                limit: parsed.limit as i64,
                burst: parsed.burst as i64,
                period: (parsed.period_ms / 1_000.0) as i64,
                key_expression_hash: xxhash36(key_expression),
            })
        })
        .transpose()?;

    if buckets.is_empty() && throttle.is_none() {
        Ok(None)
    } else {
        Ok(Some(ScheduleConstraintsV1 { buckets, throttle }))
    }
}

/// Registration: Go `ConcurrencyLimits.UnmarshalJSON` and `Validate`. The SDK
/// sends a number (the function limit), one `{limit, key?, scope?}` object or
/// an array of them. Returns the canonical array stored in the function
/// config: `[{limit, scope, key?, hash?}]`, sorted by limit. The newer
/// `{fn: [...], step: [...]}` format (semaphores) is not ported.
pub(crate) fn parse_concurrency(value: Option<&Value>) -> Result<Option<Value>, &'static str> {
    let entries: Vec<&Value> = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(number @ Value::Number(_)) => vec![number],
        Some(Value::Array(entries)) => entries.iter().collect(),
        Some(object @ Value::Object(fields)) => {
            if fields.contains_key("fn") || fields.contains_key("step") {
                return Err("function concurrency semaphores are not supported");
            }
            vec![object]
        }
        Some(_) => return Err("concurrency must be a number, an object or an array"),
    };
    if entries.len() > MAX_CONCURRENCY_LIMITS {
        return Err("There are more concurrency limits specified than the allowed max of: 2");
    }
    let mut limits = Vec::with_capacity(entries.len());
    for entry in entries {
        let (limit, key, scope) = match entry {
            Value::Number(number) => (
                number
                    .as_i64()
                    .ok_or("concurrency limit must be an integer")?,
                None,
                Scope::Fn,
            ),
            Value::Object(fields) => {
                let limit = match fields.get("limit") {
                    None | Some(Value::Null) => 0,
                    Some(value) => value
                        .as_i64()
                        .ok_or("concurrency limit must be an integer")?,
                };
                let key = match fields.get("key") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(key)) => Some(key.as_str()),
                    Some(_) => return Err("concurrency key must be a string"),
                };
                let scope = match fields.get("scope") {
                    None | Some(Value::Null) => Scope::Fn,
                    Some(Value::String(scope)) => {
                        Scope::parse(scope).ok_or("concurrency scope must be fn, env or account")?
                    }
                    Some(_) => return Err("concurrency scope must be a string"),
                };
                (limit, key, scope)
            }
            _ => return Err("each concurrency limit must be a number or an object"),
        };
        // Go StepConcurrency.Validate.
        if scope != Scope::Fn && key.is_none() {
            return Err("A concurrency key must be specified for env and account scoped limits");
        }
        let mut canonical = Map::new();
        canonical.insert("limit".to_owned(), json!(limit));
        canonical.insert("scope".to_owned(), json!(scope.name()));
        if let Some(key) = key {
            // Go validates the key with the CEL parser; only the supported
            // subset can be evaluated here.
            Expression::parse(key).map_err(|_| "concurrency key expression is not supported")?;
            canonical.insert("key".to_owned(), json!(key));
            // Go keeps a hash the SDK sends.
            let hash = entry
                .get("hash")
                .and_then(Value::as_str)
                .filter(|hash| !hash.is_empty())
                .map_or_else(|| xxhash36(key), str::to_owned);
            canonical.insert("hash".to_owned(), json!(hash));
        }
        limits.push(Value::Object(canonical));
    }
    // Go sorts the limits by increasing limit.
    limits.sort_by_key(|limit| limit["limit"].as_i64());
    Ok(Some(Value::Array(limits)))
}

/// Go consts.FunctionIdempotencyPeriod: the longest rate limit period.
const MAX_RATE_LIMIT_PERIOD_NS: i128 = 24 * 60 * 60 * 1_000_000_000;

fn unsigned(
    fields: &Map<String, Value>,
    name: &str,
    invalid: &'static str,
) -> Result<u64, &'static str> {
    match fields.get(name) {
        None | Some(Value::Null) => Ok(0),
        Some(value) => value.as_u64().ok_or(invalid),
    }
}

/// Validates a flow-control key expression at registration, as Go
/// `expressions.Validate` does.
pub(crate) fn validate_key(key: &str, unsupported: &'static str) -> Result<(), &'static str> {
    validate(key, None).map_err(|_| unsupported)
}

fn expression_key(
    fields: &Map<String, Value>,
    unsupported: &'static str,
) -> Result<Option<String>, &'static str> {
    match fields.get("key") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(key)) => {
            Expression::parse(key).map_err(|_| unsupported)?;
            Ok(Some(key.clone()))
        }
        Some(_) => Err("key must be a string"),
    }
}

/// Registration: Go `inngest.RateLimit` and `RateLimit.IsValid`. A hard limit:
/// `limit` runs per `period` (at most a day), optionally per evaluated `key`.
/// Returns the canonical `{limit, period, key?}`.
pub(crate) fn parse_rate_limit(value: Option<&Value>) -> Result<Option<Value>, &'static str> {
    let fields = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(fields)) => fields,
        Some(_) => return Err("rateLimit must be an object"),
    };
    let limit = unsigned(
        fields,
        "limit",
        "rateLimit limit must be a non-negative integer",
    )?;
    if limit == 0 {
        return Err("limit must be greater than 0");
    }
    let key = expression_key(fields, "rateLimit key expression is not supported")?;
    if let Some(key) = &key {
        validate_key(key, "rateLimit key expression is not supported")?;
    }
    let period = match fields.get("period") {
        Some(Value::String(period)) if !period.is_empty() => period,
        _ => return Err("period must be specified"),
    };
    let nanoseconds =
        sdk_transport::sleep::parse_duration_ns(period).ok_or("failed to parse time duration")?;
    if nanoseconds > MAX_RATE_LIMIT_PERIOD_NS {
        return Err("period must be less than 24h0m0s");
    }
    let mut canonical = Map::new();
    canonical.insert("limit".to_owned(), json!(limit));
    canonical.insert("period".to_owned(), json!(period));
    if let Some(key) = key {
        canonical.insert("key".to_owned(), json!(key));
    }
    Ok(Some(Value::Object(canonical)))
}

/// Go `ratelimit.RateLimit`, evaluated when an event would start a run.
#[derive(Clone)]
pub(crate) struct RateLimit {
    limit: u64,
    period_ns: i128,
    key: Option<Expression>,
}

impl RateLimit {
    pub(crate) fn from_config(value: &Value) -> Option<Self> {
        let period = value.get("period")?.as_str()?;
        Some(Self {
            limit: value.get("limit")?.as_u64()?,
            period_ns: sdk_transport::sleep::parse_duration_ns(period)?,
            key: match value.get("key").and_then(Value::as_str) {
                None => None,
                Some(key) => Some(Expression::parse(key).ok()?),
            },
        })
    }

    /// Go `ratelimit.RateLimitKey`: the function ID, or a hash of the key
    /// expression's value. `None` means the key evaluates to `false`
    /// (`ErrNotRateLimited`: no limit applies); an `Err` is Go's
    /// `ErrEvaluatingRateLimitExpression`.
    fn key(&self, function_id: &str, event: &Value) -> Result<Option<String>, ()> {
        let Some(expression) = &self.key else {
            return Ok(Some(function_id.to_owned()));
        };
        let value = expression.value(event).map_err(|_| ())?;
        if value == Value::Bool(false) {
            return Ok(None);
        }
        Ok(Some(format!(
            "{function_id}-{}",
            xxhash36(&display_value(&value))
        )))
    }
}

/// Go executor `schedule`: rate-limits the incoming event for `function`.
/// Returns whether a run may start. A limited event, or a key that cannot be
/// evaluated, starts nothing (Go: `ErrFunctionRateLimited` / the evaluation
/// error; the event itself is still accepted).
pub(crate) async fn rate_limit_admits(
    connection: &mut sqlx::SqliteConnection,
    function_id: &str,
    rate_limit: &RateLimit,
    event: &Value,
    now_ms: i64,
) -> Result<bool, sqlx::Error> {
    let key = match rate_limit.key(function_id, event) {
        Ok(Some(key)) => key,
        Ok(None) => return Ok(true),
        Err(()) => return Ok(false),
    };
    // Go: `burst := int(c.Limit / 10)`.
    let params = crate::gcra::Params {
        period: rate_limit.period_ns as f64,
        limit: rate_limit.limit as f64,
        burst: (rate_limit.limit / 10) as f64,
        unit_per_second: 1e9,
    };
    crate::gcra::admit(
        connection,
        &format!("ratelimit:{key}"),
        now_ms as f64 * 1e6,
        now_ms,
        params,
    )
    .await
}

/// Go `consts.PriorityFactorMax` (12 hours, in seconds); the minimum is its
/// negation.
const PRIORITY_FACTOR_MAX: i64 = 12 * 60 * 60;

/// Registration: Go `inngest.Priority` (`Run` is a CEL expression over the
/// event whose integer result is the run's priority factor in seconds; `{}`
/// means none). Returns the canonical `{run}` or None.
pub(crate) fn parse_priority(value: Option<&Value>) -> Result<Option<Value>, &'static str> {
    let fields = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(fields)) => fields,
        Some(_) => return Err("priority must be an object"),
    };
    match fields.get("run") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(run)) => {
            // Go registration only parses it (`NewExpressionEvaluator`).
            Expression::parse(run).map_err(|_| "Priority.Run expression is invalid")?;
            Ok(Some(json!({ "run": run })))
        }
        Some(_) => Err("priority run must be a string"),
    }
}

/// Go `Function.RunPriorityFactor`: the expression over the trigger event must
/// be an integer, clamped to +-12 hours (seconds). An evaluation error or a
/// non-integer result is no priority (the executor ignores the error).
pub(crate) fn run_priority_factor(run: Option<&str>, event: &Value) -> i64 {
    let Some(run) = run else {
        return 0;
    };
    // Go validates again before evaluating.
    if validate(run, None).is_err() {
        return 0;
    }
    let Ok(expression) = Expression::parse(run) else {
        return 0;
    };
    // Go accepts only a CEL int. Event data numbers are doubles, so a bare
    // attribute needs `int(...)`.
    match expression.value(event) {
        Ok(Value::Number(number)) => number
            .as_i64()
            .map(|factor| factor.clamp(-PRIORITY_FACTOR_MAX, PRIORITY_FACTOR_MAX))
            .unwrap_or(0),
        _ => 0,
    }
}

/// Go `queue.Throttle` for the start items of a function.
struct Throttle {
    limit: u64,
    burst: u64,
    period_ms: f64,
    /// `Some(None)` is a key Go cannot compile: its value is always nil.
    key: Option<Option<Expression>>,
}

impl Throttle {
    fn from_config(value: &Value) -> Option<Self> {
        let period = value.get("period")?.as_str()?;
        let seconds = sdk_transport::sleep::parse_duration_ns(period)? / 1_000_000_000;
        Some(Self {
            limit: value.get("limit")?.as_u64()?.max(1),
            burst: value.get("burst").and_then(Value::as_u64).unwrap_or(0),
            // Go: `Period: int(throttle.Period.Seconds())`, then seconds*1000.
            period_ms: seconds as f64 * 1_000.0,
            // Go registration never compiles a throttle key.
            key: value
                .get("key")
                .and_then(Value::as_str)
                .map(|key| Expression::parse(key).ok()),
        })
    }

    /// Go `queue.GetThrottleConfig`: the hashed function ID, plus the hash of
    /// the evaluated key expression (`"<nil>"` when it does not evaluate).
    fn key(&self, function_id: &str, event: Option<&Value>) -> String {
        let mut key = xxhash36(function_id);
        if let Some(expression) = &self.key {
            let evaluated = expression
                .as_ref()
                .zip(event)
                .and_then(|(expression, event)| expression.value(event).ok())
                .map_or_else(|| "<nil>".to_owned(), |value| display_value(&value));
            key = format!("{key}-{}", xxhash36(&evaluated));
        }
        key
    }
}

struct Limit {
    limit: i64,
    scope: Scope,
    key: Option<Expression>,
}

/// The flow-control part of a registered function's config.
#[derive(Default)]
struct FlowConfig {
    concurrency: Vec<Limit>,
    throttle: Option<Throttle>,
}

impl FlowConfig {
    fn from_function_config(config: &Value) -> Self {
        let mut flow = Self {
            throttle: config.get("throttle").and_then(Throttle::from_config),
            ..Self::default()
        };
        for entry in config
            .get("concurrency")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let scope = entry
                .get("scope")
                .and_then(Value::as_str)
                .and_then(Scope::parse)
                .unwrap_or(Scope::Fn);
            // Go: a limit of zero (or less) is no limit.
            let limit = entry.get("limit").and_then(Value::as_i64).unwrap_or(0);
            let key = entry
                .get("key")
                .and_then(Value::as_str)
                .and_then(|key| Expression::parse(key).ok());
            if limit > 0 {
                flow.concurrency.push(Limit { limit, scope, key });
            }
        }
        flow
    }

    /// Go `StepConcurrency.EvaluatedKey` / the partition concurrency index:
    /// the bucket each limit counts in-progress items in, with its limit.
    fn concurrency_buckets(&self, function_id: &str, event: Option<&Value>) -> Vec<(String, i64)> {
        self.concurrency
            .iter()
            .map(|limit| {
                let bucket = match &limit.key {
                    // The partition (function) limit.
                    None => format!("p:{function_id}"),
                    Some(expression) => {
                        let evaluated = event
                            .and_then(|event| expression.value(event).ok())
                            .map_or_else(|| "<nil>".to_owned(), |value| display_value(&value));
                        let scope_id = match limit.scope {
                            Scope::Fn => function_id,
                            Scope::Env => WORKSPACE_ID,
                            Scope::Account => ACCOUNT_ID,
                        };
                        // Go util.ConcurrencyKey.
                        format!(
                            "{}:{scope_id}:{}",
                            limit.scope.prefix(),
                            xxhash36(&evaluated)
                        )
                    }
                };
                (bucket, limit.limit)
            })
            .collect()
    }
}

/// Admits due queue items against their function's flow-control options.
/// Built per claim attempt: configuration and in-progress counts are read
/// fresh, as the queue reads the function's constraints at lease time.
#[derive(Clone, Default)]
pub(crate) struct FunctionPauses(Arc<RwLock<HashSet<String>>>);

impl FunctionPauses {
    pub(crate) async fn pause(&self, function_id: String) {
        self.0.write().await.insert(function_id);
    }

    async fn contains(&self, function_id: &str) -> bool {
        self.0.read().await.contains(function_id)
    }
}

pub(crate) struct FlowGate {
    pool: SqlitePool,
    function_pauses: FunctionPauses,
    configs: HashMap<String, Option<FlowConfig>>,
    events: HashMap<String, Option<Value>>,
    /// In-progress items per concurrency bucket, from the queue's leases.
    in_progress: Option<HashMap<String, i64>>,
}

impl FlowGate {
    pub(crate) fn new(pool: SqlitePool, function_pauses: FunctionPauses) -> Self {
        Self {
            pool,
            function_pauses,
            configs: HashMap::new(),
            events: HashMap::new(),
            in_progress: None,
        }
    }

    async fn config(&mut self, function_id: &str) -> Result<Option<&FlowConfig>, ScheduleError> {
        if !self.configs.contains_key(function_id) {
            let text: Option<String> =
                sqlx::query_scalar("SELECT config FROM functions WHERE id = ?")
                    .bind(function_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(|_| ScheduleError::Transport)?;
            let flow = text
                .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                .map(|config| FlowConfig::from_function_config(&config));
            self.configs.insert(function_id.to_owned(), flow);
        }
        Ok(self.configs[function_id].as_ref())
    }

    /// The run's trigger event as expressions see it (Go `Event.Map()`).
    async fn event(&mut self, run_id: &str) -> Result<Option<&Value>, ScheduleError> {
        if !self.events.contains_key(run_id) {
            let payload: Option<String> =
                sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key = ?")
                    .bind(format!("schedule:{run_id}"))
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(|_| ScheduleError::Transport)?;
            let event = payload
                .and_then(|payload| ScheduleSourceV1::from_bytes(payload.as_bytes()).ok())
                .map(|source| {
                    let event = source.event;
                    let mut map = Map::new();
                    map.insert("name".into(), Value::String(event.name));
                    map.insert("data".into(), event.data);
                    map.insert("user".into(), event.user);
                    map.insert("id".into(), Value::String(event.id));
                    map.insert("ts".into(), Value::Number(event.ts.into()));
                    if let Some(version) = event.v {
                        map.insert("v".into(), Value::String(version));
                    }
                    Value::Object(map)
                });
            self.events.insert(run_id.to_owned(), event);
        }
        Ok(self.events[run_id].as_ref())
    }

    async fn buckets_of(
        &mut self,
        function_id: &str,
        run_id: &str,
    ) -> Result<Vec<(String, i64)>, ScheduleError> {
        let keyed = match self.config(function_id).await? {
            None => return Ok(Vec::new()),
            Some(flow) => flow.concurrency.iter().any(|limit| limit.key.is_some()),
        };
        let event = if keyed {
            self.event(run_id).await?.cloned()
        } else {
            None
        };
        Ok(self
            .config(function_id)
            .await?
            .map(|flow| flow.concurrency_buckets(function_id, event.as_ref()))
            .unwrap_or_default())
    }

    async fn counts(
        &mut self,
        queue: &mut QueueClient,
    ) -> Result<&HashMap<String, i64>, ScheduleError> {
        if self.in_progress.is_none() {
            let mut counts: HashMap<String, i64> = HashMap::new();
            for leased in queue.leased_items().await? {
                for (bucket, _) in self.buckets_of(&leased.function_id, &leased.run_id).await? {
                    *counts.entry(bucket).or_default() += 1;
                }
            }
            self.in_progress = Some(counts);
        }
        Ok(self.in_progress.as_ref().expect("counted above"))
    }
}

impl FlowGate {
    /// Go: a function's start items are leased only when its throttle (GCRA
    /// over `limit`, `burst` and `period`, per evaluated key) has capacity;
    /// admitting one consumes it.
    async fn throttle_admits(
        &mut self,
        function_id: &str,
        run_id: &str,
    ) -> Result<bool, ScheduleError> {
        let keyed = match self.config(function_id).await? {
            Some(FlowConfig {
                throttle: Some(throttle),
                ..
            }) => throttle.key.is_some(),
            _ => return Ok(true),
        };
        let event = if keyed {
            self.event(run_id).await?.cloned()
        } else {
            None
        };
        let Some(FlowConfig {
            throttle: Some(throttle),
            ..
        }) = self.config(function_id).await?
        else {
            return Ok(true);
        };
        let key = format!(
            "throttle:{function_id}:{}",
            throttle.key(function_id, event.as_ref())
        );
        // Go constraintapi acquire: `maxBurst = limit + burst - 1`.
        let params = crate::gcra::Params {
            period: throttle.period_ms,
            limit: throttle.limit as f64,
            burst: (throttle.limit + throttle.burst) as f64 - 1.0,
            unit_per_second: 1e3,
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis() as i64);
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(|_| ScheduleError::Transport)?;
        let mut transaction = sqlx::Connection::begin_with(&mut *connection, "BEGIN IMMEDIATE")
            .await
            .map_err(|_| ScheduleError::Transport)?;
        let admitted = crate::gcra::admit(&mut transaction, &key, now_ms as f64, now_ms, params)
            .await
            .map_err(|_| ScheduleError::Transport)?;
        transaction
            .commit()
            .await
            .map_err(|_| ScheduleError::Transport)?;
        Ok(admitted)
    }
}

impl FlowGate {
    /// Whether the run has been cancelled (`cancelOn`, a timeout, a singleton).
    /// Go dequeues every item of a cancelled run (`finalizeRemoveJobs`), so
    /// limits never hold it back; here a worker finalizes the run from one of
    /// its items, which therefore is admitted without consuming capacity.
    async fn run_cancelled(&self, run_id: &str) -> Result<bool, ScheduleError> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_pauses
             WHERE run_id = ? AND cancel = 1 AND state = 'consumed')",
        )
        .bind(run_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|_| ScheduleError::Transport)
    }

    async fn limits_admit(
        &mut self,
        queue: &mut QueueClient,
        candidate: &QueueCandidate,
    ) -> Result<bool, ScheduleError> {
        let buckets = self
            .buckets_of(candidate.function_id(), candidate.run_id())
            .await?;
        if !buckets.is_empty() {
            let counts = self.counts(queue).await?;
            if !buckets
                .iter()
                .all(|(bucket, limit)| counts.get(bucket).copied().unwrap_or(0) < *limit)
            {
                return Ok(false);
            }
        }
        // Throttling gates the start of a run, after the constraints that do
        // not consume capacity.
        if candidate.kind() == "start" {
            return self
                .throttle_admits(candidate.function_id(), candidate.run_id())
                .await;
        }
        Ok(true)
    }
}

impl ClaimGate for FlowGate {
    async fn admits(
        &mut self,
        queue: &mut QueueClient,
        candidate: &QueueCandidate,
    ) -> Result<bool, ScheduleError> {
        // Test API pauses hold normal work in the ready queue. Cancellation
        // must still pass so the worker can finalize it while the function is
        // paused; the resumer makes cancelled items due before this gate runs.
        if self.function_pauses.contains(candidate.function_id()).await {
            // Avoid flow limits and throttle consumption for the one cancelled
            // run that must pass through a test pause.
            return self.run_cancelled(candidate.run_id()).await;
        }
        if self.limits_admit(queue, candidate).await? {
            return Ok(true);
        }
        self.run_cancelled(candidate.run_id()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xxhash36_matches_go_format_uint_of_xxhash_sum64_string() {
        // Go: strconv.FormatUint(xxhash.Sum64String(""), 36)
        assert_eq!(xxhash36(""), "3mzsru4d4ty1l");
        assert_eq!(xxhash36("a"), "374uz2vg91isb");
    }

    #[test]
    fn priority_registration_validates_the_run_expression() {
        assert_eq!(parse_priority(None).unwrap(), None);
        assert_eq!(parse_priority(Some(&json!({}))).unwrap(), None);
        assert_eq!(
            parse_priority(Some(&json!({"run": "event.data.plan == 'pro' ? 60 : 0"}))).unwrap(),
            Some(json!({"run": "event.data.plan == 'pro' ? 60 : 0"}))
        );
        assert!(parse_priority(Some(&json!({"run": "event.data.id +"}))).is_err());
        assert!(parse_priority(Some(&json!({"run": ""}))).is_err());
        assert!(parse_priority(Some(&json!({"run": 5}))).is_err());
        assert!(parse_priority(Some(&json!("5"))).is_err());
    }

    #[test]
    fn run_priority_factor_follows_go_bounds_and_types() {
        let event = json!({"data": {"plan": "pro", "n": 99999, "text": "x"}});
        let factor = |run: &str| run_priority_factor(Some(run), &event);
        assert_eq!(run_priority_factor(None, &event), 0);
        assert_eq!(factor("event.data.plan == 'pro' ? 60 : 0"), 60);
        assert_eq!(factor("event.data.plan == 'free' ? 60 : -5"), -5);
        // Clamped to +-12 hours.
        assert_eq!(factor("int(event.data.n)"), 43_200);
        assert_eq!(factor("-100000"), -43_200);
        // A non-integer or failing expression is no priority (Go ignores the error).
        assert_eq!(factor("event.data.text"), 0);
        assert_eq!(factor("2.5"), 0);
        // A double is not an int, even when integral.
        assert_eq!(factor("event.data.n"), 0);
        assert_eq!(factor("event.data.missing"), 0);
    }

    #[test]
    fn concurrency_accepts_number_object_and_array_forms() {
        assert_eq!(
            parse_concurrency(Some(&json!(5))).unwrap(),
            Some(json!([{"limit": 5, "scope": "fn"}]))
        );
        let keyed = parse_concurrency(Some(
            &json!({"limit": 2, "key": "event.data.user", "scope": "Env"}),
        ))
        .unwrap()
        .unwrap();
        assert_eq!(keyed[0]["scope"], "env");
        assert_eq!(keyed[0]["hash"], xxhash36("event.data.user"));
        // Sorted by increasing limit, as Go does.
        let both = parse_concurrency(Some(&json!([
            {"limit": 9},
            {"limit": 1, "key": "event.data.a", "scope": "account"}
        ])))
        .unwrap()
        .unwrap();
        assert_eq!(both[0]["limit"], 1);
        assert_eq!(both[1]["limit"], 9);
    }

    #[test]
    fn concurrency_validation_follows_go() {
        let rejected = |value: Value| parse_concurrency(Some(&value)).unwrap_err();
        // More than consts.MaxConcurrencyLimits.
        rejected(json!([{"limit": 1}, {"limit": 2}, {"limit": 3}]));
        // env and account scopes need a key.
        rejected(json!({"limit": 1, "scope": "env"}));
        // Unknown scope, wrong types, a syntax error, semaphores. Go only
        // parses a concurrency key, so an undeclared function registers.
        rejected(json!({"limit": 1, "scope": "galaxy"}));
        rejected(json!({"limit": "1"}));
        rejected(json!({"limit": 1, "key": "event.data.a +"}));
        rejected(json!({"fn": [{"limit": 1}]}));
        assert_eq!(parse_concurrency(Some(&Value::Null)), Ok(None));
    }

    #[test]
    fn schedule_constraints_snapshot_evaluates_step_keys_and_throttle_once() {
        let function_id = "10000000-0000-4000-8000-000000000001";
        let account_id = "10000000-0000-4000-8000-000000000002";
        let workspace_id = "10000000-0000-4000-8000-000000000003";
        let concurrency = json!({
            "fn": [{"limit": 2, "scope": "fn"}],
            "step": [
                {"limit": 1, "scope": "env", "key": "event.data.team"},
                {"limit": 4, "scope": "fn"}
            ]
        });
        let throttle = json!({
            "limit": 3,
            "burst": 1,
            "period": "10.5s",
            "key": "event.data.customer"
        });
        let event = json!({
            "name": "flow/test",
            "id": "external-id",
            "ts": 1_800_000_000_000_i64,
            "data": {"team": "core", "customer": "customer-7"},
            "user": {}
        });
        let snapshot = schedule_constraints(
            function_id,
            account_id,
            workspace_id,
            Some(&concurrency),
            Some(&throttle),
            &event,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            snapshot.buckets,
            [
                ScheduleConcurrencyV1 {
                    key: format!("e:{workspace_id}:{}", xxhash36("core")),
                    hash: xxhash36("event.data.team"),
                    limit: 1,
                },
                ScheduleConcurrencyV1 {
                    key: format!("p:{function_id}"),
                    hash: String::new(),
                    limit: 4,
                },
            ]
        );
        let throttle = snapshot.throttle.unwrap();
        assert_eq!(
            throttle.key,
            format!("{}-{}", xxhash36(function_id), xxhash36("customer-7"))
        );
        // Go truncates a subsecond fraction after converting Period to seconds.
        assert_eq!(throttle.period, 10);
        assert_eq!(throttle.limit, 3);
        assert_eq!(throttle.burst, 1);
        assert_eq!(
            throttle.key_expression_hash,
            xxhash36("event.data.customer")
        );
    }

    #[test]
    fn rate_limit_registration_follows_go_is_valid() {
        let ok = parse_rate_limit(Some(
            &json!({"limit": 3, "period": "1m", "key": "event.data.user"}),
        ))
        .unwrap();
        assert_eq!(
            ok,
            Some(json!({"limit": 3, "period": "1m", "key": "event.data.user"}))
        );
        let rejected = |value: Value| parse_rate_limit(Some(&value)).unwrap_err();
        rejected(json!({}));
        rejected(json!({"limit": 0, "period": "1m"}));
        rejected(json!({"limit": -1, "period": "1m"}));
        rejected(json!({"limit": 1}));
        rejected(json!({"limit": 1, "period": "soon"}));
        // More than consts.FunctionIdempotencyPeriod.
        rejected(json!({"limit": 1, "period": "25h"}));
        rejected(json!({"limit": 1, "period": "1m", "key": "nope(event.data.a)"}));
        assert!(parse_rate_limit(Some(&json!({"limit": 1, "period": "24h"}))).is_ok());
    }

    #[test]
    fn rate_limit_key_is_the_function_or_a_hash_of_the_evaluated_key() {
        let event = json!({"data": {"user": "u1", "skip": false}});
        let plain = RateLimit::from_config(&json!({"limit": 1, "period": "1m"})).unwrap();
        assert_eq!(plain.key("fn-1", &event), Ok(Some("fn-1".to_owned())));
        let keyed =
            RateLimit::from_config(&json!({"limit": 1, "period": "1m", "key": "event.data.user"}))
                .unwrap();
        assert_eq!(
            keyed.key("fn-1", &event),
            Ok(Some(format!("fn-1-{}", xxhash36("u1"))))
        );
        // `false` means not rate limited, which is what Go reads a missing
        // field as; only a failed evaluation is an error.
        let skipped =
            RateLimit::from_config(&json!({"limit": 1, "period": "1m", "key": "event.data.skip"}))
                .unwrap();
        assert_eq!(skipped.key("fn-1", &event), Ok(None));
        let missing =
            RateLimit::from_config(&json!({"limit": 1, "period": "1m", "key": "event.data.nope"}))
                .unwrap();
        assert_eq!(missing.key("fn-1", &event), Ok(None));
        let broken =
            RateLimit::from_config(&json!({"limit": 1, "period": "1m", "key": "int('q')"}))
                .unwrap();
        assert_eq!(broken.key("fn-1", &event), Err(()));
    }

    #[test]
    fn buckets_follow_go_concurrency_keys() {
        let config = FlowConfig::from_function_config(&json!({
            "concurrency": [
                {"limit": 3, "scope": "fn"},
                {"limit": 1, "scope": "env", "key": "event.data.user"}
            ]
        }));
        let event = json!({"data": {"user": "u1"}});
        let buckets = config.concurrency_buckets("fn-1", Some(&event));
        assert_eq!(buckets[0], ("p:fn-1".to_owned(), 3));
        assert_eq!(
            buckets[1],
            (format!("e:{WORKSPACE_ID}:{}", xxhash36("u1")), 1)
        );
        // A key that does not evaluate is Go's "<nil>".
        let missing = config.concurrency_buckets("fn-1", None);
        assert_eq!(
            missing[1].0,
            format!("e:{WORKSPACE_ID}:{}", xxhash36("<nil>"))
        );
    }
}
