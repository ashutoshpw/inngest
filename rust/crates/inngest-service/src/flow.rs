//! Function flow control: the options a function registers (Go
//! `inngest.Function.Concurrency`, ...) and how the queue claim applies them.
//!
//! Go enforces concurrency when the queue leases an item: an item whose
//! function, custom key or throttle has no capacity stays queued and is tried
//! again later (`queue.Lease` constraint checks, partition/backlog refill).
//! Here the worker's claim scan asks [`FlowGate`] about each due item in queue
//! order and claims the first one that is admitted.
use crate::expression::Expression;
use native_step_state::queue::{ClaimGate, QueueCandidate, QueueClient};
use native_step_state::schedule::{ScheduleError, ScheduleSourceV1};
use serde_json::{Map, Value, json};
use sqlx::SqlitePool;
use std::collections::HashMap;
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

/// Go `fmt.Sprintf("%v", value)` for the JSON values an expression returns.
pub(crate) fn display_value(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => "<nil>".to_owned(),
        Value::Number(number) => match number.as_f64() {
            // Go's %v prints a float64 with %g.
            Some(float) if float.fract() == 0.0 && float.abs() < 1e21 => format!("{float:.0}"),
            _ => number.to_string(),
        },
        other => other.to_string(),
    }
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

/// Registration: Go `ConcurrencyLimits.UnmarshalJSON` and `Validate`. The SDK
/// sends a number (the function limit), one `{limit, key?, scope?}` object or
/// an array of them. Returns the canonical array stored in the function
/// config: `[{limit, scope, key?, hash?}]`, sorted by limit. The newer
/// `{fn: [...], step: [...]}` format (semaphores) is not ported.
pub(crate) fn parse_concurrency(
    value: Option<&Value>,
    reject_aliases: impl Fn(&Map<String, Value>) -> Result<(), &'static str>,
) -> Result<Option<Value>, &'static str> {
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
                reject_aliases(fields)?;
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
            canonical.insert("hash".to_owned(), json!(xxhash36(key)));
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
    Expression::parse(key).map(|_| ()).map_err(|_| unsupported)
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
pub(crate) fn parse_rate_limit(
    value: Option<&Value>,
    reject_aliases: impl Fn(&Map<String, Value>) -> Result<(), &'static str>,
) -> Result<Option<Value>, &'static str> {
    let fields = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(fields)) => fields,
        Some(_) => return Err("rateLimit must be an object"),
    };
    reject_aliases(fields)?;
    let limit = unsigned(
        fields,
        "limit",
        "rateLimit limit must be a non-negative integer",
    )?;
    if limit == 0 {
        return Err("limit must be greater than 0");
    }
    let key = expression_key(fields, "rateLimit key expression is not supported")?;
    let period = match fields.get("period") {
        Some(Value::String(period)) if !period.is_empty() => period,
        _ => return Err("period must be specified"),
    };
    let nanoseconds =
        sdk_transport::sleep::parse_duration_ns(period).ok_or("failed to parse time duration")?;
    if nanoseconds > MAX_RATE_LIMIT_PERIOD_NS {
        return Err("period must be less than 24h0m0s");
    }
    if nanoseconds <= 0 {
        return Err("period must be positive");
    }
    let mut canonical = Map::new();
    canonical.insert("limit".to_owned(), json!(limit));
    canonical.insert("period".to_owned(), json!(period));
    if let Some(key) = key {
        canonical.insert("key".to_owned(), json!(key));
    }
    Ok(Some(Value::Object(canonical)))
}

/// Registration: Go `inngest.Throttle` (`UnmarshalJSON`): `limit` function
/// starts per `period` with `burst` extra, optionally per evaluated `key`. A
/// limit of zero is one. Returns the canonical `{limit, period, burst, key?}`.
pub(crate) fn parse_throttle(
    value: Option<&Value>,
    reject_aliases: impl Fn(&Map<String, Value>) -> Result<(), &'static str>,
) -> Result<Option<Value>, &'static str> {
    let fields = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(fields)) => fields,
        Some(_) => return Err("throttle must be an object"),
    };
    reject_aliases(fields)?;
    let limit = unsigned(
        fields,
        "limit",
        "throttle limit must be a non-negative integer",
    )?
    .max(1);
    let burst = unsigned(
        fields,
        "burst",
        "throttle burst must be a non-negative integer",
    )?;
    let key = expression_key(fields, "throttle key expression is not supported")?;
    let period = match fields.get("period") {
        Some(Value::String(period)) => period,
        _ => return Err("throttle period must be a duration string"),
    };
    let nanoseconds =
        sdk_transport::sleep::parse_duration_ns(period).ok_or("failed to parse time duration")?;
    // The minimum granularity is a single second (Go: `Period` in seconds).
    if nanoseconds < 1_000_000_000 {
        return Err("throttle period must be at least one second");
    }
    let mut canonical = Map::new();
    canonical.insert("limit".to_owned(), json!(limit));
    canonical.insert("period".to_owned(), json!(period));
    canonical.insert("burst".to_owned(), json!(burst));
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
pub(crate) fn parse_priority(
    value: Option<&Value>,
    reject_aliases: impl Fn(&Map<String, Value>) -> Result<(), &'static str>,
) -> Result<Option<Value>, &'static str> {
    let fields = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(fields)) => fields,
        Some(_) => return Err("priority must be an object"),
    };
    reject_aliases(fields)?;
    match fields.get("run") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(run)) => {
            validate_key(run, "Priority.Run expression is invalid")?;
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
    let Ok(expression) = Expression::parse(run) else {
        return 0;
    };
    // Go accepts only a CEL int; the evaluator here keeps every number as a
    // float, so an integral value stands for an int.
    let integral = |number: &serde_json::Number| {
        number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|float| float.fract() == 0.0 && float.abs() < 1e15)
                .map(|float| float as i64)
        })
    };
    match expression.value(event) {
        Ok(Value::Number(number)) => integral(&number)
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
    key: Option<Expression>,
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
            key: match value.get("key").and_then(Value::as_str) {
                None => None,
                Some(key) => Some(Expression::parse(key).ok()?),
            },
        })
    }

    /// Go `queue.GetThrottleConfig`: the hashed function ID, plus the hash of
    /// the evaluated key expression (`"<nil>"` when it does not evaluate).
    fn key(&self, function_id: &str, event: Option<&Value>) -> String {
        let mut key = xxhash36(function_id);
        if let Some(expression) = &self.key {
            let evaluated = event
                .and_then(|event| expression.value(event).ok())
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
pub(crate) struct FlowGate {
    pool: SqlitePool,
    configs: HashMap<String, Option<FlowConfig>>,
    events: HashMap<String, Option<Value>>,
    /// In-progress items per concurrency bucket, from the queue's leases.
    in_progress: Option<HashMap<String, i64>>,
}

impl FlowGate {
    pub(crate) fn new(pool: SqlitePool) -> Self {
        Self {
            pool,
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
        if self.limits_admit(queue, candidate).await? {
            return Ok(true);
        }
        self.run_cancelled(candidate.run_id()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn aliases(_: &Map<String, Value>) -> Result<(), &'static str> {
        Ok(())
    }

    #[test]
    fn xxhash36_matches_go_format_uint_of_xxhash_sum64_string() {
        // Go: strconv.FormatUint(xxhash.Sum64String(""), 36)
        assert_eq!(xxhash36(""), "3mzsru4d4ty1l");
        assert_eq!(xxhash36("a"), "374uz2vg91isb");
    }

    #[test]
    fn priority_registration_validates_the_run_expression() {
        assert_eq!(parse_priority(None, aliases).unwrap(), None);
        assert_eq!(parse_priority(Some(&json!({})), aliases).unwrap(), None);
        assert_eq!(
            parse_priority(
                Some(&json!({"run": "event.data.plan == 'pro' ? 60 : 0"})),
                aliases
            )
            .unwrap(),
            Some(json!({"run": "event.data.plan == 'pro' ? 60 : 0"}))
        );
        assert!(parse_priority(Some(&json!({"run": "event.data.id +"})), aliases).is_err());
        assert!(parse_priority(Some(&json!({"run": ""})), aliases).is_err());
        assert!(parse_priority(Some(&json!({"run": 5})), aliases).is_err());
        assert!(parse_priority(Some(&json!("5")), aliases).is_err());
    }

    #[test]
    fn run_priority_factor_follows_go_bounds_and_types() {
        let event = json!({"data": {"plan": "pro", "n": 99999, "text": "x"}});
        let factor = |run: &str| run_priority_factor(Some(run), &event);
        assert_eq!(run_priority_factor(None, &event), 0);
        assert_eq!(factor("event.data.plan == 'pro' ? 60 : 0"), 60);
        assert_eq!(factor("event.data.plan == 'free' ? 60 : -5"), -5);
        // Clamped to +-12 hours.
        assert_eq!(factor("event.data.n"), 43_200);
        assert_eq!(factor("-100000"), -43_200);
        // A non-integer or failing expression is no priority (Go ignores the error).
        assert_eq!(factor("event.data.text"), 0);
        assert_eq!(factor("2.5"), 0);
        assert_eq!(factor("event.data.missing"), 0);
    }

    #[test]
    fn concurrency_accepts_number_object_and_array_forms() {
        assert_eq!(
            parse_concurrency(Some(&json!(5)), aliases).unwrap(),
            Some(json!([{"limit": 5, "scope": "fn"}]))
        );
        let keyed = parse_concurrency(
            Some(&json!({"limit": 2, "key": "event.data.user", "scope": "Env"})),
            aliases,
        )
        .unwrap()
        .unwrap();
        assert_eq!(keyed[0]["scope"], "env");
        assert_eq!(keyed[0]["hash"], xxhash36("event.data.user"));
        // Sorted by increasing limit, as Go does.
        let both = parse_concurrency(
            Some(&json!([
                {"limit": 9},
                {"limit": 1, "key": "event.data.a", "scope": "account"}
            ])),
            aliases,
        )
        .unwrap()
        .unwrap();
        assert_eq!(both[0]["limit"], 1);
        assert_eq!(both[1]["limit"], 9);
    }

    #[test]
    fn concurrency_validation_follows_go() {
        let rejected = |value: Value| parse_concurrency(Some(&value), aliases).unwrap_err();
        // More than consts.MaxConcurrencyLimits.
        rejected(json!([{"limit": 1}, {"limit": 2}, {"limit": 3}]));
        // env and account scopes need a key.
        rejected(json!({"limit": 1, "scope": "env"}));
        // Unknown scope, wrong types, unsupported key syntax, semaphores.
        rejected(json!({"limit": 1, "scope": "galaxy"}));
        rejected(json!({"limit": "1"}));
        rejected(json!({"limit": 1, "key": "size(event.data.a)"}));
        rejected(json!({"fn": [{"limit": 1}]}));
        assert_eq!(parse_concurrency(Some(&Value::Null), aliases), Ok(None));
    }

    #[test]
    fn rate_limit_registration_follows_go_is_valid() {
        let ok = parse_rate_limit(
            Some(&json!({"limit": 3, "period": "1m", "key": "event.data.user"})),
            aliases,
        )
        .unwrap();
        assert_eq!(
            ok,
            Some(json!({"limit": 3, "period": "1m", "key": "event.data.user"}))
        );
        let rejected = |value: Value| parse_rate_limit(Some(&value), aliases).unwrap_err();
        rejected(json!({}));
        rejected(json!({"limit": 0, "period": "1m"}));
        rejected(json!({"limit": -1, "period": "1m"}));
        rejected(json!({"limit": 1}));
        rejected(json!({"limit": 1, "period": "soon"}));
        // More than consts.FunctionIdempotencyPeriod.
        rejected(json!({"limit": 1, "period": "25h"}));
        rejected(json!({"limit": 1, "period": "1m", "key": "size(event.data.a)"}));
        assert!(parse_rate_limit(Some(&json!({"limit": 1, "period": "24h"})), aliases).is_ok());
    }

    #[test]
    fn throttle_registration_follows_go_unmarshal() {
        // A limit of zero is one; the minimum period is one second.
        assert_eq!(
            parse_throttle(Some(&json!({"limit": 0, "period": "10s"})), aliases).unwrap(),
            Some(json!({"limit": 1, "period": "10s", "burst": 0}))
        );
        let rejected = |value: Value| parse_throttle(Some(&value), aliases).unwrap_err();
        rejected(json!({}));
        rejected(json!({"limit": 1, "period": "500ms"}));
        rejected(json!({"limit": 1, "period": "x"}));
        rejected(json!({"limit": 1, "period": "1s", "burst": -1}));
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
        // `false` means not rate limited; a missing field cannot be evaluated.
        let skipped =
            RateLimit::from_config(&json!({"limit": 1, "period": "1m", "key": "event.data.skip"}))
                .unwrap();
        assert_eq!(skipped.key("fn-1", &event), Ok(None));
        let missing =
            RateLimit::from_config(&json!({"limit": 1, "period": "1m", "key": "event.data.nope"}))
                .unwrap();
        assert_eq!(missing.key("fn-1", &event), Err(()));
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
