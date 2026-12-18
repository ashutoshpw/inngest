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
fn display_value(value: &Value) -> String {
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

struct Limit {
    limit: i64,
    scope: Scope,
    key: Option<Expression>,
}

/// The flow-control part of a registered function's config.
#[derive(Default)]
struct FlowConfig {
    concurrency: Vec<Limit>,
}

impl FlowConfig {
    fn from_function_config(config: &Value) -> Self {
        let mut flow = Self::default();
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

impl ClaimGate for FlowGate {
    async fn admits(
        &mut self,
        queue: &mut QueueClient,
        candidate: &QueueCandidate,
    ) -> Result<bool, ScheduleError> {
        let buckets = self
            .buckets_of(candidate.function_id(), candidate.run_id())
            .await?;
        if buckets.is_empty() {
            return Ok(true);
        }
        let counts = self.counts(queue).await?;
        Ok(buckets
            .iter()
            .all(|(bucket, limit)| counts.get(bucket).copied().unwrap_or(0) < *limit))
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
