//! Wait, invoke, signal, and cancellation pause CRUD on Go's Lua scripts and
//! key layout, ported from `pkg/execution/state/redis_state/pause_store.go`.
//! The Go `savePause.lua` and `deletePause.lua` scripts are copied by build.rs.
//! Pause block storage and worker cutover are intentionally outside this store.

use crate::run_state::STATE_DEFAULT_KEY;
use chrono::{DateTime, SecondsFormat, Utc};
use redis::{Script, aio::ConnectionLike};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::LazyLock;

static SAVE_PAUSE: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!(concat!(env!("OUT_DIR"), "/savePause.lua"))));
static DIRECT_SAVE_PAUSE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(include_str!(concat!(
        env!("OUT_DIR"),
        "/directSavePause.lua"
    )))
});
static DELETE_PAUSE: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!(concat!(env!("OUT_DIR"), "/deletePause.lua"))));
static DIRECT_DELETE_PAUSE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(include_str!(concat!(
        env!("OUT_DIR"),
        "/directDeletePause.lua"
    )))
});
const ZERO_CREATED_AT: &str = "0001-01-01T00:00:00Z";

fn zero_created_at() -> String {
    ZERO_CREATED_AT.to_owned()
}

/// A Go `state.PauseIdentifier` in its persisted JSON form.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PauseIdentifier {
    #[serde(rename = "runID")]
    pub run_id: String,
    #[serde(rename = "wID")]
    pub function_id: String,
    #[serde(rename = "aID")]
    pub account_id: String,
}

/// Go `state.Pause`, including its persisted JSON field names and omission
/// rules. `expires_ms` is Go `state.Time` (Unix milliseconds); `created_at`
/// is Go `time.Time`'s RFC3339 JSON form. Metadata is always serialized, with
/// `null` representing Go's nil map.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Pause {
    #[serde(rename = "id")]
    pub id: String,
    #[serde(rename = "wsID")]
    pub workspace_id: String,
    #[serde(rename = "identifier")]
    pub identifier: PauseIdentifier,
    #[serde(rename = "outgoing")]
    pub outgoing: String,
    #[serde(rename = "incoming")]
    pub incoming: String,
    #[serde(rename = "stepName")]
    pub step_name: String,
    #[serde(default, rename = "opcode", skip_serializing_if = "Option::is_none")]
    pub opcode: Option<String>,
    /// Unix milliseconds, matching Go `state.Time`.
    #[serde(rename = "expires")]
    pub expires_ms: i64,
    #[serde(default, rename = "event", skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    #[serde(
        default,
        rename = "expression",
        skip_serializing_if = "Option::is_none"
    )]
    pub expression: Option<String>,
    #[serde(default, rename = "icID", skip_serializing_if = "Option::is_none")]
    pub invoke_correlation_id: Option<String>,
    #[serde(default, rename = "itFnID", skip_serializing_if = "Option::is_none")]
    pub invoke_target_fn_id: Option<String>,
    #[serde(default, rename = "signalID", skip_serializing_if = "Option::is_none")]
    pub signal_id: Option<String>,
    /// Go excludes this control field from JSON and passes it to savePause.lua.
    #[serde(skip)]
    pub replace_signal_on_conflict: bool,
    #[serde(default, rename = "onTimeout", skip_serializing_if = "is_false")]
    pub on_timeout: bool,
    #[serde(default, rename = "dataKey", skip_serializing_if = "String::is_empty")]
    pub data_key: String,
    #[serde(default, rename = "cancel", skip_serializing_if = "is_false")]
    pub cancel: bool,
    #[serde(default, rename = "maxAtts", skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<i64>,
    #[serde(rename = "groupID")]
    pub group_id: String,
    #[serde(default, rename = "tID", skip_serializing_if = "Option::is_none")]
    pub triggering_event_id: Option<String>,
    #[serde(default, rename = "Metadata", alias = "metadata")]
    pub metadata: Value,
    #[serde(default, rename = "pm", skip_serializing_if = "Option::is_none")]
    pub parallel_mode: Option<String>,
    #[serde(default, rename = "pck", skip_serializing_if = "String::is_empty")]
    pub parallel_coalesce_key: String,
    #[serde(default = "zero_created_at", rename = "ca")]
    pub created_at: String,
}

fn is_false(value: &bool) -> bool {
    !value
}

impl Default for Pause {
    fn default() -> Self {
        Self {
            id: String::new(),
            workspace_id: String::new(),
            identifier: PauseIdentifier::default(),
            outgoing: String::new(),
            incoming: String::new(),
            step_name: String::new(),
            opcode: None,
            expires_ms: 0,
            event: None,
            expression: None,
            invoke_correlation_id: None,
            invoke_target_fn_id: None,
            signal_id: None,
            replace_signal_on_conflict: false,
            on_timeout: false,
            data_key: String::new(),
            cancel: false,
            max_attempts: None,
            group_id: String::new(),
            triggering_event_id: None,
            metadata: Value::Null,
            parallel_mode: None,
            parallel_coalesce_key: String::new(),
            created_at: zero_created_at(),
        }
    }
}

/// Go's unsharded pause key generator. All pause keys deliberately share the
/// `{prefix}` Redis hash tag, including invoke and signal correlation maps.
#[derive(Debug, Clone)]
pub struct PauseKeys {
    pub prefix: String,
}

impl Default for PauseKeys {
    fn default() -> Self {
        Self {
            prefix: STATE_DEFAULT_KEY.into(),
        }
    }
}

impl PauseKeys {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
        }
    }

    fn tag(&self) -> String {
        format!("{{{}}}", self.prefix)
    }

    pub fn pause(&self, pause_id: &str) -> String {
        format!("{}:pauses:{pause_id}", self.tag())
    }

    pub fn global_pause_index(&self) -> String {
        format!("{}:pauses-idx", self.tag())
    }

    pub fn run_pauses(&self, run_id: &str) -> String {
        format!("{}:pr:{run_id}", self.tag())
    }

    /// Direct-only terminal fence in the pause keyspace.
    pub fn run_fence(&self, run_id: &str) -> String {
        format!("{}:direct-fence:{run_id}", self.tag())
    }

    pub fn pause_event(&self, workspace_id: &str, event: &str) -> String {
        format!("{}:pause-events:{workspace_id}:{event}", self.tag())
    }

    pub fn pause_index(&self, kind: &str, workspace_id: &str, event: &str) -> String {
        let event = if event.is_empty() { "-" } else { event };
        format!("{}:pause-idx:{kind}:{workspace_id}:{event}", self.tag())
    }

    pub fn pause_block_index(&self, pause_id: &str) -> String {
        format!("{}:pause-block:{pause_id}", self.tag())
    }

    pub fn invoke(&self, workspace_id: &str) -> String {
        format!("{}:invoke:{workspace_id}", self.tag())
    }

    pub fn signal(&self, workspace_id: &str) -> String {
        format!("{}:signal:{workspace_id}", self.tag())
    }
}

#[derive(Debug)]
pub enum PauseStoreError {
    Redis(redis::RedisError),
    /// Direct-only per-run mutation fence is installed.
    Fenced,
    AlreadyExists,
    SignalConflict,
    NotInBuffer,
    Invalid(String),
}

impl std::fmt::Display for PauseStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Redis(error) => write!(f, "pause store: {error}"),
            Self::Fenced => f.write_str("pause store: run is fenced"),
            Self::AlreadyExists => f.write_str("pause already exists"),
            Self::SignalConflict => f.write_str("signal already has a pause"),
            Self::NotInBuffer => f.write_str("pause not in buffer"),
            Self::Invalid(detail) => write!(f, "pause store: {detail}"),
        }
    }
}

impl std::error::Error for PauseStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Redis(error) => Some(error),
            _ => None,
        }
    }
}

impl From<redis::RedisError> for PauseStoreError {
    fn from(error: redis::RedisError) -> Self {
        Self::Redis(error)
    }
}

fn invalid(context: &str) -> impl Fn(serde_json::Error) -> PauseStoreError + '_ {
    move |error| PauseStoreError::Invalid(format!("{context}: {error}"))
}

fn created_at_seconds(value: &str) -> Result<i64, PauseStoreError> {
    if value.is_empty() || value == ZERO_CREATED_AT {
        return Ok(Utc::now().timestamp());
    }
    DateTime::parse_from_rfc3339(value)
        .map(|timestamp| timestamp.timestamp())
        .map_err(|error| PauseStoreError::Invalid(format!("createdAt: {error}")))
}

fn now_rfc3339() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn decode_pause(raw: &str) -> Result<Pause, PauseStoreError> {
    serde_json::from_str(raw).map_err(invalid("stored pause"))
}

#[derive(Clone)]
pub struct PauseStore<C> {
    connection: C,
    keys: PauseKeys,
    direct_fence: bool,
}

impl<C> PauseStore<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    pub fn new(connection: C, keys: PauseKeys) -> Self {
        Self {
            connection,
            keys,
            direct_fence: false,
        }
    }

    /// Constructs a direct-owner pause store whose save/resume-delete scripts
    /// atomically honor `mark_run_fenced` markers.
    pub fn new_direct(connection: C, keys: PauseKeys) -> Self {
        Self {
            connection,
            keys,
            direct_fence: true,
        }
    }

    pub fn keys(&self) -> &PauseKeys {
        &self.keys
    }

    pub async fn mark_run_fenced(
        &self,
        run_id: &str,
        ttl: std::time::Duration,
    ) -> Result<(), PauseStoreError> {
        let ttl_ms = i64::try_from(ttl.as_millis())
            .map_err(|_| PauseStoreError::Invalid("run fence TTL is too large".into()))?;
        if ttl_ms <= 0 {
            return Err(PauseStoreError::Invalid(
                "run fence TTL must be positive".into(),
            ));
        }
        let mut connection = self.connection.clone();
        redis::cmd("SET")
            .arg(self.keys.run_fence(run_id))
            .arg("1")
            .arg("PX")
            .arg(ttl_ms)
            .query_async::<()>(&mut connection)
            .await?;
        Ok(())
    }

    pub async fn run_is_fenced(&self, run_id: &str) -> Result<bool, PauseStoreError> {
        let mut connection = self.connection.clone();
        let exists: i64 = redis::cmd("EXISTS")
            .arg(self.keys.run_fence(run_id))
            .query_async(&mut connection)
            .await?;
        Ok(exists != 0)
    }

    /// Go `PauseStore.SavePause`, including CreatedAt stamping, the ten-minute
    /// post-expiry retention and the signal-replacement behavior in savePause.
    pub async fn save(&self, mut pause: Pause) -> Result<i64, PauseStoreError> {
        if pause.created_at.is_empty() || pause.created_at == ZERO_CREATED_AT {
            pause.created_at = now_rfc3339();
        }
        let created_at_unix_seconds = created_at_seconds(&pause.created_at)?;
        let now_ms = Utc::now().timestamp_millis();
        let extended_expiry_seconds = pause
            .expires_ms
            .saturating_add(10 * 60 * 1000)
            .saturating_sub(now_ms)
            / 1000;
        let raw = serde_json::to_string(&pause).map_err(invalid("encode pause"))?;

        // Go indexes invoke pauses by correlation ID, not event name.
        let event_index = if pause.event.is_some()
            && pause
                .invoke_correlation_id
                .as_deref()
                .is_none_or(str::is_empty)
        {
            pause.event.as_deref().unwrap_or_default()
        } else {
            ""
        };
        let keys = [
            self.keys.pause(&pause.id),
            self.keys.pause_event(&pause.workspace_id, event_index),
            self.keys.invoke(&pause.workspace_id),
            self.keys.signal(&pause.workspace_id),
            self.keys
                .pause_index("add", &pause.workspace_id, event_index),
            self.keys
                .pause_index("exp", &pause.workspace_id, event_index),
            self.keys.run_pauses(&pause.identifier.run_id),
            self.keys.global_pause_index(),
        ];
        let mut connection = self.connection.clone();
        let script = if self.direct_fence {
            &*DIRECT_SAVE_PAUSE
        } else {
            &*SAVE_PAUSE
        };
        let mut invocation = script.prepare_invoke();
        for key in &keys {
            invocation.key(key);
        }
        if self.direct_fence {
            invocation.key(self.keys.run_fence(&pause.identifier.run_id));
        }
        let status: i64 = invocation
            .arg(raw)
            .arg(&pause.id)
            .arg(event_index)
            .arg(pause.invoke_correlation_id.as_deref().unwrap_or_default())
            .arg(pause.signal_id.as_deref().unwrap_or_default())
            .arg(extended_expiry_seconds)
            .arg(created_at_unix_seconds)
            .arg(u8::from(pause.replace_signal_on_conflict))
            .invoke_async(&mut connection)
            .await
            .map_err(|error| {
                if error.to_string().contains("ErrSignalConflict") {
                    PauseStoreError::SignalConflict
                } else {
                    PauseStoreError::Redis(error)
                }
            })?;
        if status == -1 {
            return Err(PauseStoreError::AlreadyExists);
        }
        if status == -2 && self.direct_fence {
            return Err(PauseStoreError::Fenced);
        }
        Ok(status)
    }

    /// Go `PauseStore.PauseByID`. Expired pauses stay readable until their
    /// extended Redis TTL expires so timeout processing can still inspect them.
    pub async fn by_id(&self, pause_id: &str) -> Result<Option<Pause>, PauseStoreError> {
        let mut connection = self.connection.clone();
        let raw: Option<String> = redis::cmd("GET")
            .arg(self.keys.pause(pause_id))
            .query_async(&mut connection)
            .await?;
        raw.as_deref().map(decode_pause).transpose()
    }

    /// Go `PauseStore.PauseByInvokeCorrelationID`.
    pub async fn by_invoke_correlation_id(
        &self,
        workspace_id: &str,
        correlation_id: &str,
    ) -> Result<Option<Pause>, PauseStoreError> {
        let pause_id = self
            .correlation_pause_id(&self.keys.invoke(workspace_id), correlation_id)
            .await?;
        match pause_id {
            Some(pause_id) => self.by_id(&pause_id).await,
            None => Ok(None),
        }
    }

    /// Go `PauseStore.PauseBySignalID`.
    pub async fn by_signal_id(
        &self,
        workspace_id: &str,
        signal_id: &str,
    ) -> Result<Option<Pause>, PauseStoreError> {
        let pause_id = self
            .correlation_pause_id(&self.keys.signal(workspace_id), signal_id)
            .await?;
        match pause_id {
            Some(pause_id) => self.by_id(&pause_id).await,
            None => Ok(None),
        }
    }

    async fn correlation_pause_id(
        &self,
        key: &str,
        correlation_id: &str,
    ) -> Result<Option<String>, PauseStoreError> {
        let mut connection = self.connection.clone();
        Ok(redis::cmd("HGET")
            .arg(key)
            .arg(correlation_id)
            .query_async(&mut connection)
            .await?)
    }

    /// Go's buffered `PausesByEvent`: values are full Pause JSON from the
    /// event hash. Order is intentionally unspecified, as in Go.
    pub async fn by_event(
        &self,
        workspace_id: &str,
        event: &str,
    ) -> Result<Vec<Pause>, PauseStoreError> {
        let mut connection = self.connection.clone();
        let raw: Vec<String> = redis::cmd("HVALS")
            .arg(self.keys.pause_event(workspace_id, event))
            .query_async(&mut connection)
            .await?;
        raw.iter().map(|value| decode_pause(value)).collect()
    }

    /// Loads pause IDs from Go's event/add-time index since a unix-second
    /// cursor, then MGETs payloads in the same order. Older payloads without
    /// `ca` inherit the index score, like Go's key iterator.
    pub async fn by_event_since(
        &self,
        workspace_id: &str,
        event: &str,
        since_unix_seconds: i64,
    ) -> Result<Vec<Pause>, PauseStoreError> {
        let index = self.keys.pause_index("add", workspace_id, event);
        let mut connection = self.connection.clone();
        let indexed: Vec<(String, f64)> = redis::cmd("ZRANGEBYSCORE")
            .arg(index)
            .arg(since_unix_seconds)
            .arg("+inf")
            .arg("WITHSCORES")
            .query_async(&mut connection)
            .await?;
        if indexed.is_empty() {
            return Ok(Vec::new());
        }
        let keys: Vec<String> = indexed
            .iter()
            .map(|(pause_id, _)| self.keys.pause(pause_id))
            .collect();
        let raw: Vec<Option<String>> = redis::cmd("MGET")
            .arg(keys)
            .query_async(&mut connection)
            .await?;
        indexed
            .iter()
            .zip(raw)
            .filter_map(|((_, score), value)| value.map(|raw| (raw, *score as i64)))
            .map(|(raw, score)| {
                let mut pause = decode_pause(&raw)?;
                if pause.created_at.is_empty() || pause.created_at == ZERO_CREATED_AT {
                    pause.created_at = DateTime::from_timestamp(score, 0)
                        .ok_or_else(|| {
                            PauseStoreError::Invalid(format!("pause index timestamp: {score}"))
                        })?
                        .to_rfc3339_opts(SecondsFormat::AutoSi, true);
                }
                Ok(pause)
            })
            .collect()
    }

    /// Go `PauseStore.PauseIDsForRun` (the backing structure is a Redis set).
    pub async fn ids_for_run(&self, run_id: &str) -> Result<Vec<String>, PauseStoreError> {
        let mut connection = self.connection.clone();
        Ok(redis::cmd("SMEMBERS")
            .arg(self.keys.run_pauses(run_id))
            .query_async(&mut connection)
            .await?)
    }

    pub async fn event_has_pauses(
        &self,
        workspace_id: &str,
        event: &str,
    ) -> Result<bool, PauseStoreError> {
        let mut connection = self.connection.clone();
        let exists: bool = redis::cmd("EXISTS")
            .arg(self.keys.pause_event(workspace_id, event))
            .query_async(&mut connection)
            .await?;
        Ok(exists)
    }

    pub async fn event_pause_count(
        &self,
        workspace_id: &str,
        event: &str,
    ) -> Result<i64, PauseStoreError> {
        let mut connection = self.connection.clone();
        Ok(redis::cmd("HLEN")
            .arg(self.keys.pause_event(workspace_id, event))
            .query_async(&mut connection)
            .await?)
    }

    pub async fn created_at_unix_seconds(
        &self,
        workspace_id: &str,
        event: &str,
        pause_id: &str,
    ) -> Result<Option<i64>, PauseStoreError> {
        let mut connection = self.connection.clone();
        let score: Option<f64> = redis::cmd("ZSCORE")
            .arg(self.keys.pause_index("add", workspace_id, event))
            .arg(pause_id)
            .query_async(&mut connection)
            .await?;
        Ok(score.map(|value| value as i64))
    }

    /// Go `PauseStore.DeletePause`. R038 block indexing is not active here, so
    /// the fourth argument is always empty and the Go script removes the pause
    /// from its run set.
    pub async fn delete(&self, pause: &Pause) -> Result<(), PauseStoreError> {
        self.delete_inner(pause, self.direct_fence).await
    }

    /// Intentional terminal cleanup bypass. Resume paths must use `delete`,
    /// which is atomically fenced for direct-owner stores.
    pub async fn delete_for_cleanup(&self, pause: &Pause) -> Result<(), PauseStoreError> {
        self.delete_inner(pause, false).await
    }

    async fn delete_inner(&self, pause: &Pause, apply_fence: bool) -> Result<(), PauseStoreError> {
        let event_key_name = pause.event.as_deref().unwrap_or("-");
        let event_index = if pause.event.is_some()
            && pause
                .invoke_correlation_id
                .as_deref()
                .is_none_or(str::is_empty)
        {
            pause.event.as_deref().unwrap_or_default()
        } else {
            ""
        };
        let keys = [
            self.keys.pause(&pause.id),
            self.keys.pause_event(&pause.workspace_id, event_key_name),
            self.keys.invoke(&pause.workspace_id),
            self.keys.signal(&pause.workspace_id),
            self.keys
                .pause_index("add", &pause.workspace_id, event_index),
            self.keys
                .pause_index("exp", &pause.workspace_id, event_index),
            self.keys.run_pauses(&pause.identifier.run_id),
            self.keys.global_pause_index(),
            self.keys.pause_block_index(&pause.id),
        ];
        let mut connection = self.connection.clone();
        let script = if apply_fence {
            &*DIRECT_DELETE_PAUSE
        } else {
            &*DELETE_PAUSE
        };
        let mut invocation = script.prepare_invoke();
        for key in &keys {
            invocation.key(key);
        }
        if apply_fence {
            invocation.key(self.keys.run_fence(&pause.identifier.run_id));
        }
        let status: i64 = invocation
            .arg(&pause.id)
            .arg(pause.invoke_correlation_id.as_deref().unwrap_or_default())
            .arg(pause.signal_id.as_deref().unwrap_or_default())
            .arg("")
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(()),
            1 => Err(PauseStoreError::NotInBuffer),
            2 if apply_fence => Err(PauseStoreError::Fenced),
            other => Err(PauseStoreError::Invalid(format!(
                "unknown deletePause reply {other}"
            ))),
        }
    }

    /// Intentional terminal cleanup: delete each still-present payload, then
    /// remove the run index even if a payload's TTL already elapsed. Resume
    /// paths use the per-pause `delete` method and honor the direct fence.
    pub async fn delete_for_run(&self, run_id: &str) -> Result<(), PauseStoreError> {
        let ids = self.ids_for_run(run_id).await?;
        for id in ids {
            if let Some(pause) = self.by_id(&id).await? {
                self.delete(&pause).await?;
            }
        }
        self.delete_run_index(run_id).await
    }

    pub async fn delete_run_index(&self, run_id: &str) -> Result<(), PauseStoreError> {
        let mut connection = self.connection.clone();
        let _: i64 = redis::cmd("DEL")
            .arg(self.keys.run_pauses(run_id))
            .query_async(&mut connection)
            .await?;
        Ok(())
    }
}
