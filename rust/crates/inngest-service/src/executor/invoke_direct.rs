//! Durable direct-executor boundary for `step.invoke`.
//!
//! The caller pause and timeout stay in Valkey. The publisher stores the
//! invocation event and child schedule atomically in SQLite, keyed by the
//! deterministic pause ID. Completion lookup reads stored function.finished
//! events and returns their persisted receipt time to the executor.

use sdk_transport::invoke::InvokePayload;
use serde_json::Value;
use sqlx::SqlitePool;
use std::fmt;

pub const FUNCTION_FINISHED: &str = "inngest/function.finished";

/// Immutable invocation inputs captured from the persisted Valkey pause.
/// `receipt_at_ms` comes from that pause's `created_at`, so a response retry
/// does not stamp a new invocation event with a later clock value.
#[derive(Clone, Debug, PartialEq)]
pub struct InvokePublication {
    pub dedupe_key: String,
    pub run_id: String,
    pub step_id: String,
    /// Zero-based function queue attempt on which the invoke step ran.
    pub function_attempt: u32,
    pub function_id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub source_app_id: String,
    pub source_function_version: i64,
    pub target_function_id: String,
    pub correlation_id: String,
    pub expires_at_ms: i64,
    pub group_id: String,
    pub display_name: String,
    pub payload: InvokePayload,
    pub receipt_at_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvokePublishOutcome {
    Published,
    AlreadyPublished,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InvokePublishError {
    /// The caller did not provide the direct publisher required by this path.
    Unavailable(String),
    /// Transient storage error; retry without consuming a function attempt.
    Retryable(String),
    /// A durable key exists with different immutable input.
    Conflict(String),
}

impl fmt::Display for InvokePublishError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(message) | Self::Retryable(message) | Self::Conflict(message) => {
                formatter.write_str(message)
            }
        }
    }
}

/// Explicit publisher dependency for the direct executor. Implementations
/// must make publication retry-safe for `dedupe_key` and reject key reuse
/// when the immutable invocation input differs.
#[allow(async_fn_in_trait)]
pub trait InvokePublisher: Send + Sync {
    /// False means the caller deliberately has no publisher configured. The
    /// executor checks this before it writes invoke pause or queue state.
    fn available(&self) -> bool {
        true
    }

    async fn publish(
        &self,
        publication: &InvokePublication,
    ) -> Result<InvokePublishOutcome, InvokePublishError>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct InvokeCompletion {
    /// Go `Event.Map()` as reconstructed from the durable SQLite event row.
    pub event: Value,
    /// Stored internal ULID, useful to callers that need event identity.
    pub internal_id: String,
    /// SQLite receipt time, distinct from the event's own `ts`.
    pub received_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvokeCompletionBridgeError(pub String);

impl fmt::Display for InvokeCompletionBridgeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for InvokeCompletionBridgeError {}

/// Durable lookup boundary for invoke completion. A missing row is not an
/// error; a caller may poll again after the child finishes.
#[allow(async_fn_in_trait)]
pub trait InvokeCompletionBridge: Send + Sync {
    async fn find_completion(
        &self,
        account_id: &str,
        workspace_id: &str,
        correlation_id: &str,
    ) -> Result<Option<InvokeCompletion>, InvokeCompletionBridgeError>;
}

/// SQLite publisher paired with a direct executor. It uses the existing
/// `events` receipt and schedule outbox; it never creates or consumes SQL
/// `native_pauses` for the source invoke.
#[derive(Clone)]
pub struct SqliteInvokePublisher {
    pool: SqlitePool,
}

impl SqliteInvokePublisher {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

impl InvokePublisher for SqliteInvokePublisher {
    async fn publish(
        &self,
        publication: &InvokePublication,
    ) -> Result<InvokePublishOutcome, InvokePublishError> {
        crate::intake::publish_direct_step_invoke(&self.pool, publication)
            .await
            .map_err(|error| {
                let message = error.message.to_string();
                if error.status == 409 {
                    InvokePublishError::Conflict(message)
                } else {
                    InvokePublishError::Retryable(message)
                }
            })
    }
}

/// SQLite completion lookup over stored function.finished events.
#[derive(Clone)]
pub struct SqliteInvokeCompletionBridge {
    pool: SqlitePool,
}

impl SqliteInvokeCompletionBridge {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

impl InvokeCompletionBridge for SqliteInvokeCompletionBridge {
    async fn find_completion(
        &self,
        account_id: &str,
        workspace_id: &str,
        correlation_id: &str,
    ) -> Result<Option<InvokeCompletion>, InvokeCompletionBridgeError> {
        crate::intake::find_invoke_completion(&self.pool, account_id, workspace_id, correlation_id)
            .await
            .map_err(|error| InvokeCompletionBridgeError(error.message.to_string()))
    }
}
