use std::{collections::HashMap, sync::Arc};

use tokio::sync::RwLock;

const DEFAULT_STEP_LIMIT: i64 = 1_000; // Go consts.DefaultMaxStepLimit
const DEFAULT_STATE_SIZE_LIMIT: i64 = native_step_state::DEFAULT_MAX_STATE as i64;

/// Per-function dev-server overrides for the Go `/fn/*-limit` controls.
#[derive(Default)]
pub(crate) struct RunLimitOverrides {
    step: RwLock<HashMap<String, i64>>,
    state_size: RwLock<HashMap<String, i64>>,
}

impl RunLimitOverrides {
    pub(crate) async fn step_limit(&self, function_id: &str) -> i64 {
        let limit = self
            .step
            .read()
            .await
            .get(function_id)
            .copied()
            .unwrap_or(DEFAULT_STEP_LIMIT);
        if limit == 0 {
            DEFAULT_STEP_LIMIT
        } else {
            limit
        }
    }

    pub(crate) async fn state_size_limit(&self, function_id: &str) -> i64 {
        let limit = self
            .state_size
            .read()
            .await
            .get(function_id)
            .copied()
            .unwrap_or(DEFAULT_STATE_SIZE_LIMIT);
        if limit == 0 {
            DEFAULT_STATE_SIZE_LIMIT
        } else {
            limit
        }
    }

    pub(crate) async fn set_step_limit(&self, function_id: String, limit: i64) {
        self.step.write().await.insert(function_id, limit);
    }

    pub(crate) async fn remove_step_limit(&self, function_id: &str) -> bool {
        self.step.write().await.remove(function_id).is_some()
    }

    pub(crate) async fn set_state_size_limit(&self, function_id: String, limit: i64) {
        self.state_size.write().await.insert(function_id, limit);
    }

    pub(crate) async fn remove_state_size_limit(&self, function_id: &str) -> bool {
        self.state_size.write().await.remove(function_id).is_some()
    }
}

pub(crate) type SharedRunLimitOverrides = Arc<RunLimitOverrides>;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RunLimitFailure {
    pub(crate) error: String,
    pub(crate) name: &'static str,
    pub(crate) message: String,
}

pub(crate) fn step_limit_failure(completed_step_count: i64, limit: i64) -> Option<RunLimitFailure> {
    if limit <= 0 || completed_step_count < limit {
        return None;
    }
    Some(RunLimitFailure {
        error: "function has too many steps".into(),
        name: "InngestErrFunctionOverflowed",
        message: format!("The function run exceeded the step limit of {limit} steps."),
    })
}

pub(crate) fn state_size_limit_failure(
    effective_state_size: usize,
    limit: i64,
) -> Option<RunLimitFailure> {
    if (effective_state_size as i128) <= (limit as i128) {
        return None;
    }
    let name = "InngestErrStateOverflowed";
    let message = format!("The function run exceeded the state size limit of {limit} bytes.");
    Some(RunLimitFailure {
        error: format!("{name}: {message}"),
        name,
        message,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_limit_failure_matches_go_completed_step_count_boundary() {
        assert!(step_limit_failure(0, 1).is_none());
        assert!(step_limit_failure(1, 1).is_some_and(|failure| {
            failure.error == "function has too many steps"
                && failure.name == "InngestErrFunctionOverflowed"
                && failure.message == "The function run exceeded the step limit of 1 steps."
        }));
        assert!(step_limit_failure(10_000, -1).is_none());
    }

    #[test]
    fn step_limit_uses_metadata_counter_when_it_differs_from_stack_length() {
        // The Go validator reads Metrics.StepCount. Keep this deliberately
        // inconsistent fixture so callers cannot accidentally substitute the
        // visible stack length for the authoritative counter.
        let metadata = native_step_state::run_state::RunMetadata {
            identifier: Default::default(),
            status: 0,
            state_size: 0,
            event_size: 0,
            step_count: 2,
            metadata_size: 0,
            version: 1,
            request_version: 1,
            context: None,
            force_step_plan: false,
            span_id: String::new(),
            started_at_ms: 0,
            scheduled_at_ms: 0,
            has_ai: false,
            stack: vec!["one".into()],
        };
        assert!(step_limit_failure(metadata.step_count, 2).is_some());
        assert!(step_limit_failure(metadata.stack.len() as i64, 2).is_none());
    }

    #[test]
    fn state_limit_failure_matches_go_strict_size_boundary() {
        assert!(state_size_limit_failure(3, 3).is_none());
        assert!(state_size_limit_failure(4, 3).is_some_and(|failure| {
            failure.error
                == "InngestErrStateOverflowed: The function run exceeded the state size limit of 3 bytes."
                && failure.name == "InngestErrStateOverflowed"
                && failure.message == "The function run exceeded the state size limit of 3 bytes."
        }));
        assert!(state_size_limit_failure(0, -1).is_some());
    }

    #[tokio::test]
    async fn defaults_and_function_overrides_are_independent() {
        let limits = RunLimitOverrides::default();
        assert_eq!(limits.step_limit("fn-a").await, DEFAULT_STEP_LIMIT);
        assert_eq!(
            limits.state_size_limit("fn-a").await,
            DEFAULT_STATE_SIZE_LIMIT
        );

        limits.set_step_limit("fn-a".into(), 1).await;
        limits.set_state_size_limit("fn-b".into(), 2).await;
        limits.set_step_limit("fn-zero".into(), 0).await;
        limits.set_state_size_limit("fn-zero".into(), 0).await;
        limits.set_step_limit("fn-negative".into(), -1).await;
        limits.set_state_size_limit("fn-negative".into(), -1).await;
        assert_eq!(limits.step_limit("fn-a").await, 1);
        assert_eq!(limits.step_limit("fn-b").await, DEFAULT_STEP_LIMIT);
        assert_eq!(
            limits.state_size_limit("fn-a").await,
            DEFAULT_STATE_SIZE_LIMIT
        );
        assert_eq!(limits.state_size_limit("fn-b").await, 2);
        assert_eq!(limits.step_limit("fn-zero").await, DEFAULT_STEP_LIMIT);
        assert_eq!(
            limits.state_size_limit("fn-zero").await,
            DEFAULT_STATE_SIZE_LIMIT
        );
        assert_eq!(limits.step_limit("fn-negative").await, -1);
        assert_eq!(limits.state_size_limit("fn-negative").await, -1);
        assert!(limits.remove_step_limit("fn-a").await);
        assert!(!limits.remove_step_limit("fn-a").await);
        assert_eq!(limits.step_limit("fn-a").await, DEFAULT_STEP_LIMIT);
    }
}
