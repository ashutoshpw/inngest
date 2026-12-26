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

#[cfg(test)]
mod tests {
    use super::*;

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
