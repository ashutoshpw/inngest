//! Independent read-only B recovery. Proof construction is private and binds the
//! complete canonical bytes. A service adapter must additionally bind the original
//! SQL snapshot/revision; these proofs do not grant a send or HTTP permission.
use crate::{
    operation::StoredOperation,
    queue::{OperationResult, PreparedQueueOperation, valid_result},
    schedule::{ScheduleClient, ScheduleError, ScheduleStoreConfig},
};
use std::time::Duration;

pub(crate) const LUA: &str = concat!(
    include_str!("lua/owner_lineage.lua"),
    "\n",
    include_str!("lua/operation_snapshot.lua"),
    "\n",
    include_str!("lua/continuation.lua"),
    "\n",
    include_str!("lua/retry.lua"),
    "\n",
    include_str!("lua/terminal_intent.lua"),
    "\n",
    include_str!("lua/finalizing.lua"),
    "\n",
    include_str!("lua/inspect_operation.lua")
);

#[derive(Debug)]
pub struct OperationProof {
    operation: StoredOperation,
    result: Box<OperationResult>,
    observed_at_ms: i64,
}
impl OperationProof {
    pub fn operation(&self) -> &StoredOperation {
        &self.operation
    }
    pub fn result(&self) -> &OperationResult {
        &self.result
    }
    pub fn observed_at_ms(&self) -> i64 {
        self.observed_at_ms
    }
}
#[derive(Debug)]
pub struct UnchangedProof {
    operation: StoredOperation,
    observed_at_ms: i64,
}
impl UnchangedProof {
    pub fn operation(&self) -> &StoredOperation {
        &self.operation
    }
    pub fn observed_at_ms(&self) -> i64 {
        self.observed_at_ms
    }
    pub(crate) fn matches(&self, request: &PreparedQueueOperation) -> bool {
        &self.operation == request.stored()
            && self.observed_at_ms >= self.operation.envelope().send_deadline_ms
    }
}
#[derive(Debug)]
pub enum OperationInspection {
    Proven(OperationProof),
    Wait { until_ms: i64 },
    UnchangedExpired(UnchangedProof),
    Uncertain,
}
#[derive(Debug, PartialEq, Eq)]
pub enum InspectError {
    Transport,
    InvalidReply,
}

pub struct OperationInspector {
    connection: Option<redis::aio::MultiplexedConnection>,
}
impl OperationInspector {
    pub async fn connect(config: &ScheduleStoreConfig) -> Result<Self, ScheduleError> {
        Ok(Self {
            connection: ScheduleClient::connect(config).await?.into_connection(),
        })
    }
    /// T1/T3 and explicit finalizing recovery never supply absence authority.
    /// A malformed finalizing journal also closes the shared persistent policy;
    /// recognizing that mode here grants only fail-closed handling, never proof.
    pub async fn inspect_terminal_operation(
        &mut self,
        stored: &StoredOperation,
        policy: &mut impl crate::schedule::BlockingPolicy,
    ) -> Result<OperationInspection, InspectError> {
        let finalizing =
            matches!(
                stored.envelope().kind,
                crate::operation::OperationKind::Claim
                    | crate::operation::OperationKind::Renew
                    | crate::operation::OperationKind::Scavenge
            ) && serde_json::from_str::<serde_json::Value>(&stored.envelope().semantic.mutation)
                .is_ok_and(|m| {
                    m.get("finalizing").is_some_and(|f| !f.is_null())
                        || m.pointer("/expected/phase")
                            .and_then(serde_json::Value::as_str)
                            == Some("finalizing")
                });
        if !matches!(
            stored.envelope().kind,
            crate::operation::OperationKind::TerminalIntent
                | crate::operation::OperationKind::FinalizeCleanup
        ) && !finalizing
        {
            return Err(InspectError::InvalidReply);
        }
        let observed = self.inspect_operation(stored).await;
        if matches!(
            observed,
            Err(_) | Ok(OperationInspection::Uncertain | OperationInspection::UnchangedExpired(_))
        ) {
            let keys = &stored.envelope().semantic.explicit_keys;
            if keys.len() < 2 {
                return Err(InspectError::InvalidReply);
            }
            policy
                .block(
                    &keys[0],
                    &keys[1],
                    crate::schedule::UnknownReason::InvariantMismatch,
                )
                .await
                .map_err(|_| InspectError::Transport)?;
        }
        observed
    }
    pub async fn inspect_operation(
        &mut self,
        stored: &StoredOperation,
    ) -> Result<OperationInspection, InspectError> {
        let request = PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256())
            .map_err(|_| InspectError::InvalidReply)?;
        let mut connection = self.connection.take().ok_or(InspectError::Transport)?;
        let reply = tokio::time::timeout(
            Duration::from_secs(1),
            redis::cmd("EVAL_RO")
                .arg(LUA)
                .arg(request.keys().len())
                .arg(request.keys())
                .arg(request.as_bytes())
                .arg(request.digest())
                .arg("inspect")
                .query_async::<Vec<String>>(&mut connection),
        )
        .await;
        let reply = match reply {
            Ok(Ok(reply)) => reply,
            _ => return Err(InspectError::Transport),
        };
        self.connection = Some(connection);
        parse_reply(&request, &reply)
    }
}
pub(crate) fn parse_reply(
    request: &PreparedQueueOperation,
    reply: &[String],
) -> Result<OperationInspection, InspectError> {
    let time = |raw: &str| -> Result<i64, InspectError> {
        let n = raw.parse::<i64>().map_err(|_| InspectError::InvalidReply)?;
        if !(315_532_800_000..=4_102_444_800_000).contains(&n) || n.to_string() != raw {
            return Err(InspectError::InvalidReply);
        }
        Ok(n)
    };
    let deadline = request.stored().envelope().send_deadline_ms;
    Ok(match reply {
        [code, result, at] if code == "PROVEN" => {
            let result: OperationResult =
                serde_json::from_str(result).map_err(|_| InspectError::InvalidReply)?;
            if !valid_result(&result, request) {
                return Err(InspectError::InvalidReply);
            }
            OperationInspection::Proven(OperationProof {
                operation: request.stored().clone(),
                result: Box::new(result),
                observed_at_ms: time(at)?,
            })
        }
        [code, until] if code == "WAIT" && time(until)? == deadline => {
            OperationInspection::Wait { until_ms: deadline }
        }
        [code, at]
            if code == "UNCHANGED_EXPIRED"
                && time(at)? >= deadline
                && request.stored().envelope().kind
                    != crate::operation::OperationKind::TerminalIntent =>
        {
            OperationInspection::UnchangedExpired(UnchangedProof {
                operation: request.stored().clone(),
                observed_at_ms: time(at)?,
            })
        }
        [code] if code == "UNCERTAIN" => OperationInspection::Uncertain,
        _ => return Err(InspectError::InvalidReply),
    })
}
