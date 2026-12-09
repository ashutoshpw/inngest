//! Read-only recovery of Package A's permanent effect proof. This does not
//! authorize B operations or infer absence from mutable consumer state.
use crate::schedule::{PreparedScheduleV1, ScheduleClient, ScheduleError, ScheduleStoreConfig};
use std::time::Duration;

const LUA: &str = concat!(
    include_str!("lua/owner_lineage.lua"),
    "\n",
    include_str!("lua/inspect_schedule.lua")
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptPhase {
    Scheduled,
    Skipped,
    Finalizing,
    Finished,
    Blocked,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleProof {
    phase: ReceiptPhase,
}
impl ScheduleProof {
    pub fn phase(&self) -> ReceiptPhase {
        self.phase
    }
    pub fn skipped(&self) -> bool {
        self.phase == ReceiptPhase::Skipped
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct AbsenceProof {
    observed_at_ms: i64,
}
impl AbsenceProof {
    pub fn observed_at_ms(&self) -> i64 {
        self.observed_at_ms
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum HaltReason {
    Evidence,
    MissingDeadline,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Inspection {
    Proven(ScheduleProof),
    Wait { until_ms: i64 },
    SafeAbsent(AbsenceProof),
    Uncertain { reason: HaltReason },
}
#[derive(Debug, PartialEq, Eq)]
pub enum InspectError {
    Transport,
    InvalidReply,
}

pub struct ScheduleInspector {
    connection: Option<redis::aio::MultiplexedConnection>,
}
impl ScheduleInspector {
    pub async fn connect(config: &ScheduleStoreConfig) -> Result<Self, ScheduleError> {
        Ok(Self {
            connection: ScheduleClient::connect(config).await?.into_connection(),
        })
    }
    pub async fn inspect_prepared(
        &mut self,
        witness: &PreparedScheduleV1,
        old_deadline_ms: Option<i64>,
    ) -> Result<Inspection, InspectError> {
        let mut connection = self.connection.take().ok_or(InspectError::Transport)?;
        let reply = tokio::time::timeout(
            Duration::from_secs(1),
            redis::cmd("EVAL_RO")
                .arg(LUA)
                .arg(witness.keys().len())
                .arg(witness.keys())
                .arg(witness.as_bytes())
                .arg(witness.digest())
                .arg(old_deadline_ms.map(|n| n.to_string()).unwrap_or_default())
                .query_async::<Vec<String>>(&mut connection),
        )
        .await;
        let reply = match reply {
            Ok(Ok(r)) => r,
            _ => return Err(InspectError::Transport),
        };
        self.connection = Some(connection);
        let result = match reply.as_slice() {
            [code, phase] if code == "PROVEN" => Inspection::Proven(ScheduleProof {
                phase: match phase.as_str() {
                    "scheduled" => ReceiptPhase::Scheduled,
                    "skipped" => ReceiptPhase::Skipped,
                    "finalizing" => ReceiptPhase::Finalizing,
                    "finished" => ReceiptPhase::Finished,
                    "blocked" => ReceiptPhase::Blocked,
                    _ => return Err(InspectError::InvalidReply),
                },
            }),
            [code, time]
                if code == "WAIT"
                    && time.parse::<i64>().ok() == old_deadline_ms
                    && old_deadline_ms.is_some() =>
            {
                Inspection::Wait {
                    until_ms: old_deadline_ms.expect("checked predecessor deadline"),
                }
            }
            [code, time] if code == "SAFE_ABSENT" => {
                let observed_at_ms = time
                    .parse::<i64>()
                    .map_err(|_| InspectError::InvalidReply)?;
                if !matches!(old_deadline_ms, Some(d) if d > 0 && observed_at_ms >= d) {
                    return Err(InspectError::InvalidReply);
                }
                Inspection::SafeAbsent(AbsenceProof { observed_at_ms })
            }
            [code] if code == "UNCERTAIN" => Inspection::Uncertain {
                reason: HaltReason::Evidence,
            },
            [code] if code == "DEADLINE" => Inspection::Uncertain {
                reason: HaltReason::MissingDeadline,
            },
            _ => return Err(InspectError::InvalidReply),
        };
        Ok(result)
    }
}
