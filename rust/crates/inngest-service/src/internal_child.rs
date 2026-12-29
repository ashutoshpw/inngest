//! Pre-T2 DATA representability gate. The future sole T2 writer must consume
//! this result before inserting a child/outbox; this module grants no SQL/native
//! permission and does not implement matching or terminal execution.
use native_step_state::{
    operation::{SourceAuthority, SourceFacts},
    schedule::{self, PreparedScheduleV1, ScheduleSource},
};
use sdk_transport::sdk_request::{self, InitialRequest};
use sha2::{Digest, Sha256};
#[derive(Debug, PartialEq, Eq)]
pub enum ChildSkipReason {
    SourceOversize,
    UnsupportedRepresentation,
}
impl ChildSkipReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::SourceOversize => "source_oversize",
            Self::UnsupportedRepresentation => "unsupported_representation",
        }
    }
}
pub struct PreparedInternalChild {
    source_payload: String,
    source_sha256: String,
    witness: PreparedScheduleV1,
    first_claim_bound: usize,
    initial_request_bytes: usize,
}
pub trait InternalChildSource {
    fn schedule_source(&self) -> Result<ScheduleSource, ChildSkipReason>;
}
impl InternalChildSource for ScheduleSource {
    fn schedule_source(&self) -> Result<ScheduleSource, ChildSkipReason> {
        Ok(self.clone())
    }
}
impl InternalChildSource for native_step_state::terminal::InternalSourceV2 {
    fn schedule_source(&self) -> Result<ScheduleSource, ChildSkipReason> {
        let bytes = self.to_bytes().map_err(|error| {
            if matches!(
                error,
                native_step_state::terminal::TerminalError::PayloadOversize
            ) {
                ChildSkipReason::SourceOversize
            } else {
                ChildSkipReason::UnsupportedRepresentation
            }
        })?;
        ScheduleSource::from_bytes(&bytes).map_err(|_| ChildSkipReason::UnsupportedRepresentation)
    }
}
impl PreparedInternalChild {
    pub fn source_payload(&self) -> &str {
        &self.source_payload
    }
    pub fn source_sha256(&self) -> &str {
        &self.source_sha256
    }
    pub fn witness(&self) -> &PreparedScheduleV1 {
        &self.witness
    }
    pub fn first_claim_bound(&self) -> usize {
        self.first_claim_bound
    }
    pub fn initial_request_bytes(&self) -> usize {
        self.initial_request_bytes
    }
}
/// Validate and retain the exact source/witness for first T2. The SQL owner must
/// additionally pin registry decisions/reservations and seal physical links.
/// No internal intake endpoint or ambient source flag is exposed.
pub fn prepare_internal_child<S: InternalChildSource>(
    source: &S,
    prepared_at_ms: i64,
) -> Result<PreparedInternalChild, ChildSkipReason> {
    let source = source.schedule_source()?;
    if !source.is_internal() {
        return Err(ChildSkipReason::UnsupportedRepresentation);
    }
    let bytes = source
        .to_bytes()
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let generic = ScheduleSource::from_bytes(&bytes)
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let witness = schedule::prepare_source(&generic, prepared_at_ms)
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let identity = source.identity();
    let function = source.function();
    let events: Vec<Box<serde_json::value::RawValue>> = serde_json::from_str(witness.events())
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let item: serde_json::Value = serde_json::from_str(witness.queue_item())
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    use base64::Engine;
    let queue_ref =
        base64::engine::general_purpose::STANDARD.encode(format!("{}::", witness.item_id()));
    let body = sdk_request::initial_request_body(InitialRequest {
        account_id: &identity.account_id,
        function_id: &identity.function_id,
        run_id: &identity.run_id,
        environment: "",
        step_id: &function.step_id,
        attempt: 0,
        max_attempts: function.retries + 1,
        queue_item_id: &queue_ref,
        job_id: Some(witness.item_id()),
        request_id: Some("ZZZZZZZZZZZZZZZZZZZZZZZZZZ"),
        generation_id: item["genID"].as_u64(),
        event_json: events
            .first()
            .ok_or(ChildSkipReason::UnsupportedRepresentation)?
            .get()
            .as_bytes(),
        later_events_json: &events
            .iter()
            .skip(1)
            .map(|event| event.get().as_bytes().to_vec())
            .collect::<Vec<_>>(),
    })
    .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let payload =
        String::from_utf8(bytes).map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let sha = format!("{:x}", Sha256::digest(payload.as_bytes()));
    // The actual allocated outbox ID is not known before T2. Reserve the maximum
    // admitted exact integer width; all other source-dependent bytes are exact.
    let facts = SourceFacts {
        authority: SourceAuthority::Schedule {
            outbox_id: (1_i64 << 53) - 1,
        },
        run_id: crate::run_status::ulid_bytes(&identity.run_id)
            .ok_or(ChildSkipReason::UnsupportedRepresentation)?,
        source_payload: payload.clone(),
        source_sha256: sha.clone(),
        schedule_sha256: witness.digest().into(),
    };
    let bound = native_step_state::queue::first_claim_envelope_bound(&facts, &witness)
        .map_err(|_| ChildSkipReason::SourceOversize)?;
    Ok(PreparedInternalChild {
        source_payload: payload,
        source_sha256: sha,
        witness,
        first_claim_bound: bound,
        initial_request_bytes: body.len(),
    })
}
