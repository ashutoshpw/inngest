//! Pre-T2 DATA representability gate. The future sole T2 writer must consume
//! this result before inserting a child/outbox; this module grants no SQL/native
//! permission and does not implement matching or terminal execution.
use native_step_state::{
    RunIdentity,
    operation::{SourceAuthority, SourceFacts},
    schedule::{
        self, PreparedScheduleV1, ScheduleFunction, ScheduleSource, VersionedPreparedScheduleV1,
        VersionedScheduleSource,
    },
    terminal::{InternalSourceVersionedV2, TerminalError},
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
#[allow(dead_code)]
pub(crate) struct PreparedVersionedInternalChild {
    source_payload: String,
    source_sha256: String,
    witness: VersionedPreparedScheduleV1,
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
#[allow(dead_code)]
impl PreparedVersionedInternalChild {
    pub(crate) fn source_bytes(&self) -> &[u8] {
        self.source_payload.as_bytes()
    }
    pub(crate) fn source_payload(&self) -> &str {
        &self.source_payload
    }
    pub(crate) fn source_sha256(&self) -> &str {
        &self.source_sha256
    }
    pub(crate) fn witness(&self) -> &VersionedPreparedScheduleV1 {
        &self.witness
    }
    pub(crate) fn first_claim_bound(&self) -> usize {
        self.first_claim_bound
    }
    pub(crate) fn initial_request_bytes(&self) -> usize {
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
    let request_bytes = initial_request_bytes(
        identity,
        function,
        witness.events(),
        witness.queue_item(),
        witness.item_id(),
    )?;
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
        initial_request_bytes: request_bytes,
    })
}

/// Prepare the exact V2 source and version-aware witness for an inactive
/// internal-child preflight. This does not grant service dispatch authority.
#[allow(dead_code)]
pub(crate) fn prepare_internal_child_versioned(
    source: &InternalSourceVersionedV2,
    prepared_at_ms: i64,
) -> Result<PreparedVersionedInternalChild, ChildSkipReason> {
    let bytes = source.to_bytes().map_err(|error| match error {
        TerminalError::PayloadOversize => ChildSkipReason::SourceOversize,
        _ => ChildSkipReason::UnsupportedRepresentation,
    })?;
    if source.event_json.len() > native_step_state::terminal::MAX_SCHEDULE_EVENT_BYTES {
        return Err(ChildSkipReason::UnsupportedRepresentation);
    }
    let versioned = VersionedScheduleSource::from_bytes(&bytes)
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let canonical_bytes = versioned
        .to_bytes()
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    if canonical_bytes != bytes {
        return Err(ChildSkipReason::UnsupportedRepresentation);
    }
    let witness = schedule::prepare_source_versioned(&versioned, prepared_at_ms)
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let identity = versioned.identity();
    let function = versioned.function();
    let request_bytes = initial_request_bytes(
        identity,
        function,
        witness.events(),
        witness.queue_item(),
        witness.item_id(),
    )?;
    let payload =
        String::from_utf8(bytes).map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let sha = format!("{:x}", Sha256::digest(payload.as_bytes()));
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
    let bound = native_step_state::queue::first_claim_envelope_bound_versioned(&facts, &witness)
        .map_err(|_| ChildSkipReason::SourceOversize)?;
    Ok(PreparedVersionedInternalChild {
        source_payload: payload,
        source_sha256: sha,
        witness,
        first_claim_bound: bound,
        initial_request_bytes: request_bytes,
    })
}

fn initial_request_bytes(
    identity: &RunIdentity,
    function: &ScheduleFunction,
    events_json: &str,
    queue_item_json: &str,
    item_id: &str,
) -> Result<usize, ChildSkipReason> {
    let events: Vec<Box<serde_json::value::RawValue>> = serde_json::from_str(events_json)
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    let item: serde_json::Value = serde_json::from_str(queue_item_json)
        .map_err(|_| ChildSkipReason::UnsupportedRepresentation)?;
    use base64::Engine;
    let queue_ref = base64::engine::general_purpose::STANDARD.encode(format!("{item_id}::"));
    let body = sdk_request::initial_request_body(InitialRequest {
        account_id: &identity.account_id,
        function_id: &identity.function_id,
        run_id: &identity.run_id,
        environment: "",
        step_id: &function.step_id,
        attempt: 0,
        max_attempts: function.retries + 1,
        queue_item_id: &queue_ref,
        job_id: Some(item_id),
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
    Ok(body.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use native_step_state::{
        operation::{self, OperationError},
        schedule::ScheduleSource,
        terminal::{
            CompactGeneratedRefV2, CompactLifecycleKindV2, CompactProjectionV2,
            CompactProjectionV2Input, InternalSourceV2, ProjectionEventV1, TerminalOutputV1,
            TerminalProvenanceV2, TerminalProvenanceWire, TerminalStatus,
        },
    };
    use serde_json::{Value, json};

    const PREPARED_AT_MS: i64 = 1_700_000_001_000;

    fn legacy_source() -> InternalSourceV2 {
        serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/internal-source-v2.json"
        ))
        .unwrap()
    }

    fn versioned_index_256_source() -> InternalSourceVersionedV2 {
        let mut source = legacy_source();
        let parent_run_id = source.provenance.parent_run_id.clone();
        let input_events = (0..129)
            .map(|index| {
                let id = ulid::Ulid::from_parts(PREPARED_AT_MS as u64, 10_000 + index as u128);
                let mut data = json!({});
                if index > 0 {
                    data["_inngest"] = json!({"correlation_id": format!("invoke-{index}")});
                }
                ProjectionEventV1::from_json(&format!(
                    "{{\"id\":{},\"name\":\"test/input\",\"data\":{},\"ts\":{}}}",
                    serde_json::to_string(&id.to_string()).unwrap(),
                    serde_json::to_string(&data).unwrap(),
                    PREPARED_AT_MS - 1_000
                ))
                .unwrap()
            })
            .collect::<Vec<_>>();
        let mut lifecycle = Vec::with_capacity(input_events.len() * 2);
        for index in 0..input_events.len() {
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: u16::try_from(index).unwrap(),
                kind: CompactLifecycleKindV2::Finished,
                external_id: ulid::Ulid::from_parts(PREPARED_AT_MS as u64, 20_000 + index as u128)
                    .to_string(),
                internal_id: ulid::Ulid::from_parts(
                    PREPARED_AT_MS as u64,
                    30_000 + index as u128 * 2,
                )
                .to_string(),
            });
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: u16::try_from(index).unwrap(),
                kind: CompactLifecycleKindV2::Failed,
                external_id: parent_run_id.clone(),
                internal_id: ulid::Ulid::from_parts(
                    PREPARED_AT_MS as u64,
                    30_001 + index as u128 * 2,
                )
                .to_string(),
            });
        }
        let projection = CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Failed,
            finished_at_ms: PREPARED_AT_MS,
            function_slug: source.function.slug.clone(),
            parent_run_id,
            input_events,
            output: TerminalOutputV1::Absent,
            error_json: None,
            lifecycle,
            deferred_events: vec![],
        })
        .unwrap();
        let generated = projection.generated_at(256).unwrap().unwrap();
        source.event_json = generated.delivery_event_json;
        source.internal_event_id = generated.internal_id.clone();
        let mut provenance = TerminalProvenanceV2::from_v1_for_compact_parent(&source.provenance);
        provenance.generated_index = 256;
        provenance.parent_run_id = projection.parent_run_id.clone();
        provenance.status = projection.status;
        provenance.terminal_sha256 = projection.digest().unwrap();
        provenance.external_event_id = generated.external_id;
        provenance.internal_event_id = generated.internal_id;
        let mut versioned = InternalSourceVersionedV2::from_legacy(source);
        versioned.provenance = TerminalProvenanceWire::V2(provenance);
        versioned
    }

    fn sized_versioned_source(n: usize) -> InternalSourceVersionedV2 {
        let mut source = legacy_source();
        let result = serde_json::to_string(&json!(["\"\\".repeat(n), "\"\\".repeat(n)])).unwrap();
        let result_start = source.event_json.find("\"result\":").unwrap() + "\"result\":".len();
        let result_end = result_start
            + source.event_json[result_start..]
                .find(",\"run_id\":")
                .unwrap();
        source
            .event_json
            .replace_range(result_start..result_end, &result);
        InternalSourceVersionedV2::from_legacy(source)
    }

    fn facts(prepared: &PreparedVersionedInternalChild) -> SourceFacts {
        SourceFacts {
            authority: SourceAuthority::Schedule {
                outbox_id: (1_i64 << 53) - 1,
            },
            run_id: crate::run_status::ulid_bytes(prepared.witness().run_id()).unwrap(),
            source_payload: prepared.source_payload().into(),
            source_sha256: prepared.source_sha256().into(),
            schedule_sha256: prepared.witness().digest().into(),
        }
    }

    #[test]
    fn versioned_internal_child_preserves_index_256_and_exact_witness() {
        let source = versioned_index_256_source();
        let bytes = source.to_bytes().unwrap();
        let prepared = prepare_internal_child_versioned(&source, PREPARED_AT_MS).unwrap();

        assert_eq!(prepared.source_bytes(), bytes);
        assert_eq!(
            prepared.source_sha256(),
            format!("{:x}", Sha256::digest(&bytes))
        );
        assert!(prepared.first_claim_bound() <= operation::MAX_FIELD_BYTES);
        assert!(prepared.initial_request_bytes() <= sdk_request::MAX_SDK_REQUEST_BODY_SIZE);

        let witness = prepared.witness();
        let loaded =
            PreparedScheduleV1::from_bytes_versioned(witness.as_bytes(), witness.digest()).unwrap();
        assert_eq!(loaded.as_bytes(), witness.as_bytes());
        assert_eq!(loaded.digest(), witness.digest());
        assert_eq!(loaded.source_digest(), prepared.source_sha256());
        assert_eq!(loaded.identity().run_id, source.identity.run_id);
        let stored: Value = serde_json::from_slice(loaded.as_bytes()).unwrap();
        let exact_source: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(stored["source"], exact_source);
        assert_eq!(stored["source"]["provenance"]["generated_index"], 256);
        let events: Value = serde_json::from_str(loaded.events()).unwrap();
        assert_eq!(
            events[0]["id"],
            exact_source["provenance"]["external_event_id"]
        );
    }

    #[test]
    fn versioned_first_claim_bound_rejects_wrong_run_identity() {
        let prepared =
            prepare_internal_child_versioned(&versioned_index_256_source(), PREPARED_AT_MS)
                .unwrap();
        let mut source_facts = facts(&prepared);
        source_facts.run_id[15] ^= 1;

        assert_eq!(
            native_step_state::queue::first_claim_envelope_bound_versioned(
                &source_facts,
                prepared.witness()
            ),
            Err(OperationError::InvalidSource)
        );
    }

    #[test]
    fn versioned_internal_child_keeps_source_event_and_envelope_size_limits() {
        let too_wide_event = sized_versioned_source(32_768);
        assert!(
            too_wide_event.event_json.len() > native_step_state::terminal::MAX_SCHEDULE_EVENT_BYTES
        );
        too_wide_event.to_bytes().unwrap();
        assert!(matches!(
            prepare_internal_child_versioned(&too_wide_event, PREPARED_AT_MS),
            Err(ChildSkipReason::UnsupportedRepresentation)
        ));

        let mut last_admitted = 0;
        let mut first_rejected = 32_000;
        while last_admitted + 1 < first_rejected {
            let mid = (last_admitted + first_rejected) / 2;
            if prepare_internal_child_versioned(&sized_versioned_source(mid), PREPARED_AT_MS)
                .is_ok()
            {
                last_admitted = mid;
            } else {
                first_rejected = mid;
            }
        }
        let admitted = prepare_internal_child_versioned(
            &sized_versioned_source(last_admitted),
            PREPARED_AT_MS,
        )
        .unwrap();
        assert!(admitted.first_claim_bound() > operation::MAX_FIELD_BYTES - 4096);
        assert!(admitted.initial_request_bytes() <= sdk_request::MAX_SDK_REQUEST_BODY_SIZE);
        let oversized_bound = sized_versioned_source(first_rejected);
        oversized_bound.to_bytes().unwrap();
        assert!(matches!(
            prepare_internal_child_versioned(&oversized_bound, PREPARED_AT_MS),
            Err(ChildSkipReason::SourceOversize)
        ));
    }

    #[test]
    fn versioned_v1_provenance_matches_legacy_preflight_data() {
        let legacy = legacy_source();
        let versioned = InternalSourceVersionedV2::from_legacy(legacy.clone());
        let legacy_prepared = prepare_internal_child(&legacy, PREPARED_AT_MS).unwrap();
        let versioned_prepared =
            prepare_internal_child_versioned(&versioned, PREPARED_AT_MS).unwrap();

        assert_eq!(
            versioned_prepared.source_payload(),
            legacy_prepared.source_payload()
        );
        assert_eq!(
            versioned_prepared.source_sha256(),
            legacy_prepared.source_sha256()
        );
        assert_eq!(
            versioned_prepared.witness().source_digest(),
            legacy_prepared.witness().source_digest()
        );
        assert_eq!(
            versioned_prepared.witness().item_id(),
            legacy_prepared.witness().item_id()
        );
        assert_eq!(
            versioned_prepared.witness().events(),
            legacy_prepared.witness().events()
        );
        assert_eq!(
            versioned_prepared.witness().metadata()["id"],
            legacy_prepared.witness().metadata()["id"]
        );
        assert_eq!(
            versioned_prepared.first_claim_bound(),
            legacy_prepared.first_claim_bound()
        );
        assert_eq!(
            versioned_prepared.initial_request_bytes(),
            legacy_prepared.initial_request_bytes()
        );
        let legacy_wire = ScheduleSource::InternalV2(legacy).to_bytes().unwrap();
        assert_eq!(versioned_prepared.source_payload().as_bytes(), legacy_wire);
    }
}
