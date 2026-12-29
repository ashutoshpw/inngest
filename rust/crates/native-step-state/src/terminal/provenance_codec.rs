//! Opt-in provenance wire codec for existing single and V4 batch source shapes.
//! The scheduler still uses the legacy V1 provenance structs until a service
//! integration explicitly selects this codec.
use super::{
    InternalBatchMemberV1, InternalProvenanceData, InternalScheduleBatchV4, InternalSourceData,
    InternalSourceV2, MAX_COMPACT_FINALIZE_EVENTS, MAX_INTERNAL_SOURCE_BYTES, ProjectionEventV1,
    TerminalError, TerminalProvenanceV1, validate_internal_source_data,
};
use crate::{
    RunIdentity, operation,
    schedule::{ScheduleFunction, ScheduleSourceV1},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use serde_json::Value;

/// Highest generated-event index addressable in a compact terminal parent.
/// This aliases the existing admission limit: 1,000 batched inputs, at most
/// two lifecycle events per input, followed by at most twenty defers.
pub const MAX_COMPACT_PARENT_GENERATED_EVENTS: usize = MAX_COMPACT_FINALIZE_EVENTS;

/// Compact-parent provenance keeps the existing fields and makes only the
/// generated-event index wide enough to address the compact fanout.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalProvenanceV2 {
    pub v: u32,
    pub parent_run_id: String,
    pub parent_outbox_id: i64,
    pub parent_source_sha256: String,
    pub parent_schedule_sha256: String,
    pub terminal_sha256: String,
    pub status: super::TerminalStatus,
    pub generated_index: u16,
    pub event_rowid: i64,
    pub external_event_id: String,
    pub internal_event_id: String,
}

impl TerminalProvenanceV2 {
    /// Copy the fields from an existing provenance value when the caller has
    /// independently established that its parent uses the compact format.
    pub fn from_v1_for_compact_parent(value: &TerminalProvenanceV1) -> Self {
        Self {
            v: 2,
            parent_run_id: value.parent_run_id.clone(),
            parent_outbox_id: value.parent_outbox_id,
            parent_source_sha256: value.parent_source_sha256.clone(),
            parent_schedule_sha256: value.parent_schedule_sha256.clone(),
            terminal_sha256: value.terminal_sha256.clone(),
            status: value.status,
            generated_index: u16::from(value.generated_index),
            event_rowid: value.event_rowid,
            external_event_id: value.external_event_id.clone(),
            internal_event_id: value.internal_event_id.clone(),
        }
    }
}

/// Version-aware inner provenance. Serialization delegates to the selected
/// struct so V1's object shape and field order stay byte-for-byte unchanged.
#[derive(Clone)]
pub enum TerminalProvenanceWire {
    V1(TerminalProvenanceV1),
    V2(TerminalProvenanceV2),
}

impl TerminalProvenanceWire {
    pub fn version(&self) -> u32 {
        match self {
            Self::V1(value) => value.v,
            Self::V2(value) => value.v,
        }
    }

    fn matches_variant(&self) -> bool {
        matches!(self, Self::V1(value) if value.v == 1)
            || matches!(self, Self::V2(value) if value.v == 2)
    }

    fn validation_data(&self) -> InternalProvenanceData<'_> {
        match self {
            Self::V1(value) => InternalProvenanceData {
                v: value.v,
                parent_run_id: &value.parent_run_id,
                parent_outbox_id: value.parent_outbox_id,
                parent_source_sha256: &value.parent_source_sha256,
                parent_schedule_sha256: &value.parent_schedule_sha256,
                terminal_sha256: &value.terminal_sha256,
                status: value.status,
                generated_index: u16::from(value.generated_index),
                event_rowid: value.event_rowid,
                external_event_id: &value.external_event_id,
                internal_event_id: &value.internal_event_id,
            },
            Self::V2(value) => InternalProvenanceData {
                v: value.v,
                parent_run_id: &value.parent_run_id,
                parent_outbox_id: value.parent_outbox_id,
                parent_source_sha256: &value.parent_source_sha256,
                parent_schedule_sha256: &value.parent_schedule_sha256,
                terminal_sha256: &value.terminal_sha256,
                status: value.status,
                generated_index: value.generated_index,
                event_rowid: value.event_rowid,
                external_event_id: &value.external_event_id,
                internal_event_id: &value.internal_event_id,
            },
        }
    }

    fn into_v1(self) -> Result<TerminalProvenanceV1, TerminalError> {
        match self {
            Self::V1(value) if value.v == 1 => Ok(value),
            Self::V2(_) => Err(TerminalError::InvalidSource),
            Self::V1(_) => Err(TerminalError::InvalidSource),
        }
    }
}

impl Serialize for TerminalProvenanceWire {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::V1(value) => value.serialize(serializer),
            Self::V2(value) => value.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for TerminalProvenanceWire {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        match value.get("v").and_then(Value::as_u64) {
            Some(1) => serde_json::from_value(value)
                .map(Self::V1)
                .map_err(D::Error::custom),
            Some(2) => serde_json::from_value(value)
                .map(Self::V2)
                .map_err(D::Error::custom),
            _ => Err(D::Error::custom("unsupported terminal provenance version")),
        }
    }
}

/// Version-aware codec for the existing single internal-source V2 envelope.
/// The outer source version remains 2; only inner provenance dispatch changes.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InternalSourceVersionedV2 {
    pub v: u32,
    pub identity: RunIdentity,
    pub internal_event_id: String,
    pub function: ScheduleFunction,
    pub event_json: String,
    pub received_at_ms: i64,
    pub scheduled_at_ms: i64,
    pub provenance: TerminalProvenanceWire,
}

impl InternalSourceVersionedV2 {
    pub fn from_legacy(source: InternalSourceV2) -> Self {
        Self {
            v: source.v,
            identity: source.identity,
            internal_event_id: source.internal_event_id,
            function: source.function,
            event_json: source.event_json,
            received_at_ms: source.received_at_ms,
            scheduled_at_ms: source.scheduled_at_ms,
            provenance: TerminalProvenanceWire::V1(source.provenance),
        }
    }

    pub fn into_legacy(self) -> Result<InternalSourceV2, TerminalError> {
        Ok(InternalSourceV2 {
            v: self.v,
            identity: self.identity,
            internal_event_id: self.internal_event_id,
            function: self.function,
            event_json: self.event_json,
            received_at_ms: self.received_at_ms,
            scheduled_at_ms: self.scheduled_at_ms,
            provenance: self.provenance.into_v1()?,
        })
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, TerminalError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| TerminalError::InvalidSource)?;
        if bytes.len() > MAX_INTERNAL_SOURCE_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        Ok(bytes)
    }

    pub fn digest(&self) -> Result<String, TerminalError> {
        Ok(operation::digest(&self.to_bytes()?))
    }

    pub fn from_bytes(bytes: &[u8], sha256: &str) -> Result<Self, TerminalError> {
        if bytes.len() > MAX_INTERNAL_SOURCE_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        if operation::digest(bytes) != sha256 {
            return Err(TerminalError::DigestMismatch);
        }
        let source: Self =
            serde_json::from_slice(bytes).map_err(|_| TerminalError::InvalidSource)?;
        source.validate()?;
        if source.to_bytes()?.as_slice() != bytes {
            return Err(TerminalError::NonCanonical);
        }
        Ok(source)
    }

    fn validate(&self) -> Result<(), TerminalError> {
        if !self.provenance.matches_variant() {
            return Err(TerminalError::InvalidSource);
        }
        validate_internal_source_data(
            InternalSourceData {
                v: self.v,
                identity: &self.identity,
                internal_event_id: &self.internal_event_id,
                function: &self.function,
                event_json: &self.event_json,
                received_at_ms: self.received_at_ms,
                scheduled_at_ms: self.scheduled_at_ms,
            },
            self.provenance.validation_data(),
        )
    }
}

/// One version-aware optional V4 batch member. Public members remain absent;
/// internally generated members can reference either legacy or compact parents.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InternalBatchMemberVersioned {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<TerminalProvenanceWire>,
}

/// Version-aware codec for the existing V4 ordered batch envelope. Each
/// generated member selects its own inner provenance version.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InternalScheduleBatchVersionedV4 {
    pub v: u32,
    pub schedule: ScheduleSourceV1,
    pub members: Vec<InternalBatchMemberVersioned>,
}

impl InternalScheduleBatchVersionedV4 {
    pub fn from_legacy(source: InternalScheduleBatchV4) -> Self {
        Self {
            v: source.v,
            schedule: source.schedule,
            members: source
                .members
                .into_iter()
                .map(|member| InternalBatchMemberVersioned {
                    event_json: member.event_json,
                    provenance: member.provenance.map(TerminalProvenanceWire::V1),
                })
                .collect(),
        }
    }

    pub fn into_legacy(self) -> Result<InternalScheduleBatchV4, TerminalError> {
        Ok(InternalScheduleBatchV4 {
            v: self.v,
            schedule: self.schedule,
            members: self
                .members
                .into_iter()
                .map(|member| {
                    Ok(InternalBatchMemberV1 {
                        event_json: member.event_json,
                        provenance: member
                            .provenance
                            .map(TerminalProvenanceWire::into_v1)
                            .transpose()?,
                    })
                })
                .collect::<Result<Vec<_>, TerminalError>>()?,
        })
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, TerminalError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| TerminalError::InvalidSource)?;
        if bytes.len() > MAX_INTERNAL_SOURCE_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        Ok(bytes)
    }

    pub fn digest(&self) -> Result<String, TerminalError> {
        Ok(operation::digest(&self.to_bytes()?))
    }

    pub fn from_bytes(bytes: &[u8], sha256: &str) -> Result<Self, TerminalError> {
        if bytes.len() > MAX_INTERNAL_SOURCE_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        if operation::digest(bytes) != sha256 {
            return Err(TerminalError::DigestMismatch);
        }
        let source: Self =
            serde_json::from_slice(bytes).map_err(|_| TerminalError::InvalidSource)?;
        source.validate()?;
        if source.to_bytes()?.as_slice() != bytes {
            return Err(TerminalError::NonCanonical);
        }
        Ok(source)
    }

    fn validate(&self) -> Result<(), TerminalError> {
        self.schedule
            .validate_internal_batch()
            .map_err(|_| TerminalError::InvalidSource)?;
        let Some(batch) = self.schedule.batch.as_ref() else {
            return Err(TerminalError::InvalidSource);
        };
        let member_count = batch.events.len() + 1;
        if self.v != 4
            || self.members.len() != member_count
            || member_count > crate::schedule::MAX_BATCH_EVENTS
            || self
                .members
                .iter()
                .all(|member| member.provenance.is_none())
        {
            return Err(TerminalError::InvalidSource);
        }

        let mut event_ids = std::collections::BTreeSet::new();
        let mut internal_ids = std::collections::BTreeSet::new();
        let mut events = Vec::with_capacity(member_count);
        events.push((&self.schedule.internal_event_id, &self.schedule.event));
        events.extend(
            batch
                .events
                .iter()
                .map(|item| (&item.internal_event_id, &item.event)),
        );
        for ((internal_event_id, event), member) in events.into_iter().zip(&self.members) {
            if !internal_ids.insert(internal_event_id.as_str())
                || !event_ids.insert(event.id.as_str())
                || member.event_json.is_some() != member.provenance.is_some()
            {
                return Err(TerminalError::InvalidSource);
            }
            match (&member.event_json, &member.provenance) {
                (Some(event_json), Some(provenance)) => {
                    let internal = InternalSourceVersionedV2 {
                        v: 2,
                        identity: self.schedule.identity.clone(),
                        internal_event_id: internal_event_id.clone(),
                        function: self.schedule.function.clone(),
                        event_json: event_json.clone(),
                        received_at_ms: self.schedule.received_at_ms,
                        scheduled_at_ms: self.schedule.scheduled_at_ms,
                        provenance: provenance.clone(),
                    };
                    internal.validate()?;
                    let delivered = ProjectionEventV1::from_json(event_json)?;
                    let mapped_json = delivered.map_json()?;
                    let mapped: super::ScheduleEvent = serde_json::from_str(&mapped_json)
                        .map_err(|_| TerminalError::InvalidSource)?;
                    if delivered.name != "inngest/deferred.schedule" || mapped != *event {
                        return Err(TerminalError::InvalidSource);
                    }
                }
                (None, None) => {
                    if event.name == "inngest/deferred.schedule"
                        || event.data.get("_inngest").is_some()
                    {
                        return Err(TerminalError::InvalidSource);
                    }
                }
                _ => return Err(TerminalError::InvalidSource),
            }
        }
        Ok(())
    }
}
