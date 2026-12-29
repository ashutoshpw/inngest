//! Inactive compact V2 evidence codec for terminal fanout.
//!
//! A future SQL seal can enforce the envelope version, bounded ordered indices,
//! row/link identities, and equality with a commitment manifest carried by the
//! terminal payload. This inactive codec does not add that SQL manifest or
//! trigger. Rust replay must reopen the canonical terminal payload, expand each
//! event by index, read the linked row, validate its semantic fields, and
//! recompute the commitment below. A stored digest alone grants no authority.
#![allow(dead_code)]

use crate::internal_source::{
    BatchScheduleReceipt, EventSnapshot, FinishSnapshot, MatchDecision, MatchDisposition,
    MatchEvidenceV1, Outbox, Reservation, RunSnapshot,
};
use native_step_state::terminal::{TerminalGeneratedEventView, TerminalPayloadView};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::io::{self, Write};
use ulid::Ulid;

pub(crate) const MAX_COMPACT_MATCH_EVIDENCE_BYTES: usize = 4 * 1024 * 1024;
const MAX_COMPACT_DECISIONS: usize = MAX_COMPACT_MATCH_EVIDENCE_BYTES / 128;
const MAX_COMPACT_GENERATED_EVENTS: usize =
    native_step_state::terminal::MAX_COMPACT_FINALIZE_EVENTS;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CompactEvidenceError {
    Invalid,
    Oversize,
    NonCanonical,
}

impl std::fmt::Display for CompactEvidenceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "compact terminal evidence: {self:?}")
    }
}

impl std::error::Error for CompactEvidenceError {}

/// The physical event columns needed to recheck a terminal event commitment.
/// The raw row projection is retained only as a transient input to the codec;
/// V2 stores a digest plus the identifiers needed by SQL links.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EventRowFactsV2 {
    pub rowid: i64,
    pub internal_id: [u8; 16],
    pub account_id: Option<String>,
    pub workspace_id: Option<String>,
    pub source: Option<String>,
    pub source_id: Option<String>,
    pub received_at: String,
    pub event_id: String,
    pub event_name: String,
    pub event_data: String,
    pub event_user: String,
    pub event_v: Option<String>,
    pub event_ts: String,
    pub original_row_json: String,
}

impl EventRowFactsV2 {
    pub(crate) fn from_snapshot(snapshot: &EventSnapshot) -> Self {
        Self {
            rowid: snapshot.rowid,
            internal_id: snapshot.internal_id,
            account_id: snapshot.account_id.clone(),
            workspace_id: snapshot.workspace_id.clone(),
            source: snapshot.source.clone(),
            source_id: snapshot.source_id.clone(),
            received_at: snapshot.received_at.clone(),
            event_id: snapshot.event_id.clone(),
            event_name: snapshot.event_name.clone(),
            event_data: snapshot.event_data.clone(),
            event_user: snapshot.event_user.clone(),
            event_v: snapshot.event_v.clone(),
            event_ts: snapshot.event_ts.clone(),
            original_row_json: snapshot.original_row_json.clone(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactMatchEvidenceV2 {
    pub v: u32,
    pub terminal_sha256: String,
    pub parent_run: CompactRunRefV2,
    pub parent_event: CompactEventRefV2,
    pub finish: CompactFinishRefV2,
    pub generated_events: Vec<GeneratedEventCommitmentV2>,
    pub matches: Vec<CompactMatchDecisionV2>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactRunRefV2 {
    pub rowid: i64,
    pub run_id: [u8; 16],
    pub event_id: [u8; 16],
    pub function_id: String,
    pub function_version: i64,
    pub workspace_id: String,
    pub row_sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactEventRefV2 {
    pub rowid: i64,
    pub internal_id: [u8; 16],
    pub event_id: String,
    pub row_sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactFinishRefV2 {
    pub rowid: i64,
    pub run_id: [u8; 16],
    pub status: String,
    pub completed_step_count: u32,
    pub created_at: String,
    pub output_sha256: String,
}

/// Compact generated evidence uses u16 indices for the V2 fanout. Each
/// commitment covers one expanded terminal event and the exact durable event
/// row. No generated event JSON is copied into this evidence array.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GeneratedEventCommitmentV2 {
    pub generated_index: u16,
    pub rowid: i64,
    pub internal_id: [u8; 16],
    pub external_id: String,
    pub event_sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactMatchDecisionV2 {
    pub generated_index: u16,
    pub function_id: String,
    pub app_id: Option<String>,
    pub function_version: Option<u32>,
    pub configuration_sha256: String,
    pub matching_trigger_indices: Vec<u32>,
    pub disposition: CompactMatchDispositionV2,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum CompactMatchDispositionV2 {
    Skipped {
        reason: String,
    },
    Deduplicated {
        reservation: CompactReservationV2,
    },
    Scheduled {
        scheduled: CompactScheduledRunV2,
    },
    BatchHeld {
        batch_id: String,
    },
    BatchScheduled {
        scheduled: Box<CompactBatchScheduleV2>,
    },
    BatchStartedAndHeld {
        held_batch_id: String,
        scheduled: Option<Box<CompactBatchScheduleV2>>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactReservationV2 {
    pub account_id: String,
    pub workspace_id: String,
    pub function_id: String,
    pub event_id: String,
    pub run_id: [u8; 16],
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactScheduledRunV2 {
    pub reservation: Option<CompactReservationV2>,
    pub run: CompactRunRefV2,
    pub internal_event_id: [u8; 16],
    pub outbox: CompactOutboxRefV2,
    pub source_sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactBatchScheduleV2 {
    pub batch_id: String,
    pub scheduled: CompactScheduledRunV2,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactOutboxRefV2 {
    pub id: i64,
    pub account_id: String,
    pub workspace_id: String,
    pub dedupe_key: String,
    pub kind: String,
    pub payload_sha256: String,
}

impl CompactMatchEvidenceV2 {
    /// Compact a legacy evidence value without changing or rewriting its V1
    /// bytes. The caller must pass the already-validated terminal view for the
    /// same digest; each V1 event snapshot is checked against that view before
    /// any compact commitment is created.
    pub(crate) fn from_v1(
        evidence: &MatchEvidenceV1,
        terminal: &TerminalPayloadView,
    ) -> Result<Self, CompactEvidenceError> {
        if evidence.v != 1
            || evidence.terminal_sha256 != terminal.digest()
            || evidence.parent_run.run_id != terminal.source().run_id
            || evidence.generated_events.len() != terminal.generated_count()
        {
            return Err(CompactEvidenceError::Invalid);
        }
        let generated_rows = evidence
            .generated_events
            .iter()
            .enumerate()
            .map(|(index, snapshot)| {
                if snapshot.generated_index
                    != Some(u8::try_from(index).map_err(|_| CompactEvidenceError::Invalid)?)
                {
                    return Err(CompactEvidenceError::Invalid);
                }
                Ok(EventRowFactsV2::from_snapshot(snapshot))
            })
            .collect::<Result<Vec<_>, CompactEvidenceError>>()?;
        let matches = evidence
            .matches
            .iter()
            .map(CompactMatchDecisionV2::from_v1)
            .collect::<Result<Vec<_>, _>>()?;
        Self::from_terminal_rows(
            terminal,
            &evidence.parent_run,
            &EventRowFactsV2::from_snapshot(&evidence.parent_event),
            &evidence.finish,
            generated_rows,
            matches,
        )
    }

    /// Build the compact event table by reading the validated terminal view
    /// one generated index at a time. No expanded fanout vector is retained.
    pub(crate) fn from_terminal_rows(
        terminal: &TerminalPayloadView,
        parent_run: &RunSnapshot,
        parent_event: &EventRowFactsV2,
        finish: &FinishSnapshot,
        rows: impl IntoIterator<Item = EventRowFactsV2>,
        matches: Vec<CompactMatchDecisionV2>,
    ) -> Result<Self, CompactEvidenceError> {
        let mut rows = rows.into_iter();
        let count = terminal.generated_count();
        if count > MAX_COMPACT_GENERATED_EVENTS
            || parent_run.run_id != terminal.source().run_id
            || finish.run_id != parent_run.run_id
            || finish.status != terminal.status().as_str()
            || finish.completed_step_count != terminal.completed_step_count()
            || finish.created_at != terminal.finished_at()
            || finish.output != terminal.finish_output()
        {
            return Err(CompactEvidenceError::Invalid);
        }
        let mut generated_events = Vec::with_capacity(count);
        for index in 0..count {
            let generated_index =
                u16::try_from(index).map_err(|_| CompactEvidenceError::Invalid)?;
            let event = terminal
                .generated_at(generated_index)
                .map_err(|_| CompactEvidenceError::Invalid)?
                .ok_or(CompactEvidenceError::Invalid)?;
            let row = rows.next().ok_or(CompactEvidenceError::Invalid)?;
            generated_events.push(GeneratedEventCommitmentV2::from_payload_event(
                generated_index,
                &event,
                &row,
            )?);
        }
        if rows.next().is_some() {
            return Err(CompactEvidenceError::Invalid);
        }
        let evidence = Self {
            v: 2,
            terminal_sha256: terminal.digest().to_owned(),
            parent_run: CompactRunRefV2::from_snapshot(parent_run),
            parent_event: CompactEventRefV2::from_row(parent_event),
            finish: CompactFinishRefV2::from_snapshot(finish),
            generated_events,
            matches,
        };
        evidence.validate()?;
        Ok(evidence)
    }

    #[cfg(test)]
    fn from_parts(
        terminal_sha256: String,
        parent_run: &RunSnapshot,
        parent_event: &EventRowFactsV2,
        finish: &FinishSnapshot,
        generated: impl IntoIterator<Item = (TerminalGeneratedEventView, EventRowFactsV2)>,
        matches: Vec<CompactMatchDecisionV2>,
    ) -> Result<Self, CompactEvidenceError> {
        if !is_sha256(&terminal_sha256) {
            return Err(CompactEvidenceError::Invalid);
        }
        let parent_run_ref = CompactRunRefV2::from_snapshot(parent_run);
        let parent_event_ref = CompactEventRefV2::from_row(parent_event);
        let finish_ref = CompactFinishRefV2::from_snapshot(finish);
        let generated_events = generated
            .into_iter()
            .enumerate()
            .map(|(index, (event, row))| {
                let expected_index =
                    u16::try_from(index).map_err(|_| CompactEvidenceError::Invalid)?;
                if index >= MAX_COMPACT_GENERATED_EVENTS {
                    return Err(CompactEvidenceError::Invalid);
                }
                GeneratedEventCommitmentV2::from_payload_event(expected_index, &event, &row)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let result = Self {
            v: 2,
            terminal_sha256,
            parent_run: parent_run_ref,
            parent_event: parent_event_ref,
            finish: finish_ref,
            generated_events,
            matches,
        };
        result.validate()?;
        Ok(result)
    }

    pub(crate) fn bounded_bytes(&self) -> Result<Vec<u8>, CompactEvidenceError> {
        self.validate()?;
        let mut writer = CappedWriter::default();
        if serde_json::to_writer(&mut writer, self).is_err() {
            return Err(if writer.limit_hit {
                CompactEvidenceError::Oversize
            } else {
                CompactEvidenceError::Invalid
            });
        }
        Ok(writer.bytes)
    }

    pub(crate) fn from_bounded_bytes(bytes: &[u8]) -> Result<Self, CompactEvidenceError> {
        if bytes.len() > MAX_COMPACT_MATCH_EVIDENCE_BYTES {
            return Err(CompactEvidenceError::Oversize);
        }
        let evidence: Self =
            serde_json::from_slice(bytes).map_err(|_| CompactEvidenceError::Invalid)?;
        evidence.validate()?;
        if evidence.bounded_bytes()?.as_slice() != bytes {
            return Err(CompactEvidenceError::NonCanonical);
        }
        Ok(evidence)
    }

    /// Reopen each event from the validated terminal view and compare its
    /// recomputed commitment with the evidence plus the current durable row.
    /// The caller still validates the row's source/tenant links and child
    /// schedule witness; this comparison is only one part of replay proof.
    pub(crate) fn verify_replay(
        &self,
        terminal: &TerminalPayloadView,
        rows: impl IntoIterator<Item = EventRowFactsV2>,
    ) -> Result<(), CompactEvidenceError> {
        if terminal.digest() != self.terminal_sha256
            || terminal.generated_count() != self.generated_events.len()
            || self.parent_run.run_id != terminal.source().run_id
        {
            return Err(CompactEvidenceError::Invalid);
        }
        self.validate()?;
        let mut rows = rows.into_iter();
        for (index, expected) in self.generated_events.iter().enumerate() {
            let generated_index =
                u16::try_from(index).map_err(|_| CompactEvidenceError::Invalid)?;
            let event = terminal
                .generated_at(generated_index)
                .map_err(|_| CompactEvidenceError::Invalid)?
                .ok_or(CompactEvidenceError::Invalid)?;
            let row = rows.next().ok_or(CompactEvidenceError::Invalid)?;
            let actual =
                GeneratedEventCommitmentV2::from_payload_event(generated_index, &event, &row)?;
            if &actual != expected {
                return Err(CompactEvidenceError::Invalid);
            }
        }
        if rows.next().is_some() {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(())
    }

    pub(crate) fn verify_parent_run(
        &self,
        snapshot: &RunSnapshot,
    ) -> Result<(), CompactEvidenceError> {
        self.parent_run.verify_snapshot(snapshot)
    }

    pub(crate) fn verify_parent_event(
        &self,
        row: &EventRowFactsV2,
    ) -> Result<(), CompactEvidenceError> {
        self.parent_event.verify_row(row)
    }

    pub(crate) fn verify_finish(
        &self,
        snapshot: &FinishSnapshot,
    ) -> Result<(), CompactEvidenceError> {
        self.finish.verify_snapshot(snapshot)
    }

    fn validate(&self) -> Result<(), CompactEvidenceError> {
        if self.v != 2
            || !is_sha256(&self.terminal_sha256)
            || self.parent_run.rowid <= 0
            || self.parent_event.rowid <= 0
            || self.finish.rowid <= 0
            || self.parent_run.event_id != self.parent_event.internal_id
            || self.finish.run_id != self.parent_run.run_id
            || !is_sha256(&self.parent_run.row_sha256)
            || !is_sha256(&self.parent_event.row_sha256)
            || !is_sha256(&self.finish.output_sha256)
            || self.generated_events.len() > MAX_COMPACT_GENERATED_EVENTS
            || self.matches.len() > MAX_COMPACT_DECISIONS
        {
            return Err(CompactEvidenceError::Invalid);
        }
        for (index, event) in self.generated_events.iter().enumerate() {
            if usize::from(event.generated_index) != index
                || event.rowid <= 0
                || !is_sha256(&event.event_sha256)
                || event.external_id.is_empty()
            {
                return Err(CompactEvidenceError::Invalid);
            }
        }
        if !self.matches.windows(2).all(|pair| {
            (pair[0].generated_index, &pair[0].function_id)
                < (pair[1].generated_index, &pair[1].function_id)
        }) {
            return Err(CompactEvidenceError::Invalid);
        }
        for decision in &self.matches {
            decision.validate(&self.generated_events)?;
        }
        Ok(())
    }
}

impl GeneratedEventCommitmentV2 {
    fn from_payload_event(
        generated_index: u16,
        event: &TerminalGeneratedEventView,
        row: &EventRowFactsV2,
    ) -> Result<Self, CompactEvidenceError> {
        validate_event_row(generated_index, event, row)?;
        let event_row_sha256 = event_row_sha256(row);
        let mut hasher = Sha256::new();
        hasher.update(b"inngest.match-generated-event.v2\0");
        hasher.update(generated_index.to_be_bytes());
        hasher.update(row.rowid.to_be_bytes());
        hasher.update(row.internal_id);
        frame(&mut hasher, event.external_id.as_bytes());
        frame(&mut hasher, event.internal_id.as_bytes());
        frame(&mut hasher, event.publication_json.as_bytes());
        frame(&mut hasher, event.delivery_event_json.as_bytes());
        frame(&mut hasher, event.sql_data_json.as_bytes());
        frame(&mut hasher, event.sql_user_json.as_bytes());
        frame(&mut hasher, event_row_sha256.as_bytes());
        Ok(Self {
            generated_index,
            rowid: row.rowid,
            internal_id: row.internal_id,
            external_id: event.external_id.clone(),
            event_sha256: finish_hash(hasher),
        })
    }
}

impl CompactRunRefV2 {
    fn from_snapshot(snapshot: &RunSnapshot) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"inngest.match-run-row.v2\0");
        hasher.update(snapshot.rowid.to_be_bytes());
        hasher.update(snapshot.run_id);
        frame(&mut hasher, snapshot.run_started_at.as_bytes());
        frame(&mut hasher, snapshot.function_id.as_bytes());
        hasher.update(snapshot.function_version.to_be_bytes());
        frame(&mut hasher, snapshot.trigger_type.as_bytes());
        hasher.update(snapshot.event_id);
        frame_option_bytes(
            &mut hasher,
            snapshot.batch_id.as_ref().map(|value| value.as_slice()),
        );
        frame_option_bytes(
            &mut hasher,
            snapshot
                .original_run_id
                .as_ref()
                .map(|value| value.as_slice()),
        );
        frame_option(&mut hasher, snapshot.cron.as_deref());
        frame(&mut hasher, snapshot.workspace_id.as_bytes());
        frame(&mut hasher, snapshot.original_row_json.as_bytes());
        Self {
            rowid: snapshot.rowid,
            run_id: snapshot.run_id,
            event_id: snapshot.event_id,
            function_id: snapshot.function_id.clone(),
            function_version: snapshot.function_version,
            workspace_id: snapshot.workspace_id.clone(),
            row_sha256: finish_hash(hasher),
        }
    }

    pub(crate) fn verify_snapshot(
        &self,
        snapshot: &RunSnapshot,
    ) -> Result<(), CompactEvidenceError> {
        if self != &Self::from_snapshot(snapshot) {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(())
    }
}

impl CompactEventRefV2 {
    fn from_row(row: &EventRowFactsV2) -> Self {
        Self {
            rowid: row.rowid,
            internal_id: row.internal_id,
            event_id: row.event_id.clone(),
            row_sha256: event_row_sha256(row),
        }
    }

    pub(crate) fn verify_row(&self, row: &EventRowFactsV2) -> Result<(), CompactEvidenceError> {
        if self != &Self::from_row(row) {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(())
    }
}

impl CompactFinishRefV2 {
    fn from_snapshot(snapshot: &FinishSnapshot) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"inngest.match-finish-row.v2\0");
        hasher.update(snapshot.rowid.to_be_bytes());
        hasher.update(snapshot.run_id);
        frame(&mut hasher, snapshot.status.as_bytes());
        hasher.update(snapshot.completed_step_count.to_be_bytes());
        frame(&mut hasher, snapshot.created_at.as_bytes());
        frame(&mut hasher, snapshot.output.as_bytes());
        Self {
            rowid: snapshot.rowid,
            run_id: snapshot.run_id,
            status: snapshot.status.clone(),
            completed_step_count: snapshot.completed_step_count,
            created_at: snapshot.created_at.clone(),
            output_sha256: finish_hash(hasher),
        }
    }

    pub(crate) fn verify_snapshot(
        &self,
        snapshot: &FinishSnapshot,
    ) -> Result<(), CompactEvidenceError> {
        if self != &Self::from_snapshot(snapshot) {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(())
    }
}

impl CompactMatchDecisionV2 {
    fn from_v1(decision: &MatchDecision) -> Result<Self, CompactEvidenceError> {
        let disposition = match &decision.disposition {
            MatchDisposition::Skipped { reason } => CompactMatchDispositionV2::Skipped {
                reason: reason.clone(),
            },
            MatchDisposition::Deduplicated { reservation } => {
                CompactMatchDispositionV2::Deduplicated {
                    reservation: CompactReservationV2::from_v1(reservation),
                }
            }
            MatchDisposition::Scheduled {
                reservation,
                run_association,
                internal_event_id,
                outbox,
                source_payload,
                source_sha256,
            } => CompactMatchDispositionV2::Scheduled {
                scheduled: CompactScheduledRunV2::from_v1(
                    reservation,
                    run_association,
                    internal_event_id,
                    outbox,
                    source_payload,
                    source_sha256,
                )?,
            },
            MatchDisposition::BatchHeld { batch_id } => CompactMatchDispositionV2::BatchHeld {
                batch_id: batch_id.clone(),
            },
            MatchDisposition::BatchScheduled { scheduled } => {
                CompactMatchDispositionV2::BatchScheduled {
                    scheduled: Box::new(CompactBatchScheduleV2::from_v1(scheduled)?),
                }
            }
            MatchDisposition::BatchStartedAndHeld {
                held_batch_id,
                scheduled,
            } => CompactMatchDispositionV2::BatchStartedAndHeld {
                held_batch_id: held_batch_id.clone(),
                scheduled: scheduled
                    .as_deref()
                    .map(CompactBatchScheduleV2::from_v1)
                    .transpose()?
                    .map(Box::new),
            },
        };
        Ok(Self {
            generated_index: u16::from(decision.generated_index),
            function_id: decision.function_id.clone(),
            app_id: decision.app_id.clone(),
            function_version: decision.function_version,
            configuration_sha256: decision.configuration_sha256.clone(),
            matching_trigger_indices: decision.matching_trigger_indices.clone(),
            disposition,
        })
    }

    fn validate(
        &self,
        generated_events: &[GeneratedEventCommitmentV2],
    ) -> Result<(), CompactEvidenceError> {
        if usize::from(self.generated_index) >= generated_events.len()
            || self.function_id.is_empty()
            || !is_sha256(&self.configuration_sha256)
            || self.matching_trigger_indices.is_empty()
            || !self
                .matching_trigger_indices
                .windows(2)
                .all(|pair| pair[0] < pair[1])
        {
            return Err(CompactEvidenceError::Invalid);
        }
        match &self.disposition {
            CompactMatchDispositionV2::Skipped { reason: _ } => {}
            CompactMatchDispositionV2::Deduplicated { reservation } => {
                reservation.validate(&self.function_id)?;
            }
            CompactMatchDispositionV2::Scheduled { scheduled } => {
                let generated = generated_events
                    .get(usize::from(self.generated_index))
                    .ok_or(CompactEvidenceError::Invalid)?;
                scheduled.validate(&self.function_id, Some(generated))?;
            }
            CompactMatchDispositionV2::BatchHeld { batch_id } => {
                if batch_id.is_empty() {
                    return Err(CompactEvidenceError::Invalid);
                }
            }
            CompactMatchDispositionV2::BatchScheduled { scheduled } => {
                if scheduled.batch_id.is_empty() {
                    return Err(CompactEvidenceError::Invalid);
                }
                let generated = generated_events
                    .get(usize::from(self.generated_index))
                    .ok_or(CompactEvidenceError::Invalid)?;
                scheduled
                    .scheduled
                    .validate(&self.function_id, Some(generated))?;
            }
            CompactMatchDispositionV2::BatchStartedAndHeld {
                held_batch_id,
                scheduled,
            } => {
                if held_batch_id.is_empty()
                    || scheduled.as_deref().is_some_and(|receipt| {
                        receipt.batch_id.is_empty() || receipt.batch_id == *held_batch_id
                    })
                {
                    return Err(CompactEvidenceError::Invalid);
                }
                if let Some(receipt) = scheduled {
                    let generated = generated_events
                        .get(usize::from(self.generated_index))
                        .ok_or(CompactEvidenceError::Invalid)?;
                    receipt
                        .scheduled
                        .validate(&self.function_id, Some(generated))?;
                }
            }
        }
        Ok(())
    }
}

impl CompactScheduledRunV2 {
    fn from_v1(
        reservation: &Reservation,
        run: &RunSnapshot,
        internal_event_id: &[u8; 16],
        outbox: &Outbox,
        source_payload: &str,
        source_sha256: &str,
    ) -> Result<Self, CompactEvidenceError> {
        if outbox.payload != source_payload || sha256(source_payload.as_bytes()) != source_sha256 {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(Self {
            reservation: Some(CompactReservationV2::from_v1(reservation)),
            run: CompactRunRefV2::from_snapshot(run),
            internal_event_id: *internal_event_id,
            outbox: CompactOutboxRefV2::from_v1(outbox),
            source_sha256: source_sha256.to_owned(),
        })
    }

    fn from_batch_receipt(receipt: &BatchScheduleReceipt) -> Result<Self, CompactEvidenceError> {
        if receipt.outbox.payload != receipt.source_payload
            || sha256(receipt.source_payload.as_bytes()) != receipt.source_sha256
        {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(Self {
            reservation: None,
            run: CompactRunRefV2::from_snapshot(&receipt.run_association),
            internal_event_id: receipt.internal_event_id,
            outbox: CompactOutboxRefV2::from_v1(&receipt.outbox),
            source_sha256: receipt.source_sha256.clone(),
        })
    }

    fn validate(
        &self,
        function_id: &str,
        generated: Option<&GeneratedEventCommitmentV2>,
    ) -> Result<(), CompactEvidenceError> {
        if let Some(reservation) = &self.reservation {
            reservation.validate(function_id)?;
        }
        if self.run.rowid <= 0
            || self.run.event_id != self.internal_event_id
            || self.run.function_id != function_id
            || !is_sha256(&self.run.row_sha256)
            || self.outbox.id <= 0
            || self.outbox.account_id.is_empty()
            || self.outbox.workspace_id != self.run.workspace_id
            || self.outbox.kind != "schedule_run"
            || self.outbox.dedupe_key.is_empty()
            || !is_sha256(&self.outbox.payload_sha256)
            || !is_sha256(&self.source_sha256)
            || self.outbox.payload_sha256 != self.source_sha256
            || self.reservation.as_ref().is_some_and(|reservation| {
                self.run.run_id != reservation.run_id
                    || self.run.workspace_id != reservation.workspace_id
                    || self.outbox.account_id != reservation.account_id
                    || self.outbox.workspace_id != reservation.workspace_id
            })
            || generated.is_some_and(|event| {
                event.internal_id != self.internal_event_id
                    || self
                        .reservation
                        .as_ref()
                        .is_some_and(|reservation| reservation.event_id != event.external_id)
            })
        {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(())
    }

    pub(crate) fn verify_outbox(&self, outbox: &Outbox) -> Result<(), CompactEvidenceError> {
        self.outbox.verify(outbox)
    }

    pub(crate) fn verify_source_payload(
        &self,
        source_payload: &str,
    ) -> Result<(), CompactEvidenceError> {
        if sha256(source_payload.as_bytes()) != self.source_sha256 {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(())
    }
}

impl CompactBatchScheduleV2 {
    fn from_v1(receipt: &BatchScheduleReceipt) -> Result<Self, CompactEvidenceError> {
        Ok(Self {
            batch_id: receipt.batch_id.clone(),
            scheduled: CompactScheduledRunV2::from_batch_receipt(receipt)?,
        })
    }
}

impl CompactReservationV2 {
    fn from_v1(reservation: &Reservation) -> Self {
        Self {
            account_id: reservation.account_id.clone(),
            workspace_id: reservation.workspace_id.clone(),
            function_id: reservation.function_id.clone(),
            event_id: reservation.event_id.clone(),
            run_id: reservation.run_id,
            created_at_ms: reservation.created_at_ms,
            expires_at_ms: reservation.expires_at_ms,
        }
    }

    fn validate(&self, function_id: &str) -> Result<(), CompactEvidenceError> {
        if self.account_id.is_empty()
            || self.workspace_id.is_empty()
            || self.function_id != function_id
            || self.event_id.is_empty()
            || self.created_at_ms < 1
            || self.expires_at_ms <= self.created_at_ms
        {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(())
    }
}

impl CompactOutboxRefV2 {
    fn from_v1(outbox: &Outbox) -> Self {
        Self {
            id: outbox.id,
            account_id: outbox.account_id.clone(),
            workspace_id: outbox.workspace_id.clone(),
            dedupe_key: outbox.dedupe_key.clone(),
            kind: outbox.kind.clone(),
            payload_sha256: sha256(outbox.payload.as_bytes()),
        }
    }

    pub(crate) fn verify(&self, outbox: &Outbox) -> Result<(), CompactEvidenceError> {
        if self != &Self::from_v1(outbox) {
            return Err(CompactEvidenceError::Invalid);
        }
        Ok(())
    }
}

fn validate_event_row(
    generated_index: u16,
    event: &TerminalGeneratedEventView,
    row: &EventRowFactsV2,
) -> Result<(), CompactEvidenceError> {
    if event.generated_index != generated_index
        || row.rowid <= 0
        || event.external_id.is_empty()
        || event.external_id != row.event_id
        || canonical_ulid(&event.internal_id) != Some(row.internal_id)
        || row.event_data != event.sql_data_json
        || row.event_user != event.sql_user_json
    {
        return Err(CompactEvidenceError::Invalid);
    }
    if canonical_ulid(&event.external_id).is_none() {
        return Err(CompactEvidenceError::Invalid);
    }
    let mut delivery_json: Value = serde_json::from_str(&event.delivery_event_json)
        .map_err(|_| CompactEvidenceError::Invalid)?;
    let delivery_object = delivery_json
        .as_object_mut()
        .ok_or(CompactEvidenceError::Invalid)?;
    if delivery_object.get("user").is_some_and(|user| {
        !user.is_null() && !user.as_object().is_some_and(serde_json::Map::is_empty)
    }) {
        return Err(CompactEvidenceError::Invalid);
    }
    delivery_object.insert("user".to_owned(), Value::Null);
    let delivery: native_step_state::schedule::ScheduleEvent =
        serde_json::from_value(delivery_json).map_err(|_| CompactEvidenceError::Invalid)?;
    let event_data: Value =
        serde_json::from_str(&event.sql_data_json).map_err(|_| CompactEvidenceError::Invalid)?;
    let go_user = native_step_state::go_json::go_json(&delivery.user)
        .map_err(|_| CompactEvidenceError::Invalid)?;
    let user_matches = row.event_user == go_user
        || (delivery
            .user
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
            && row.event_user == "null");
    if delivery.id != event.external_id
        || delivery.name != row.event_name
        || delivery.v != row.event_v
        || delivery.data != event_data
        || !user_matches
        || !timestamp_matches(&row.event_ts, delivery.ts)
    {
        return Err(CompactEvidenceError::Invalid);
    }
    Ok(())
}

fn timestamp_matches(raw: &str, expected_ms: i64) -> bool {
    if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(raw) {
        return timestamp.timestamp_millis() == expected_ms;
    }
    chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f")
        .ok()
        .is_some_and(|timestamp| timestamp.and_utc().timestamp_millis() == expected_ms)
}

fn event_row_sha256(row: &EventRowFactsV2) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"inngest.event-row.v2\0");
    hasher.update(row.rowid.to_be_bytes());
    hasher.update(row.internal_id);
    frame_option(&mut hasher, row.account_id.as_deref());
    frame_option(&mut hasher, row.workspace_id.as_deref());
    frame_option(&mut hasher, row.source.as_deref());
    frame_option(&mut hasher, row.source_id.as_deref());
    frame(&mut hasher, row.received_at.as_bytes());
    frame(&mut hasher, row.event_id.as_bytes());
    frame(&mut hasher, row.event_name.as_bytes());
    frame(&mut hasher, row.event_data.as_bytes());
    frame(&mut hasher, row.event_user.as_bytes());
    frame_option(&mut hasher, row.event_v.as_deref());
    frame(&mut hasher, row.event_ts.as_bytes());
    frame(&mut hasher, row.original_row_json.as_bytes());
    finish_hash(hasher)
}

fn frame_option(hasher: &mut Sha256, value: Option<&str>) {
    match value {
        Some(value) => {
            hasher.update([1]);
            frame(hasher, value.as_bytes());
        }
        None => hasher.update([0]),
    }
}

fn frame_option_bytes(hasher: &mut Sha256, value: Option<&[u8]>) {
    match value {
        Some(value) => {
            hasher.update([1]);
            frame(hasher, value);
        }
        None => hasher.update([0]),
    }
}

fn frame(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn finish_hash(hasher: Sha256) -> String {
    format!("{:x}", hasher.finalize())
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn canonical_ulid(value: &str) -> Option<[u8; 16]> {
    Ulid::from_string(value)
        .ok()
        .filter(|parsed| parsed.to_string() == value)
        .map(|parsed| parsed.to_bytes())
}

#[derive(Default)]
struct CappedWriter {
    bytes: Vec<u8>,
    limit_hit: bool,
}

impl Write for CappedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_COMPACT_MATCH_EVIDENCE_BYTES - self.bytes.len() {
            self.limit_hit = true;
            return Err(io::Error::other(
                "compact terminal evidence exceeds retained evidence profile",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::internal_source::MatchDecision;
    use native_step_state::{
        operation::SourceFacts,
        terminal::{
            PinnedEventIdentityV1, TerminalBinding, TerminalInputV1, TerminalOutputV1,
            TerminalPayload, TerminalStatus,
        },
    };
    use serde_json::{Value, json};

    fn terminal(output: &str) -> (TerminalPayload, TerminalPayloadView) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let binding = TerminalBinding::from_data(
            serde_json::from_value::<SourceFacts>(fixture["source"].clone()).unwrap(),
            fixture["metadata_identifier"].as_str().unwrap().to_owned(),
        )
        .unwrap();
        let payload = TerminalPayload::new(
            &binding,
            TerminalInputV1 {
                status: TerminalStatus::Completed,
                finished_at_ms: 1_700_000_001_000,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Text(output.to_owned()),
                error_json: None,
                pinned_ids: vec![PinnedEventIdentityV1 {
                    external_id: "01HF7YATZ8000000000000001A".into(),
                    internal_id: "01HF7YATZ8000000000000001B".into(),
                }],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();
        let view = TerminalPayloadView::from_bytes(payload.as_bytes(), payload.digest(), &binding)
            .unwrap();
        (payload, view)
    }

    fn run_snapshot() -> RunSnapshot {
        RunSnapshot {
            rowid: 1,
            run_id: source_run_id(),
            run_started_at: "2023-11-14T22:13:20.000Z".into(),
            function_id: "00000000-0000-0000-0000-000000000001".into(),
            function_version: 1,
            trigger_type: "event".into(),
            event_id: source_event_id(),
            batch_id: None,
            original_run_id: None,
            cron: None,
            workspace_id: "00000000-0000-4000-b000-000000000000".into(),
            original_row_json: "{}".into(),
        }
    }

    fn event_row(event: &TerminalGeneratedEventView, rowid: i64) -> EventRowFactsV2 {
        let internal_id = canonical_ulid(&event.internal_id).unwrap();
        let mut delivery: Value = serde_json::from_str(&event.delivery_event_json).unwrap();
        delivery
            .as_object_mut()
            .unwrap()
            .insert("user".to_owned(), Value::Null);
        let delivery: native_step_state::schedule::ScheduleEvent =
            serde_json::from_value(delivery).unwrap();
        let event_ts = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(delivery.ts)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        EventRowFactsV2 {
            rowid,
            internal_id,
            account_id: None,
            workspace_id: None,
            source: None,
            source_id: None,
            received_at: "2023-11-14 22:13:21".into(),
            event_id: event.external_id.clone(),
            event_name: delivery.name,
            event_data: event.sql_data_json.clone(),
            event_user: event.sql_user_json.clone(),
            event_v: delivery.v,
            event_ts,
            original_row_json: "{}".into(),
        }
    }

    fn parent_event_row() -> EventRowFactsV2 {
        EventRowFactsV2 {
            rowid: 2,
            internal_id: source_event_id(),
            account_id: None,
            workspace_id: None,
            source: None,
            source_id: None,
            received_at: "2023-11-14 22:13:20".into(),
            event_id: "external-parent".into(),
            event_name: "test/schedule".into(),
            event_data: r#"{"initial":true}"#.into(),
            event_user: "{}".into(),
            event_v: None,
            event_ts: "2023-11-14T22:13:20.000Z".into(),
            original_row_json: "{}".into(),
        }
    }

    fn finish_snapshot() -> FinishSnapshot {
        FinishSnapshot {
            rowid: 3,
            run_id: source_run_id(),
            status: "Completed".into(),
            completed_step_count: 0,
            created_at: "2023-11-14T22:13:21.000Z".into(),
            output: r#""done""#.into(),
        }
    }

    fn source_run_id() -> [u8; 16] {
        Ulid::from_string("01HF7YAT000000000000000001")
            .unwrap()
            .to_bytes()
    }

    fn source_event_id() -> [u8; 16] {
        Ulid::from_string("01HF7YAT000000000000000002")
            .unwrap()
            .to_bytes()
    }

    fn snapshot(
        row: &EventRowFactsV2,
        generated: Option<&TerminalGeneratedEventView>,
    ) -> EventSnapshot {
        EventSnapshot {
            rowid: row.rowid,
            internal_id: row.internal_id,
            account_id: row.account_id.clone(),
            workspace_id: row.workspace_id.clone(),
            source: row.source.clone(),
            source_id: row.source_id.clone(),
            received_at: row.received_at.clone(),
            event_id: row.event_id.clone(),
            event_name: row.event_name.clone(),
            event_data: row.event_data.clone(),
            event_user: row.event_user.clone(),
            event_v: row.event_v.clone(),
            event_ts: row.event_ts.clone(),
            original_row_json: row.original_row_json.clone(),
            generated_index: generated.map(|event| event.generated_index as u8),
            publication_json: generated.map(|event| event.publication_json.clone()),
            delivery_event_json: generated.map(|event| event.delivery_event_json.clone()),
        }
    }

    #[test]
    fn compact_evidence_round_trips_and_replays_exact_generated_bytes() {
        let (payload, view) = terminal("done");
        let event = view.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let parent_event = parent_event_row();
        let legacy = MatchEvidenceV1 {
            v: 1,
            terminal_sha256: payload.digest().to_owned(),
            parent_run: run_snapshot(),
            parent_event: snapshot(&parent_event, None),
            finish: FinishSnapshot {
                output: payload.payload().finish_output.clone(),
                ..finish_snapshot()
            },
            generated_events: vec![snapshot(&row, Some(&event))],
            matches: vec![],
        };
        let evidence = CompactMatchEvidenceV2::from_v1(&legacy, &view).unwrap();
        let bytes = evidence.bounded_bytes().unwrap();
        let decoded = CompactMatchEvidenceV2::from_bounded_bytes(&bytes).unwrap();
        assert_eq!(decoded, evidence);
        decoded.verify_replay(&view, [row.clone()]).unwrap();

        let mut changed_row = row;
        changed_row.event_data.push(' ');
        assert_eq!(
            decoded.verify_replay(&view, [changed_row]),
            Err(CompactEvidenceError::Invalid)
        );

        let (changed_payload, changed_view) = terminal("different");
        let mut changed_evidence = decoded.clone();
        changed_evidence.terminal_sha256 = changed_payload.digest().to_owned();
        let changed_evidence =
            CompactMatchEvidenceV2::from_bounded_bytes(&changed_evidence.bounded_bytes().unwrap())
                .unwrap();
        let changed_event = changed_view.generated_at(0).unwrap().unwrap();
        assert_eq!(
            changed_evidence.verify_replay(&changed_view, [event_row(&changed_event, 4)]),
            Err(CompactEvidenceError::Invalid),
            "changing the mutable envelope digest cannot repair a stale per-index commitment"
        );
    }

    #[test]
    fn compact_evidence_rejects_bad_order_unknown_fields_and_index_aliases() {
        let (payload, view) = terminal("done");
        let event = view.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let parent_event = parent_event_row();
        let legacy = MatchEvidenceV1 {
            v: 1,
            terminal_sha256: payload.digest().to_owned(),
            parent_run: run_snapshot(),
            parent_event: snapshot(&parent_event, None),
            finish: FinishSnapshot {
                output: payload.payload().finish_output.clone(),
                ..finish_snapshot()
            },
            generated_events: vec![snapshot(&row, Some(&event))],
            matches: vec![],
        };
        let evidence = CompactMatchEvidenceV2::from_v1(&legacy, &view).unwrap();
        let mut malformed = evidence.clone();
        malformed.generated_events[0].generated_index = 1;
        assert_eq!(
            malformed.bounded_bytes(),
            Err(CompactEvidenceError::Invalid)
        );
        assert_eq!(
            malformed.verify_replay(&view, [row.clone()]),
            Err(CompactEvidenceError::Invalid),
            "replay revalidates the in-memory evidence structure before checking row bytes"
        );

        let mut unknown: Value =
            serde_json::from_slice(&evidence.bounded_bytes().unwrap()).unwrap();
        unknown["unexpected"] = json!(true);
        let bytes = serde_json::to_vec(&unknown).unwrap();
        assert_eq!(
            CompactMatchEvidenceV2::from_bounded_bytes(&bytes),
            Err(CompactEvidenceError::Invalid)
        );
    }

    #[test]
    fn compact_evidence_rejects_parent_run_not_bound_to_terminal_source() {
        let (payload, view) = terminal("done");
        let event = view.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let parent_event = parent_event_row();
        let mut parent_run = run_snapshot();
        parent_run.run_id = [9; 16];
        let legacy = MatchEvidenceV1 {
            v: 1,
            terminal_sha256: payload.digest().to_owned(),
            parent_run,
            parent_event: snapshot(&parent_event, None),
            finish: FinishSnapshot {
                output: payload.payload().finish_output.clone(),
                ..finish_snapshot()
            },
            generated_events: vec![snapshot(&row, Some(&event))],
            matches: vec![],
        };
        assert_eq!(
            CompactMatchEvidenceV2::from_v1(&legacy, &view),
            Err(CompactEvidenceError::Invalid)
        );
    }

    #[test]
    fn compact_evidence_rejects_finish_fields_not_bound_to_terminal() {
        let (_payload, view) = terminal("done");
        let event = view.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let parent_run = run_snapshot();
        let parent_event = parent_event_row();

        for field in ["status", "created_at", "completed_step_count", "output"] {
            let mut finish = finish_snapshot();
            match field {
                "status" => finish.status = "Failed".into(),
                "created_at" => finish.created_at.push('x'),
                "completed_step_count" => finish.completed_step_count = 1,
                "output" => finish.output.push(' '),
                _ => unreachable!(),
            }
            assert_eq!(
                CompactMatchEvidenceV2::from_terminal_rows(
                    &view,
                    &parent_run,
                    &EventRowFactsV2::from_snapshot(&snapshot(&parent_event, None)),
                    &finish,
                    [row.clone()],
                    vec![],
                ),
                Err(CompactEvidenceError::Invalid),
                "finish field {field} must be bound to the terminal payload"
            );
        }
    }

    #[test]
    fn compact_batch_started_and_held_requires_distinct_batch_ids() {
        let (payload, view) = terminal("done");
        let event = view.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let source_payload = r#"{"v":4,"batch":"receipt"}"#.to_owned();
        let source_sha256 = sha256(source_payload.as_bytes());
        let internal_event_id = canonical_ulid(&event.internal_id).unwrap();
        let batch_run = RunSnapshot {
            rowid: 5,
            run_id: [4; 16],
            run_started_at: "2023-11-14T22:13:22.000Z".into(),
            function_id: "function".into(),
            function_version: 1,
            trigger_type: "event".into(),
            event_id: internal_event_id,
            batch_id: None,
            original_run_id: None,
            cron: None,
            workspace_id: "workspace".into(),
            original_row_json: "{}".into(),
        };
        let receipt = BatchScheduleReceipt {
            batch_id: "shared-batch".into(),
            run_association: Box::new(batch_run),
            internal_event_id,
            outbox: Outbox {
                id: 6,
                account_id: "account".into(),
                workspace_id: "workspace".into(),
                dedupe_key: "schedule:child".into(),
                kind: "schedule_run".into(),
                payload: source_payload.clone(),
            },
            source_payload,
            source_sha256,
        };
        let decision = MatchDecision {
            generated_index: 0,
            function_id: "function".into(),
            app_id: None,
            function_version: Some(1),
            configuration_sha256: "a".repeat(64),
            matching_trigger_indices: vec![0],
            disposition: MatchDisposition::BatchStartedAndHeld {
                held_batch_id: "shared-batch".into(),
                scheduled: Some(Box::new(receipt)),
            },
        };
        let compact_decision = CompactMatchDecisionV2::from_v1(&decision).unwrap();
        assert_eq!(
            CompactMatchEvidenceV2::from_parts(
                payload.digest().to_owned(),
                &run_snapshot(),
                &parent_event_row(),
                &finish_snapshot(),
                [(event, row)],
                vec![compact_decision],
            ),
            Err(CompactEvidenceError::Invalid)
        );
    }

    #[test]
    fn compact_generated_indices_keep_the_full_v2_u16_range() {
        let (payload, _view) = terminal("done");
        let mut events = Vec::new();
        for index in 0..300_u16 {
            let external_id = Ulid::from(index as u128 + 10_000).to_string();
            let internal_id = Ulid::from(index as u128 + 20_000).to_string();
            let data = json!({"index":index});
            let delivery_event_json = format!(
                "{{\"id\":\"{external_id}\",\"name\":\"inngest/function.finished\",\"data\":{},\"ts\":1700000001000}}",
                serde_json::to_string(&data).unwrap()
            );
            let sql_data_json = serde_json::to_string(&data).unwrap();
            let event = TerminalGeneratedEventView {
                generated_index: index,
                external_id,
                internal_id,
                publication_json: "{}".into(),
                delivery_event_json,
                sql_data_json,
                sql_user_json: "null".into(),
            };
            let row = event_row(&event, i64::from(index) + 10);
            events.push((event, row));
        }
        let run = run_snapshot();
        let evidence = CompactMatchEvidenceV2::from_parts(
            payload.digest().to_owned(),
            &run,
            &parent_event_row(),
            &finish_snapshot(),
            events,
            vec![],
        )
        .unwrap();
        assert_eq!(evidence.generated_events[299].generated_index, 299);
        let decoded =
            CompactMatchEvidenceV2::from_bounded_bytes(&evidence.bounded_bytes().unwrap()).unwrap();
        assert_eq!(decoded.generated_events[299].generated_index, 299);
    }

    #[test]
    fn scheduled_compaction_keeps_revalidation_facts_without_raw_payload_copies() {
        let (payload, view) = terminal("done");
        let event = view.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let source_payload = format!(r#"{{"opaque":"{}"}}"#, "x".repeat(32_000));
        let source_sha256 = sha256(source_payload.as_bytes());
        let reservation = Reservation {
            account_id: "account".into(),
            workspace_id: "workspace".into(),
            function_id: "function".into(),
            event_id: event.external_id.clone(),
            run_id: [4; 16],
            created_at_ms: 100,
            expires_at_ms: 200,
        };
        let run = RunSnapshot {
            rowid: 5,
            run_id: [4; 16],
            run_started_at: "2023-11-14T22:13:22.000Z".into(),
            function_id: "function".into(),
            function_version: 1,
            trigger_type: "event".into(),
            event_id: canonical_ulid(&event.internal_id).unwrap(),
            batch_id: None,
            original_run_id: None,
            cron: None,
            workspace_id: "workspace".into(),
            original_row_json: "{}".into(),
        };
        let outbox = Outbox {
            id: 6,
            account_id: "account".into(),
            workspace_id: "workspace".into(),
            dedupe_key: "schedule:child".into(),
            kind: "schedule_run".into(),
            payload: source_payload.clone(),
        };
        let outbox_for_verify = Outbox {
            id: outbox.id,
            account_id: outbox.account_id.clone(),
            workspace_id: outbox.workspace_id.clone(),
            dedupe_key: outbox.dedupe_key.clone(),
            kind: outbox.kind.clone(),
            payload: outbox.payload.clone(),
        };
        let decision = MatchDecision {
            generated_index: 0,
            function_id: "function".into(),
            app_id: Some("app".into()),
            function_version: Some(1),
            configuration_sha256: "a".repeat(64),
            matching_trigger_indices: vec![0],
            disposition: MatchDisposition::Scheduled {
                reservation,
                run_association: Box::new(run),
                internal_event_id: canonical_ulid(&event.internal_id).unwrap(),
                outbox,
                source_payload: source_payload.clone(),
                source_sha256: source_sha256.clone(),
            },
        };
        let compact_decision = CompactMatchDecisionV2::from_v1(&decision).unwrap();
        let evidence = CompactMatchEvidenceV2::from_parts(
            payload.digest().to_owned(),
            &run_snapshot(),
            &parent_event_row(),
            &finish_snapshot(),
            [(event, row)],
            vec![compact_decision],
        )
        .unwrap();
        let bytes = evidence.bounded_bytes().unwrap();
        let repeated_source_marker = "x".repeat(128);
        assert!(!String::from_utf8_lossy(&bytes).contains(&repeated_source_marker));
        let CompactMatchDispositionV2::Scheduled { scheduled } = &evidence.matches[0].disposition
        else {
            panic!("scheduled disposition");
        };
        scheduled.verify_outbox(&outbox_for_verify).unwrap();
        scheduled.verify_source_payload(&source_payload).unwrap();
        let mut changed_outbox = outbox_for_verify;
        changed_outbox.payload.push(' ');
        assert_eq!(
            scheduled.verify_outbox(&changed_outbox),
            Err(CompactEvidenceError::Invalid)
        );

        let mut changed_compact_outbox = evidence.clone();
        let CompactMatchDispositionV2::Scheduled { scheduled } =
            &mut changed_compact_outbox.matches[0].disposition
        else {
            panic!("scheduled disposition");
        };
        scheduled.outbox.payload_sha256 = sha256(b"a different source payload");
        assert_eq!(
            changed_compact_outbox.bounded_bytes(),
            Err(CompactEvidenceError::Invalid),
            "a compact scheduled decision cannot carry separate source/outbox payload hashes"
        );
    }

    #[test]
    fn compact_evidence_writer_stops_at_the_four_mib_profile() {
        let (payload, view) = terminal("done");
        let event = view.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let parent_event = parent_event_row();
        let legacy = MatchEvidenceV1 {
            v: 1,
            terminal_sha256: payload.digest().to_owned(),
            parent_run: run_snapshot(),
            parent_event: snapshot(&parent_event, None),
            finish: FinishSnapshot {
                output: payload.payload().finish_output.clone(),
                ..finish_snapshot()
            },
            generated_events: vec![snapshot(&row, Some(&event))],
            matches: vec![],
        };
        let mut evidence = CompactMatchEvidenceV2::from_v1(&legacy, &view).unwrap();
        evidence.matches.push(CompactMatchDecisionV2 {
            generated_index: 0,
            function_id: "function".into(),
            app_id: None,
            function_version: None,
            configuration_sha256: "a".repeat(64),
            matching_trigger_indices: vec![0],
            disposition: CompactMatchDispositionV2::Skipped {
                reason: "x".repeat(MAX_COMPACT_MATCH_EVIDENCE_BYTES + 1),
            },
        });
        assert_eq!(
            evidence.bounded_bytes(),
            Err(CompactEvidenceError::Oversize)
        );
    }
}
