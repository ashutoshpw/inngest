//! Inactive compact V2 evidence codec for terminal fanout.
//!
//! The registered V32 SQLite schema migration enforces the envelope, bounded decision
//! indices, row/link identities, and equality with the terminal payload's
//! commitment manifest. Rust replay still reopens the canonical terminal
//! payload, expands each event by index, reads the linked row, validates its
//! semantic fields, and recomputes each commitment. A stored digest alone
//! grants no authority.
#![allow(dead_code)]

use crate::internal_source::{
    BatchScheduleReceipt, EventSnapshot, FinishSnapshot, MatchDecision, MatchDisposition,
    MatchEvidenceV1, Outbox, Reservation, RunSnapshot,
};
use native_step_state::{
    operation::SourceAuthority,
    schedule::{
        PreparedScheduleV1, ScheduleEvent, ScheduleSource, ScheduleSourceRerunV3, ScheduleSourceV1,
    },
    terminal::{
        InternalBatchMemberVersioned, InternalScheduleBatchVersionedV4, InternalSourceVersionedV2,
        TerminalGeneratedEventCursor, TerminalGeneratedEventView, TerminalPayloadView,
        TerminalProvenanceWire,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};
#[cfg(test)]
use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
type GeneratedTerminalLinksV2 = BTreeMap<u16, (Option<i64>, Option<Vec<u8>>)>;
use std::io::{self, Write};
use ulid::Ulid;

/// Apply the registered SQLite schema migration in tests.
#[cfg(test)]
pub(crate) async fn apply_v32_test_migration(pool: &sqlx::SqlitePool) {
    crate::migrations::migrate(pool)
        .await
        .expect("apply registered V32 SQLite migration");
}

pub(crate) const MAX_COMPACT_MATCH_EVIDENCE_BYTES: usize = 4 * 1024 * 1024;
const MAX_COMPACT_DECISIONS: usize = MAX_COMPACT_MATCH_EVIDENCE_BYTES / 128;
const MAX_COMPACT_GENERATED_EVENTS: usize =
    native_step_state::terminal::MAX_COMPACT_FINALIZE_EVENTS;
const SUPPORTED_SKIP_REASONS: &[&str] = &[
    "invalid_configuration",
    "no_matching_trigger",
    "invalid_function_version",
    "unsupported_trigger",
    "unsupported_connect",
    "invalid_app",
    "unsupported_configuration",
    "batch_schedule_skipped",
    "unsupported_representation",
    "source_oversize",
];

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
        scheduled: Box<CompactScheduledRunV2>,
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
        let mut builder =
            CompactMatchEvidenceV2Builder::new(terminal, parent_run, parent_event, finish)?;
        let mut matches = matches.into_iter().peekable();
        for index in 0..count {
            let row = rows.next().ok_or(CompactEvidenceError::Invalid)?;
            let generated_index =
                u16::try_from(index).map_err(|_| CompactEvidenceError::Invalid)?;
            let mut event_matches = Vec::new();
            while matches
                .peek()
                .is_some_and(|decision| decision.generated_index == generated_index)
            {
                event_matches.push(matches.next().ok_or(CompactEvidenceError::Invalid)?);
            }
            if matches
                .peek()
                .is_some_and(|decision| decision.generated_index < generated_index)
            {
                return Err(CompactEvidenceError::Invalid);
            }
            builder
                .next_pending_event()?
                .ok_or(CompactEvidenceError::Invalid)?
                .commit(&row, event_matches)?;
        }
        if rows.next().is_some() || matches.next().is_some() {
            return Err(CompactEvidenceError::Invalid);
        }
        builder.finish()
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

    /// Validate one generated event and its exact physical row without
    /// retaining the rest of the fanout. The V31 SQL manifest binds row IDs
    /// and order; this recomputes the payload-to-row commitment at read time.
    pub(crate) fn verify_generated_at(
        &self,
        terminal: &TerminalPayloadView,
        generated_index: u16,
        row: &EventRowFactsV2,
    ) -> Result<(), CompactEvidenceError> {
        self.validate()?;
        self.verify_generated_at_validated(terminal, generated_index, row)
    }

    fn verify_generated_at_validated(
        &self,
        terminal: &TerminalPayloadView,
        generated_index: u16,
        row: &EventRowFactsV2,
    ) -> Result<(), CompactEvidenceError> {
        let event = terminal
            .generated_at(generated_index)
            .map_err(|_| CompactEvidenceError::Invalid)?
            .ok_or(CompactEvidenceError::Invalid)?;
        self.verify_generated_view_validated(terminal, generated_index, &event, row)
    }

    fn verify_generated_view_validated(
        &self,
        terminal: &TerminalPayloadView,
        generated_index: u16,
        event: &TerminalGeneratedEventView,
        row: &EventRowFactsV2,
    ) -> Result<(), CompactEvidenceError> {
        if terminal.digest() != self.terminal_sha256
            || terminal.generated_count() != self.generated_events.len()
            || self.parent_run.run_id != terminal.source().run_id
        {
            return Err(CompactEvidenceError::Invalid);
        }
        let expected = self
            .generated_events
            .get(usize::from(generated_index))
            .filter(|expected| expected.generated_index == generated_index)
            .ok_or(CompactEvidenceError::Invalid)?;
        let actual = GeneratedEventCommitmentV2::from_payload_event(generated_index, event, row)?;
        if &actual != expected {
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

/// Incremental V2 evidence construction for an event-major terminal writer.
/// Generated event JSON is transient: only its bounded row commitment is kept.
pub(crate) struct CompactMatchEvidenceV2Builder<'a> {
    generated: TerminalGeneratedEventCursor<'a>,
    pending_generated: Option<TerminalGeneratedEventView>,
    terminal_sha256: String,
    expected_generated_count: usize,
    expected_finish: TerminalFinishBindingV2,
    finish_output_sha256: String,
    parent_run: CompactRunRefV2,
    parent_event: CompactEventRefV2,
    finish: CompactFinishRefV2,
    generated_events: Vec<GeneratedEventCommitmentV2>,
    matches: Vec<CompactMatchDecisionV2>,
}

/// A pending step borrows the builder's retained generated event. Its commit
/// operation binds the physical row and match decisions to that same event.
pub(crate) struct CompactMatchPendingEvent<'builder, 'payload> {
    builder: &'builder mut CompactMatchEvidenceV2Builder<'payload>,
}

impl CompactMatchPendingEvent<'_, '_> {
    pub(crate) fn event(&self) -> &TerminalGeneratedEventView {
        self.builder
            .pending_generated
            .as_ref()
            .expect("pending event is retained until commit")
    }

    pub(crate) fn terminal_sha256(&self) -> &str {
        &self.builder.terminal_sha256
    }

    pub(crate) fn commit(
        self,
        row: &EventRowFactsV2,
        decisions: Vec<CompactMatchDecisionV2>,
    ) -> Result<(), CompactEvidenceError> {
        let event = self
            .builder
            .pending_generated
            .as_ref()
            .ok_or(CompactEvidenceError::Invalid)?;
        if self.builder.generated_events.len() >= self.builder.expected_generated_count
            || self.builder.generated_events.len() >= MAX_COMPACT_GENERATED_EVENTS
            || decisions.len() > MAX_COMPACT_DECISIONS - self.builder.matches.len()
            || decisions
                .iter()
                .any(|decision| decision.generated_index != event.generated_index)
        {
            return Err(CompactEvidenceError::Invalid);
        }
        let expected_index = u16::try_from(self.builder.generated_events.len())
            .map_err(|_| CompactEvidenceError::Invalid)?;
        if event.generated_index != expected_index {
            return Err(CompactEvidenceError::Invalid);
        }
        let commitment =
            GeneratedEventCommitmentV2::from_payload_event(expected_index, event, row)?;
        self.builder.generated_events.push(commitment);
        self.builder.matches.extend(decisions);
        self.builder.pending_generated = None;
        Ok(())
    }
}

struct TerminalFinishBindingV2 {
    run_id: [u8; 16],
    status: String,
    completed_step_count: u32,
    created_at: String,
    output_sha256: String,
}

impl<'a> CompactMatchEvidenceV2Builder<'a> {
    pub(crate) fn new(
        terminal: &'a TerminalPayloadView,
        parent_run: &RunSnapshot,
        parent_event: &EventRowFactsV2,
        finish: &FinishSnapshot,
    ) -> Result<Self, CompactEvidenceError> {
        let generated = terminal
            .generated_cursor()
            .map_err(|_| CompactEvidenceError::Invalid)?;
        Ok(Self::with_expected_generated_count(
            terminal,
            parent_run,
            parent_event,
            finish,
            terminal.generated_count(),
            generated,
        ))
    }

    fn with_expected_generated_count(
        terminal: &'a TerminalPayloadView,
        parent_run: &RunSnapshot,
        parent_event: &EventRowFactsV2,
        finish: &FinishSnapshot,
        expected_generated_count: usize,
        generated: TerminalGeneratedEventCursor<'a>,
    ) -> Self {
        Self {
            generated,
            terminal_sha256: terminal.digest().to_owned(),
            expected_generated_count,
            expected_finish: TerminalFinishBindingV2 {
                run_id: terminal.source().run_id,
                status: terminal.status().as_str().to_owned(),
                completed_step_count: terminal.completed_step_count(),
                created_at: terminal.finished_at().to_owned(),
                output_sha256: sha256(terminal.finish_output().as_bytes()),
            },
            finish_output_sha256: sha256(finish.output.as_bytes()),
            pending_generated: None,
            parent_run: CompactRunRefV2::from_snapshot(parent_run),
            parent_event: CompactEventRefV2::from_row(parent_event),
            finish: CompactFinishRefV2::from_snapshot(finish),
            generated_events: Vec::with_capacity(expected_generated_count),
            matches: Vec::new(),
        }
    }

    pub(crate) fn push_generated(
        &mut self,
        row: &EventRowFactsV2,
    ) -> Result<(), CompactEvidenceError> {
        self.next_pending_event()?
            .ok_or(CompactEvidenceError::Invalid)?
            .commit(row, Vec::new())
    }

    pub(crate) fn next_pending_event(
        &mut self,
    ) -> Result<Option<CompactMatchPendingEvent<'_, 'a>>, CompactEvidenceError> {
        if self.pending_generated.is_some() {
            return Err(CompactEvidenceError::Invalid);
        }
        if self.generated_events.len() >= self.expected_generated_count {
            return Ok(None);
        }
        let event = self
            .generated
            .next()
            .ok_or(CompactEvidenceError::Invalid)?
            .map_err(|_| CompactEvidenceError::Invalid)?;
        let expected_index = u16::try_from(self.generated_events.len())
            .map_err(|_| CompactEvidenceError::Invalid)?;
        if event.generated_index != expected_index {
            return Err(CompactEvidenceError::Invalid);
        }
        self.pending_generated = Some(event);
        Ok(Some(CompactMatchPendingEvent { builder: self }))
    }

    pub(crate) fn finish(mut self) -> Result<CompactMatchEvidenceV2, CompactEvidenceError> {
        if self.generated_events.len() != self.expected_generated_count
            || self.pending_generated.is_some()
            || self.generated.next().is_some()
            || self.parent_run.run_id != self.expected_finish.run_id
            || self.finish.run_id != self.expected_finish.run_id
            || self.finish.status != self.expected_finish.status
            || self.finish.completed_step_count != self.expected_finish.completed_step_count
            || self.finish.created_at != self.expected_finish.created_at
            || self.finish_output_sha256 != self.expected_finish.output_sha256
        {
            return Err(CompactEvidenceError::Invalid);
        }
        let evidence = CompactMatchEvidenceV2 {
            v: 2,
            terminal_sha256: self.terminal_sha256,
            parent_run: self.parent_run,
            parent_event: self.parent_event,
            finish: self.finish,
            generated_events: self.generated_events,
            matches: self.matches,
        };
        evidence.validate()?;
        Ok(evidence)
    }

    pub(crate) fn finish_bounded(self) -> Result<Vec<u8>, CompactEvidenceError> {
        self.finish()?.bounded_bytes()
    }
}

/// Verify an inactive V31 compact sidecar using bounded, scoped reads. This
/// deliberately accepts only `matches=[]`: it proves that the retained
/// terminal and generated rows replay exactly, but it does not reserve or
/// schedule children. Future disposition handling belongs to a separately
/// sealed format/migration.
pub(crate) async fn verify_v31_no_match_receipt_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
) -> Result<(), crate::operation_store::StoreError> {
    verify_compact_receipt_in(connection, terminal, false).await?;
    Ok(())
}

/// Verify an inactive V32 compact receipt including retained match decisions.
/// This reads only sealed evidence and durable rows; it never consults current
/// registrations or performs matching/scheduling side effects.
pub(crate) async fn verify_v32_receipt_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
) -> Result<(), crate::operation_store::StoreError> {
    let receipt = validate_v32_compact_receipt_in(connection, terminal).await?;
    for decision in &receipt.evidence.matches {
        verify_match_decision_in(connection, terminal, &receipt, decision).await?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) async fn verify_v32_receipt_nested_for_test_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
) -> Result<(), crate::operation_store::StoreError> {
    let receipt = validate_v32_compact_receipt_nested_for_test_in(connection, terminal).await?;
    for decision in &receipt.evidence.matches {
        verify_match_decision_in(connection, terminal, &receipt, decision).await?;
    }
    Ok(())
}

/// Test receipt replay batches exact evidence-linked event rows while
/// preserving each commitment and disposition check without per-row queries.
#[cfg(test)]
pub(crate) async fn verify_v32_receipt_direct_test_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    retained: crate::operation_store::RetainedSource,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let receipt =
        verify_compact_receipt_direct_test_in(connection, terminal, true, retained).await?;
    let generated_rows = receipt.generated_rows.as_ref().ok_or_else(invalid)?;
    let generated_events = receipt.generated_events.as_ref().ok_or_else(invalid)?;
    if generated_events.len() != terminal.generated_count() {
        return Err(invalid());
    }
    let held_batch_validation = HeldBatchValidation::Snapshots(
        read_held_batch_snapshots_in(connection, &receipt, generated_rows, generated_events)
            .await?,
    );
    for decision in &receipt.evidence.matches {
        let commitment = receipt
            .evidence
            .generated_events
            .get(usize::from(decision.generated_index))
            .filter(|commitment| commitment.generated_index == decision.generated_index)
            .ok_or_else(invalid)?;
        let generated_row = generated_rows.get(&commitment.rowid).ok_or_else(invalid)?;
        let generated_event = generated_events
            .get(usize::from(decision.generated_index))
            .ok_or_else(invalid)?;
        verify_match_disposition_with_event_in(
            connection,
            terminal,
            &receipt,
            decision,
            generated_event,
            generated_row,
            &held_batch_validation,
        )
        .await?;
    }
    Ok(())
}

/// Validate the sealed V32 parent facts once, then let an inactive member
/// lookup verify only its selected decision. Keeping this token opaque avoids
/// giving callers an unchecked sidecar or encouraging recursive full replay.
pub(crate) async fn validate_v32_compact_receipt_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
) -> Result<ValidatedCompactReceipt, crate::operation_store::StoreError> {
    verify_compact_receipt_in(connection, terminal, true).await
}

/// Check the batch schedule bindings SQLite cannot derive before the V32
/// insert trigger seals the sidecar. The queue item ID uses Go-compatible
/// xxhash/base36 and source IDs need canonical ULID parsing, so only this
/// trusted Rust write path can prove those relationships at seal time.
pub(crate) async fn validate_v32_batch_receipts_before_seal_in(
    connection: &mut SqliteConnection,
    evidence: &CompactMatchEvidenceV2,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    for decision in &evidence.matches {
        let batch_receipt = match &decision.disposition {
            CompactMatchDispositionV2::BatchScheduled { scheduled } => {
                Some((scheduled.batch_id.as_str(), &scheduled.scheduled, true))
            }
            CompactMatchDispositionV2::BatchStartedAndHeld {
                scheduled: Some(scheduled),
                ..
            } => Some((scheduled.batch_id.as_str(), &scheduled.scheduled, false)),
            _ => None,
        };
        let Some((batch_id, scheduled, require_generated_member)) = batch_receipt else {
            continue;
        };
        let durable_outbox = read_outbox(connection, scheduled.outbox.id).await?;
        scheduled
            .verify_outbox(&durable_outbox.outbox)
            .map_err(|_| invalid())?;
        scheduled
            .verify_source_payload(&durable_outbox.outbox.payload)
            .map_err(|_| invalid())?;
        let source = VerifiedScheduledSource::from_bytes(durable_outbox.outbox.payload.as_bytes())?;
        verify_scheduled_batch_source_kind(&source, decision, batch_id, require_generated_member)?;

        let source_batch_id = source.batch_id().ok_or_else(invalid)?;
        let source_batch_bytes =
            crate::run_status::ulid_bytes(source_batch_id).ok_or_else(invalid)?;
        let source_event_bytes =
            crate::run_status::ulid_bytes(source.internal_event_id()).ok_or_else(invalid)?;
        if source_batch_id != batch_id
            || scheduled.internal_event_id != source_event_bytes
            || scheduled.run.event_id != source_event_bytes
        {
            return Err(invalid());
        }

        let child_run = read_run_snapshot(connection, &scheduled.run.run_id).await?;
        if child_run.batch_id != Some(source_batch_bytes)
            || child_run.event_id != source_event_bytes
        {
            return Err(invalid());
        }
        scheduled
            .run
            .verify_snapshot(&child_run)
            .map_err(|_| invalid())?;

        let witness = PreparedScheduleV1::from_bytes_versioned(
            durable_outbox.prepared_payload.as_bytes(),
            &durable_outbox.prepared_sha256,
        )
        .map_err(|_| invalid())?;
        let queue_item: native_step_state::queue_item::QueueItem =
            serde_json::from_str(witness.queue_item()).map_err(|_| invalid())?;
        let expected_item_id = batch_schedule_item_id(&decision.function_id, batch_id);
        if witness.source_digest() != sha256(durable_outbox.outbox.payload.as_bytes())
            || witness.run_id() != source.identity().run_id
            || witness.item_id() != expected_item_id
            || queue_item.data.identifier.event_ids
                != source_internal_event_ids(&source).ok_or_else(invalid)?
        {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(crate) struct ValidatedCompactReceipt {
    evidence: CompactMatchEvidenceV2,
    retained: crate::operation_store::RetainedSource,
    outbox_id: i64,
    parent_run: RunSnapshot,
    parent_event: EventRowFactsV2,
    finish: FinishSnapshot,
    #[cfg(test)]
    generated_rows: Option<BTreeMap<i64, EventRowFactsV2>>,
    #[cfg(test)]
    generated_events: Option<Vec<TerminalGeneratedEventView>>,
    #[cfg(test)]
    generated_links: Option<GeneratedTerminalLinksV2>,
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) struct GeneratedReceiptProofV2 {
    run_id: [u8; 16],
    terminal_sha256: String,
    evidence: CompactMatchEvidenceV2,
    generated_rows: BTreeMap<i64, EventRowFactsV2>,
    generated_events: Vec<TerminalGeneratedEventView>,
    generated_links: GeneratedTerminalLinksV2,
}

#[cfg(test)]
impl GeneratedReceiptProofV2 {
    pub(crate) fn matches_run(&self, run_id: &[u8; 16]) -> bool {
        &self.run_id == run_id
    }
}

impl ValidatedCompactReceipt {
    #[cfg(test)]
    pub(crate) fn generated_proof(&self, run_id: [u8; 16]) -> Option<GeneratedReceiptProofV2> {
        Some(GeneratedReceiptProofV2 {
            run_id,
            terminal_sha256: self.evidence.terminal_sha256.clone(),
            evidence: self.evidence.clone(),
            generated_rows: self.generated_rows.as_ref()?.clone(),
            generated_events: self.generated_events.as_ref()?.clone(),
            generated_links: self.generated_links.as_ref()?.clone(),
        })
    }
}

pub(crate) struct VerifiedV32Match {
    pub decision: CompactMatchDecisionV2,
    pub generated: TerminalGeneratedEventView,
    pub commitment: GeneratedEventCommitmentV2,
}

/// Verify one selected V32 decision by its full-width generated index and
/// function ID. The parent seal and bounded compact evidence have already
/// been checked by `validate_v32_compact_receipt_in`; this does not rematch or
/// recursively replay every decision in the parent receipt.
pub(crate) async fn verify_v32_selected_match_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    generated_index: u16,
    function_id: &str,
) -> Result<VerifiedV32Match, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let position = receipt.evidence.matches.binary_search_by(|decision| {
        (decision.generated_index, decision.function_id.as_str())
            .cmp(&(generated_index, function_id))
    });
    let decision = receipt
        .evidence
        .matches
        .get(position.map_err(|_| invalid())?)
        .ok_or_else(invalid)?;
    verify_match_decision_in(connection, terminal, receipt, decision).await?;
    let generated = terminal
        .generated_at(generated_index)
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    let commitment = receipt
        .evidence
        .generated_events
        .get(usize::from(generated_index))
        .filter(|commitment| commitment.generated_index == generated_index)
        .cloned()
        .ok_or_else(invalid)?;
    Ok(VerifiedV32Match {
        decision: decision.clone(),
        generated,
        commitment,
    })
}

/// Bind member provenance to its selected V32 decision before checking that
/// decision's disposition. In particular, held decisions may return early
/// when batch rows have already been consumed, so the member's full terminal
/// provenance must be authenticated first.
pub(crate) fn verify_v32_selected_match_provenance(
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    generated_index: u16,
    function_id: &str,
    provenance: &TerminalProvenanceWire,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let position = receipt.evidence.matches.binary_search_by(|decision| {
        (decision.generated_index, decision.function_id.as_str())
            .cmp(&(generated_index, function_id))
    });
    let decision = receipt
        .evidence
        .matches
        .get(position.map_err(|_| invalid())?)
        .ok_or_else(invalid)?;
    let generated = terminal
        .generated_at(generated_index)
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    if !verify_terminal_provenance(terminal, receipt, decision, &generated, provenance) {
        return Err(invalid());
    }
    Ok(())
}

async fn verify_compact_receipt_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    allow_matches: bool,
) -> Result<ValidatedCompactReceipt, crate::operation_store::StoreError> {
    verify_compact_receipt_in_with_test_nested_source(connection, terminal, allow_matches, false)
        .await
}

#[cfg(test)]
pub(crate) async fn validate_v32_compact_receipt_nested_for_test_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
) -> Result<ValidatedCompactReceipt, crate::operation_store::StoreError> {
    Box::pin(verify_compact_receipt_in_with_test_nested_source(
        connection, terminal, true, true,
    ))
    .await
}

#[cfg(test)]
pub(crate) async fn validate_v32_compact_receipt_nested_with_proof_for_test_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    proof: Option<&GeneratedReceiptProofV2>,
) -> Result<ValidatedCompactReceipt, crate::operation_store::StoreError> {
    verify_compact_receipt_in_with_mode(
        connection,
        terminal,
        true,
        true,
        GeneratedEventReadMode::BatchedTest,
        None,
        proof,
    )
    .await
}

#[derive(Clone, Copy)]
enum GeneratedEventReadMode {
    Individual,
    #[cfg(test)]
    BatchedTest,
}

#[cfg(test)]
async fn verify_compact_receipt_direct_test_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    allow_matches: bool,
    retained: crate::operation_store::RetainedSource,
) -> Result<ValidatedCompactReceipt, crate::operation_store::StoreError> {
    verify_compact_receipt_in_with_mode(
        connection,
        terminal,
        allow_matches,
        false,
        GeneratedEventReadMode::BatchedTest,
        Some(retained),
        #[cfg(test)]
        None,
    )
    .await
}

async fn verify_compact_receipt_in_with_test_nested_source(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    allow_matches: bool,
    allow_nested_v2_for_test: bool,
) -> Result<ValidatedCompactReceipt, crate::operation_store::StoreError> {
    #[cfg(test)]
    let generated_event_read_mode = if allow_nested_v2_for_test {
        GeneratedEventReadMode::BatchedTest
    } else {
        GeneratedEventReadMode::Individual
    };
    #[cfg(not(test))]
    let generated_event_read_mode = GeneratedEventReadMode::Individual;
    verify_compact_receipt_in_with_mode(
        connection,
        terminal,
        allow_matches,
        allow_nested_v2_for_test,
        generated_event_read_mode,
        None,
        #[cfg(test)]
        None,
    )
    .await
}

async fn verify_compact_receipt_in_with_mode(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    allow_matches: bool,
    allow_nested_v2_for_test: bool,
    generated_event_read_mode: GeneratedEventReadMode,
    retained_source: Option<crate::operation_store::RetainedSource>,
    #[cfg(test)] cached_generated_proof: Option<&GeneratedReceiptProofV2>,
) -> Result<ValidatedCompactReceipt, crate::operation_store::StoreError> {
    use crate::operation_store::{self, StoreError};

    #[cfg(not(test))]
    let _ = (
        allow_nested_v2_for_test,
        &generated_event_read_mode,
        retained_source,
    );
    let invalid = || StoreError::InvalidSnapshot;
    if terminal.version() != 2 || terminal.generated_count() > MAX_COMPACT_GENERATED_EVENTS {
        return Err(invalid());
    }
    let run_id = terminal.source().run_id;
    #[cfg(test)]
    let retained = match retained_source {
        Some(retained) => retained,
        None => {
            let version = serde_json::from_slice::<serde_json::Value>(
                terminal.source().source_payload.as_bytes(),
            )
            .ok()
            .and_then(|value| value.get("v").and_then(serde_json::Value::as_u64));
            let nested_internal = allow_nested_v2_for_test
                && match version {
                    Some(2) => native_step_state::terminal::InternalSourceVersionedV2::from_bytes(
                        terminal.source().source_payload.as_bytes(),
                        &sha256(terminal.source().source_payload.as_bytes()),
                    )
                    .is_ok_and(|source| {
                        matches!(
                            source.provenance,
                            native_step_state::terminal::TerminalProvenanceWire::V2(_)
                        )
                    }),
                    Some(4) => {
                        native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
                            terminal.source().source_payload.as_bytes(),
                            &sha256(terminal.source().source_payload.as_bytes()),
                        )
                        .is_ok()
                    }
                    _ => false,
                };
            if nested_internal {
                operation_store::retained_source_versioned_receipt_for_test_in(
                    connection,
                    terminal.source(),
                )
                .await?
            } else {
                operation_store::retained_source_in(connection, run_id).await?
            }
        }
    };
    #[cfg(not(test))]
    let retained = operation_store::retained_source_in(connection, run_id).await?;
    if retained.facts != *terminal.source() {
        return Err(StoreError::InvalidSource);
    }
    let outbox_id = match &terminal.source().authority {
        SourceAuthority::Schedule { outbox_id } if *outbox_id > 0 => *outbox_id,
        _ => return Err(StoreError::InvalidSource),
    };

    let finalizations = sqlx::query(
        "SELECT rowid, typeof(payload) AS payload_type,
                octet_length(payload) AS payload_bytes,
                match_evidence IS NULL AS no_match_evidence
         FROM native_finalizations WHERE run_id=? LIMIT 2",
    )
    .bind(run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    if finalizations.len() != 1 {
        return Err(invalid());
    }
    let finalization = &finalizations[0];
    let receipt_rowid: i64 = finalization.try_get("rowid")?;
    if finalization.try_get::<String, _>("payload_type")? != "text"
        || !((1..=native_step_state::terminal::MAX_TERMINAL_BYTES as i64)
            .contains(&finalization.try_get::<i64, _>("payload_bytes")?))
        || finalization.try_get::<i64, _>("no_match_evidence")? != 1
    {
        return Err(invalid());
    }
    let payload: String =
        sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE rowid=? AND run_id=?")
            .bind(receipt_rowid)
            .bind(run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    if payload.as_bytes() != terminal.as_bytes() {
        return Err(invalid());
    }

    let anchors = sqlx::query(
        "SELECT receipt_rowid, legacy_unknown, sealed FROM native_terminal_anchors WHERE run_id=? LIMIT 2",
    )
    .bind(run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    if anchors.len() != 1
        || anchors[0].try_get::<i64, _>("receipt_rowid")? != receipt_rowid
        || anchors[0].try_get::<i64, _>("legacy_unknown")? != 0
        || anchors[0].try_get::<i64, _>("sealed")? != 1
    {
        return Err(invalid());
    }

    let sidecars = sqlx::query(
        "SELECT typeof(evidence) AS evidence_type,
                octet_length(evidence) AS evidence_bytes
         FROM native_terminal_evidence_v2 WHERE run_id=? LIMIT 2",
    )
    .bind(run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    if sidecars.len() != 1
        || sidecars[0].try_get::<String, _>("evidence_type")? != "text"
        || !((1..=MAX_COMPACT_MATCH_EVIDENCE_BYTES as i64)
            .contains(&sidecars[0].try_get::<i64, _>("evidence_bytes")?))
    {
        return Err(invalid());
    }
    let evidence_bytes: String =
        sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    let evidence = CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes())
        .map_err(|_| invalid())?;
    if (!allow_matches && !evidence.matches.is_empty())
        || evidence.terminal_sha256 != terminal.digest()
        || evidence.generated_events.len() != terminal.generated_count()
    {
        return Err(invalid());
    }
    #[cfg(test)]
    if cached_generated_proof.is_some_and(|proof| {
        proof.run_id != run_id
            || proof.terminal_sha256 != terminal.digest()
            || proof.evidence != evidence
    }) {
        return Err(invalid());
    }

    let parent_run = read_run_snapshot(connection, &run_id).await?;
    evidence
        .verify_parent_run(&parent_run)
        .map_err(|_| invalid())?;
    let source_batch_id = retained
        .source
        .batch_id()
        .map(|value| crate::run_status::ulid_bytes(value).ok_or(StoreError::InvalidSource))
        .transpose()?;
    let source_original_run_id = retained
        .source
        .original_run_id()
        .map(|value| crate::run_status::ulid_bytes(value).ok_or(StoreError::InvalidSource))
        .transpose()?;
    if parent_run.run_id != run_id
        || parent_run.batch_id != source_batch_id
        || parent_run.original_run_id != source_original_run_id
    {
        return Err(invalid());
    }
    let statuses = sqlx::query(
        "SELECT function_id, event_internal_id, status FROM native_run_status WHERE run_id=? LIMIT 2",
    )
    .bind(run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    if statuses.len() != 1 {
        return Err(invalid());
    }
    let status_function: String = statuses[0].try_get("function_id")?;
    let status_event: Vec<u8> = statuses[0].try_get("event_internal_id")?;
    let status: String = statuses[0].try_get("status")?;
    if status_function != parent_run.function_id
        || status_event.as_slice() != parent_run.event_id.as_slice()
        || status != terminal.status().as_str().to_ascii_lowercase()
    {
        return Err(invalid());
    }

    let parent_event = read_event_row_facts(connection, evidence.parent_event.rowid).await?;
    if parent_event.internal_id != parent_run.event_id {
        return Err(invalid());
    }
    evidence
        .verify_parent_event(&parent_event)
        .map_err(|_| invalid())?;
    let parent_snapshot = EventSnapshot {
        rowid: parent_event.rowid,
        internal_id: parent_event.internal_id,
        account_id: parent_event.account_id.clone(),
        workspace_id: parent_event.workspace_id.clone(),
        source: parent_event.source.clone(),
        source_id: parent_event.source_id.clone(),
        received_at: parent_event.received_at.clone(),
        event_id: parent_event.event_id.clone(),
        event_name: parent_event.event_name.clone(),
        event_data: parent_event.event_data.clone(),
        event_user: parent_event.event_user.clone(),
        event_v: parent_event.event_v.clone(),
        event_ts: parent_event.event_ts.clone(),
        original_row_json: parent_event.original_row_json.clone(),
        generated_index: None,
        publication_json: None,
        delivery_event_json: None,
    };
    #[cfg(test)]
    let parent_event_value = if let Some(source) = &retained.versioned {
        source.event().map_err(|_| StoreError::InvalidSource)?
    } else {
        retained
            .source
            .event()
            .map_err(|_| StoreError::InvalidSource)?
    };
    #[cfg(not(test))]
    let parent_event_value = retained
        .source
        .event()
        .map_err(|_| StoreError::InvalidSource)?;
    let generated_primary = {
        #[cfg(test)]
        let generated_batch_primary = retained.versioned.as_ref().is_some_and(|source| {
            let Ok(value) =
                native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
                    terminal.source().source_payload.as_bytes(),
                    &sha256(terminal.source().source_payload.as_bytes()),
                )
            else {
                return false;
            };
            value
                .members
                .first()
                .is_some_and(|member| member.provenance.is_some())
                && source.batch_id().is_some()
        });
        #[cfg(test)]
        let generated_batch_primary = generated_batch_primary
            || retained.source.internal_batch().is_some_and(|batch| {
                batch
                    .members
                    .first()
                    .is_some_and(|member| member.provenance.is_some())
            });
        #[cfg(not(test))]
        let generated_batch_primary = retained.source.internal_batch().is_some_and(|batch| {
            batch
                .members
                .first()
                .is_some_and(|member| member.provenance.is_some())
        });
        generated_batch_primary
    } && parent_event_value
        .user
        .as_object()
        .is_some_and(serde_json::Map::is_empty);
    let source_event_matches = if generated_primary {
        parent_snapshot
            .matches_generated_primary_event(
                connection,
                retained.source.internal_event_id(),
                &parent_event_value,
            )
            .await?
    } else {
        parent_snapshot
            .matches_event(
                connection,
                retained.source.internal_event_id(),
                &parent_event_value,
            )
            .await?
    };
    if !source_event_matches {
        return Err(StoreError::InvalidSource);
    }

    let finish = read_finish_snapshot(connection, &run_id).await?;
    evidence.verify_finish(&finish).map_err(|_| invalid())?;
    if finish.status != terminal.status().as_str()
        || finish.completed_step_count != terminal.completed_step_count()
        || finish.created_at != terminal.finished_at()
        || finish.output != terminal.finish_output()
    {
        return Err(invalid());
    }

    let child_link_count = evidence
        .matches
        .iter()
        .filter(|decision| {
            matches!(
                &decision.disposition,
                CompactMatchDispositionV2::Scheduled { .. }
                    | CompactMatchDispositionV2::BatchScheduled { .. }
                    | CompactMatchDispositionV2::BatchStartedAndHeld {
                        scheduled: Some(_),
                        ..
                    }
            )
        })
        .count();
    let child_link_count = i64::try_from(child_link_count)
        .map_err(|_| invalid())?
        .checked_mul(3)
        .ok_or_else(invalid)?;
    let expected_link_count = 5_i64
        .checked_add(i64::try_from(terminal.generated_count()).map_err(|_| invalid())?)
        .and_then(|count| count.checked_add(child_link_count))
        .ok_or_else(invalid)?;
    let link_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_links WHERE receipt_run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    let skipped_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_skipped WHERE receipt_run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    if link_count != expected_link_count || skipped_count != 0 {
        return Err(invalid());
    }
    require_terminal_link(
        connection,
        &run_id,
        "source",
        "parent",
        Some(outbox_id),
        None,
    )
    .await?;
    require_terminal_link(connection, &run_id, "status", "parent", None, Some(&run_id)).await?;
    require_terminal_link(
        connection,
        &run_id,
        "run",
        "parent",
        Some(parent_run.rowid),
        Some(&run_id),
    )
    .await?;
    require_terminal_link(
        connection,
        &run_id,
        "event",
        "parent",
        Some(parent_event.rowid),
        Some(&parent_event.internal_id),
    )
    .await?;
    require_terminal_link(
        connection,
        &run_id,
        "finish",
        "finish",
        Some(finish.rowid),
        Some(&run_id),
    )
    .await?;

    let generated_rows: Option<std::collections::BTreeMap<i64, EventRowFactsV2>> =
        match generated_event_read_mode {
            GeneratedEventReadMode::Individual => None,
            #[cfg(test)]
            GeneratedEventReadMode::BatchedTest => Some(
                read_event_row_facts_batch(
                    connection,
                    &evidence
                        .generated_events
                        .iter()
                        .map(|event| event.rowid)
                        .collect::<Vec<_>>(),
                )
                .await?,
            ),
        };
    #[cfg(test)]
    let generated_events = match generated_event_read_mode {
        GeneratedEventReadMode::Individual => None,
        GeneratedEventReadMode::BatchedTest => {
            #[cfg(test)]
            if let Some(proof) = cached_generated_proof {
                if proof.generated_events.len() != evidence.generated_events.len() {
                    return Err(invalid());
                }
                None
            } else {
                let mut cursor = terminal.generated_cursor().map_err(|_| invalid())?;
                let mut generated_events = Vec::with_capacity(evidence.generated_events.len());
                for _ in &evidence.generated_events {
                    generated_events
                        .push(cursor.next().ok_or_else(invalid)?.map_err(|_| invalid())?);
                }
                if cursor.next().is_some() {
                    return Err(invalid());
                }
                Some(generated_events)
            }
            #[cfg(not(test))]
            {
                let mut cursor = terminal.generated_cursor().map_err(|_| invalid())?;
                let mut generated_events = Vec::with_capacity(evidence.generated_events.len());
                for _ in &evidence.generated_events {
                    generated_events
                        .push(cursor.next().ok_or_else(invalid)?.map_err(|_| invalid())?);
                }
                if cursor.next().is_some() {
                    return Err(invalid());
                }
                Some(generated_events)
            }
        }
    };
    #[cfg(test)]
    if let Some(proof) = cached_generated_proof
        && generated_rows.as_ref() != Some(&proof.generated_rows)
    {
        return Err(invalid());
    }
    #[cfg(test)]
    let generated_links = match generated_event_read_mode {
        GeneratedEventReadMode::Individual => None,
        GeneratedEventReadMode::BatchedTest => {
            Some(read_generated_terminal_links_in(connection, &run_id).await?)
        }
    };
    #[cfg(test)]
    if generated_links
        .as_ref()
        .is_some_and(|links| links.len() != evidence.generated_events.len())
        || cached_generated_proof
            .is_some_and(|proof| generated_links.as_ref() != Some(&proof.generated_links))
    {
        return Err(invalid());
    }
    for (index, expected) in evidence.generated_events.iter().enumerate() {
        let index = u16::try_from(index).map_err(|_| invalid())?;
        #[cfg(test)]
        if let Some(generated_links) = &generated_links {
            let (target_rowid, target_id) = generated_links.get(&index).ok_or_else(invalid)?;
            if *target_rowid != Some(expected.rowid)
                || target_id.as_deref() != Some(expected.internal_id.as_slice())
            {
                return Err(invalid());
            }
        } else {
            require_terminal_link(
                connection,
                &run_id,
                "event",
                &format!("generated:{index}"),
                Some(expected.rowid),
                Some(&expected.internal_id),
            )
            .await?;
        }
        #[cfg(not(test))]
        require_terminal_link(
            connection,
            &run_id,
            "event",
            &format!("generated:{index}"),
            Some(expected.rowid),
            Some(&expected.internal_id),
        )
        .await?;
        let row = if let Some(generated_rows) = &generated_rows {
            generated_rows
                .get(&expected.rowid)
                .cloned()
                .ok_or_else(invalid)?
        } else {
            read_event_row_facts(connection, expected.rowid).await?
        };
        if row.account_id.is_some()
            || row.workspace_id.is_some()
            || row.source.is_some()
            || row.source_id.is_some()
        {
            return Err(invalid());
        }
        #[cfg(test)]
        if cached_generated_proof.is_none() {
            if let Some(generated_events) = &generated_events {
                let generated = generated_events
                    .get(usize::from(index))
                    .ok_or_else(invalid)?;
                evidence
                    .verify_generated_view_validated(terminal, index, generated, &row)
                    .map_err(|_| invalid())?;
            } else {
                evidence
                    .verify_generated_at_validated(terminal, index, &row)
                    .map_err(|_| invalid())?;
            }
        }
        #[cfg(not(test))]
        evidence
            .verify_generated_at_validated(terminal, index, &row)
            .map_err(|_| invalid())?;
    }
    Ok(ValidatedCompactReceipt {
        evidence,
        retained,
        outbox_id,
        parent_run,
        parent_event,
        finish,
        #[cfg(test)]
        generated_rows,
        #[cfg(test)]
        generated_events,
        #[cfg(test)]
        generated_links,
    })
}

struct HeldBatchSnapshot {
    function_ids: Vec<String>,
    members: Vec<HeldBatchMemberSnapshot>,
}

struct HeldBatchMemberSnapshot {
    event_id: String,
    internal_id: Vec<u8>,
    event: String,
    provenance: Option<String>,
}

enum HeldBatchValidation {
    QueryDatabase,
    #[cfg(test)]
    Snapshots(BTreeMap<String, HeldBatchSnapshot>),
}

#[cfg(test)]
async fn read_held_batch_snapshots_in(
    connection: &mut SqliteConnection,
    receipt: &ValidatedCompactReceipt,
    generated_rows: &BTreeMap<i64, EventRowFactsV2>,
    generated_events: &[TerminalGeneratedEventView],
) -> Result<BTreeMap<String, HeldBatchSnapshot>, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let mut batch_ids = BTreeSet::new();
    let mut wanted = Vec::new();
    for decision in &receipt.evidence.matches {
        let batch_id = match &decision.disposition {
            CompactMatchDispositionV2::BatchHeld { batch_id } => batch_id,
            CompactMatchDispositionV2::BatchStartedAndHeld { held_batch_id, .. } => held_batch_id,
            _ => continue,
        };
        let commitment = receipt
            .evidence
            .generated_events
            .get(usize::from(decision.generated_index))
            .filter(|commitment| commitment.generated_index == decision.generated_index)
            .ok_or_else(invalid)?;
        let generated_row = generated_rows.get(&commitment.rowid).ok_or_else(invalid)?;
        let generated = generated_events
            .get(usize::from(decision.generated_index))
            .ok_or_else(invalid)?;
        let internal_id_hex = generated_row
            .internal_id
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        batch_ids.insert(batch_id.clone());
        wanted.push(serde_json::json!({
            "batch_id": batch_id,
            "event_id": generated.external_id,
            "internal_id_hex": internal_id_hex,
        }));
    }
    if batch_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let batch_ids_json = serde_json::to_string(&batch_ids).map_err(|_| invalid())?;
    let wanted_json = serde_json::to_string(&wanted).map_err(|_| invalid())?;
    let mut snapshots = batch_ids
        .iter()
        .cloned()
        .map(|batch_id| {
            (
                batch_id,
                HeldBatchSnapshot {
                    function_ids: Vec::new(),
                    members: Vec::new(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();

    let batches = sqlx::query(
        "SELECT batch_id,function_id FROM native_batches
         WHERE batch_id IN (SELECT CAST(value AS TEXT) FROM json_each(?))",
    )
    .bind(batch_ids_json.clone())
    .fetch_all(&mut *connection)
    .await?;
    for row in batches {
        let batch_id: String = row.try_get("batch_id")?;
        let function_id: String = row.try_get("function_id")?;
        snapshots
            .get_mut(&batch_id)
            .ok_or_else(invalid)?
            .function_ids
            .push(function_id);
    }

    let members = sqlx::query(
        "WITH wanted AS (
             SELECT json_extract(value,'$.batch_id') AS batch_id,
                    json_extract(value,'$.event_id') AS event_id,
                    json_extract(value,'$.internal_id_hex') AS internal_id_hex
             FROM json_each(?)
         )
         SELECT member.batch_id,member.event_id,member.event_internal_id,
                member.event,member.source_provenance
         FROM native_batch_items AS member
         WHERE member.batch_id IN (SELECT CAST(value AS TEXT) FROM json_each(?))
           AND EXISTS (
               SELECT 1 FROM wanted
               WHERE wanted.batch_id=member.batch_id
                 AND (wanted.event_id=member.event_id
                      OR wanted.internal_id_hex=lower(hex(member.event_internal_id)))
           )",
    )
    .bind(wanted_json)
    .bind(batch_ids_json)
    .fetch_all(&mut *connection)
    .await?;
    for row in members {
        let batch_id: String = row.try_get("batch_id")?;
        let member = HeldBatchMemberSnapshot {
            event_id: row.try_get("event_id")?,
            internal_id: row.try_get("event_internal_id")?,
            event: row.try_get("event")?,
            provenance: row.try_get("source_provenance")?,
        };
        snapshots
            .get_mut(&batch_id)
            .ok_or_else(invalid)?
            .members
            .push(member);
    }
    Ok(snapshots)
}

async fn verify_match_decision_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let commitment = receipt
        .evidence
        .generated_events
        .get(usize::from(decision.generated_index))
        .filter(|commitment| commitment.generated_index == decision.generated_index)
        .ok_or_else(invalid)?;
    let generated_event = terminal
        .generated_at(decision.generated_index)
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    let generated_row = read_event_row_facts(connection, commitment.rowid).await?;
    verify_match_decision_with_row_in(
        connection,
        terminal,
        receipt,
        decision,
        &generated_event,
        &generated_row,
    )
    .await
}

async fn verify_match_decision_with_row_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    generated_row: &EventRowFactsV2,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    receipt
        .evidence
        .verify_generated_view_validated(
            terminal,
            decision.generated_index,
            generated,
            generated_row,
        )
        .map_err(|_| invalid())?;
    verify_match_disposition_with_event_in(
        connection,
        terminal,
        receipt,
        decision,
        generated,
        generated_row,
        &HeldBatchValidation::QueryDatabase,
    )
    .await
}

/// The direct test recovery path calls this after its compact receipt pass has
/// already checked every generated event and linked row in the same snapshot.
async fn verify_match_disposition_with_event_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    generated_row: &EventRowFactsV2,
    held_batch_validation: &HeldBatchValidation,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    if generated_row.account_id.is_some()
        || generated_row.workspace_id.is_some()
        || generated_row.source.is_some()
        || generated_row.source_id.is_some()
    {
        return Err(invalid());
    }

    match &decision.disposition {
        CompactMatchDispositionV2::Skipped { reason } => {
            if !SUPPORTED_SKIP_REASONS.contains(&reason.as_str()) {
                return Err(invalid());
            }
        }
        CompactMatchDispositionV2::Deduplicated { reservation } => {
            verify_deduplicated_snapshot(terminal, receipt, decision, generated, reservation)?;
        }
        CompactMatchDispositionV2::Scheduled { scheduled } => {
            verify_scheduled_reference_in(
                connection,
                terminal,
                receipt,
                decision,
                generated,
                scheduled,
                ScheduledReferenceExpectation {
                    expected_batch_id: None,
                    require_generated_member: true,
                },
            )
            .await?;
        }
        CompactMatchDispositionV2::BatchHeld { batch_id } => match held_batch_validation {
            HeldBatchValidation::QueryDatabase => {
                verify_held_member_in(
                    connection,
                    terminal,
                    receipt,
                    decision,
                    generated,
                    generated_row,
                    batch_id,
                )
                .await?;
            }
            #[cfg(test)]
            HeldBatchValidation::Snapshots(snapshots) => {
                let snapshot = snapshots.get(batch_id);
                verify_held_member_snapshot(
                    terminal,
                    receipt,
                    decision,
                    generated,
                    generated_row,
                    batch_id,
                    snapshot,
                )?;
            }
        },
        CompactMatchDispositionV2::BatchScheduled { scheduled } => {
            verify_scheduled_reference_in(
                connection,
                terminal,
                receipt,
                decision,
                generated,
                &scheduled.scheduled,
                ScheduledReferenceExpectation {
                    expected_batch_id: Some(&scheduled.batch_id),
                    require_generated_member: true,
                },
            )
            .await?;
        }
        CompactMatchDispositionV2::BatchStartedAndHeld {
            held_batch_id,
            scheduled,
        } => {
            match held_batch_validation {
                HeldBatchValidation::QueryDatabase => {
                    verify_held_member_in(
                        connection,
                        terminal,
                        receipt,
                        decision,
                        generated,
                        generated_row,
                        held_batch_id,
                    )
                    .await?;
                }
                #[cfg(test)]
                HeldBatchValidation::Snapshots(snapshots) => {
                    let snapshot = snapshots.get(held_batch_id);
                    verify_held_member_snapshot(
                        terminal,
                        receipt,
                        decision,
                        generated,
                        generated_row,
                        held_batch_id,
                        snapshot,
                    )?;
                }
            }
            if let Some(scheduled) = scheduled {
                if scheduled.batch_id == *held_batch_id {
                    return Err(invalid());
                }
                verify_scheduled_reference_in(
                    connection,
                    terminal,
                    receipt,
                    decision,
                    generated,
                    &scheduled.scheduled,
                    ScheduledReferenceExpectation {
                        expected_batch_id: Some(&scheduled.batch_id),
                        require_generated_member: false,
                    },
                )
                .await?;
            }
        }
    }
    Ok(())
}

fn verify_deduplicated_snapshot(
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    reservation: &CompactReservationV2,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let identity = receipt.retained.source.identity();
    reservation
        .validate(&decision.function_id)
        .map_err(|_| invalid())?;
    if reservation.account_id != identity.account_id
        || reservation.workspace_id != identity.env_id
        || reservation.event_id != generated.external_id
        || reservation.expires_at_ms < terminal.finished_at_ms()
    {
        return Err(invalid());
    }
    // The seal trigger checks the exact active dedupe row at insertion time.
    // Replay intentionally does not query it: the mutable row may expire or
    // be cleaned up after the immutable decision has been sealed.
    Ok(())
}

async fn verify_scheduled_reference_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    scheduled: &CompactScheduledRunV2,
    expectation: ScheduledReferenceExpectation<'_>,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let ScheduledReferenceExpectation {
        expected_batch_id,
        require_generated_member,
    } = expectation;
    let invalid = || StoreError::InvalidSnapshot;
    let durable_outbox = read_outbox(connection, scheduled.outbox.id).await?;
    let outbox = &durable_outbox.outbox;
    scheduled.verify_outbox(outbox).map_err(|_| invalid())?;
    scheduled
        .verify_source_payload(&outbox.payload)
        .map_err(|_| invalid())?;
    if outbox.account_id != receipt.retained.source.identity().account_id
        || outbox.workspace_id != receipt.retained.source.identity().env_id
        || outbox.kind != "schedule_run"
    {
        return Err(invalid());
    }

    let source = VerifiedScheduledSource::from_bytes(outbox.payload.as_bytes())?;
    verify_child_source_identity(&source, outbox, receipt, decision, scheduled)?;
    let witness = PreparedScheduleV1::from_bytes_versioned(
        durable_outbox.prepared_payload.as_bytes(),
        &durable_outbox.prepared_sha256,
    )
    .map_err(|_| invalid())?;
    let queue_item: native_step_state::queue_item::QueueItem =
        serde_json::from_str(witness.queue_item()).map_err(|_| invalid())?;
    let expected_event_ids = source_internal_event_ids(&source).ok_or_else(invalid)?;
    if witness.source_digest() != sha256(outbox.payload.as_bytes())
        || witness.run_id() != source.identity().run_id
        || queue_item.data.identifier.event_ids != expected_event_ids
    {
        return Err(invalid());
    }
    if source.batch_id() != expected_batch_id {
        return Err(invalid());
    }
    if let Some(batch_id) = expected_batch_id
        && witness.item_id() != batch_schedule_item_id(&decision.function_id, batch_id)
    {
        return Err(invalid());
    }
    match (expected_batch_id, scheduled.reservation.as_ref()) {
        (None, Some(reservation)) => {
            reservation
                .validate(&decision.function_id)
                .map_err(|_| invalid())?;
            if reservation.account_id != source.identity().account_id
                || reservation.workspace_id != source.identity().env_id
                || reservation.event_id != generated.external_id
                || reservation.run_id != scheduled.run.run_id
                || reservation.created_at_ms < terminal.finished_at_ms()
                || reservation.expires_at_ms < terminal.finished_at_ms()
            {
                return Err(invalid());
            }
        }
        (Some(_), None) => {}
        _ => return Err(invalid()),
    }
    if let Some(batch_id) = expected_batch_id {
        verify_scheduled_batch_source_kind(&source, decision, batch_id, require_generated_member)?;
    }
    match (&source, expected_batch_id, require_generated_member) {
        (VerifiedScheduledSource::Internal(source), None, true) => {
            verify_single_internal_child(terminal, receipt, decision, generated, source)?;
        }
        (VerifiedScheduledSource::InternalBatch(source), Some(batch_id), true) => {
            verify_internal_batch_member(terminal, receipt, decision, generated, source, batch_id)?;
        }
        (VerifiedScheduledSource::Public(_), Some(_), false) => {}
        (VerifiedScheduledSource::InternalBatch(_), Some(_), false) => {}
        _ => return Err(invalid()),
    }

    let child_run = read_run_snapshot(connection, &scheduled.run.run_id).await?;
    scheduled
        .run
        .verify_snapshot(&child_run)
        .map_err(|_| invalid())?;
    verify_child_run_source(&source, &child_run, scheduled)?;
    if let Some(batch_id) = expected_batch_id {
        let expected_batch_id = crate::run_status::ulid_bytes(batch_id).ok_or_else(invalid)?;
        let source_event_id =
            crate::run_status::ulid_bytes(source.internal_event_id()).ok_or_else(invalid)?;
        if child_run.batch_id != Some(expected_batch_id)
            || source_event_id != scheduled.internal_event_id
            || child_run.event_id != source_event_id
        {
            return Err(invalid());
        }
    }
    verify_child_status_in(
        connection,
        &child_run.run_id,
        &child_run.function_id,
        &child_run.event_id,
        &durable_outbox,
    )
    .await?;
    let role = format!(
        "child:{}:{}",
        decision.generated_index, decision.function_id
    );
    require_terminal_link(
        connection,
        &terminal.source().run_id,
        "source",
        &role,
        Some(outbox.id),
        None,
    )
    .await?;
    require_terminal_link(
        connection,
        &terminal.source().run_id,
        "run",
        &role,
        Some(child_run.rowid),
        Some(&child_run.run_id),
    )
    .await?;
    require_terminal_link(
        connection,
        &terminal.source().run_id,
        "status",
        &role,
        None,
        Some(&child_run.run_id),
    )
    .await?;
    Ok(())
}

#[derive(Clone, Copy)]
struct ScheduledReferenceExpectation<'a> {
    expected_batch_id: Option<&'a str>,
    require_generated_member: bool,
}

fn source_internal_event_ids(source: &VerifiedScheduledSource) -> Option<Vec<String>> {
    let (internal_event_id, batch_events) = match source {
        VerifiedScheduledSource::Public(source) => (
            source.internal_event_id.as_str(),
            source
                .batch
                .as_ref()
                .map_or(&[][..], |batch| batch.events.as_slice()),
        ),
        VerifiedScheduledSource::Internal(source) => (source.internal_event_id.as_str(), &[][..]),
        VerifiedScheduledSource::Rerun(source) => {
            (source.schedule.internal_event_id.as_str(), &[][..])
        }
        VerifiedScheduledSource::InternalBatch(source) => (
            source.schedule.internal_event_id.as_str(),
            source.schedule.batch.as_ref()?.events.as_slice(),
        ),
    };
    Some(
        std::iter::once(internal_event_id.to_owned())
            .chain(
                batch_events
                    .iter()
                    .map(|event| event.internal_event_id.clone()),
            )
            .collect(),
    )
}

fn batch_schedule_item_id(function_id: &str, batch_id: &str) -> String {
    let logical_key = format!(
        "{}-{}",
        native_step_state::queue_item::hash_id(function_id),
        native_step_state::queue_item::hash_id(batch_id),
    );
    native_step_state::queue_item::hash_id(&format!("{function_id}:{logical_key}"))
}

fn verify_scheduled_batch_source_kind(
    source: &VerifiedScheduledSource,
    decision: &CompactMatchDecisionV2,
    batch_id: &str,
    require_generated_member: bool,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    match (source, require_generated_member) {
        // A public V1 batch can only be the earlier scheduled batch carried by
        // a byte-overflow disposition. It cannot certify the current generated
        // member as a V1 BatchScheduled receipt.
        (VerifiedScheduledSource::Public(_), true) => Err(invalid()),
        (VerifiedScheduledSource::Public(public), false)
            if is_prior_public_overflow_receipt(decision, batch_id)
                && public.batch.as_ref().is_some_and(|batch| {
                    batch.id == batch_id && public_batch_has_unique_ids(public)
                }) =>
        {
            Ok(())
        }
        (VerifiedScheduledSource::InternalBatch(_), _) => Ok(()),
        _ => Err(invalid()),
    }
}

fn is_prior_public_overflow_receipt(
    decision: &CompactMatchDecisionV2,
    scheduled_batch_id: &str,
) -> bool {
    matches!(
        &decision.disposition,
        CompactMatchDispositionV2::BatchStartedAndHeld {
            held_batch_id,
            scheduled: Some(scheduled),
        } if scheduled.batch_id == scheduled_batch_id && held_batch_id != scheduled_batch_id
    )
}

fn public_batch_has_unique_ids(source: &ScheduleSourceV1) -> bool {
    let Some(batch) = source.batch.as_ref() else {
        return false;
    };
    let internal_ids = std::iter::once(source.internal_event_id.as_str())
        .chain(
            batch
                .events
                .iter()
                .map(|event| event.internal_event_id.as_str()),
        )
        .collect::<Vec<_>>();
    let external_ids = std::iter::once(source.event.id.as_str())
        .chain(batch.events.iter().map(|event| event.event.id.as_str()))
        .collect::<Vec<_>>();
    internal_ids
        .iter()
        .collect::<std::collections::HashSet<_>>()
        .len()
        == internal_ids.len()
        && external_ids
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            == external_ids.len()
}

/// A bounded, canonical view of a scheduled source. The generic native
/// versioned adapter validates the wire and preserves V1/V3 paths; V2/V4 are
/// decoded into their read-only provenance-aware shapes for exact comparison.
enum VerifiedScheduledSource {
    Public(ScheduleSourceV1),
    Internal(InternalSourceVersionedV2),
    Rerun(Box<ScheduleSourceRerunV3>),
    InternalBatch(Box<InternalScheduleBatchVersionedV4>),
}

impl VerifiedScheduledSource {
    fn from_bytes(bytes: &[u8]) -> Result<Self, crate::operation_store::StoreError> {
        let invalid = || crate::operation_store::StoreError::InvalidSnapshot;
        let versioned = ScheduleSource::from_bytes_versioned(bytes).map_err(|_| invalid())?;
        if versioned.to_bytes().map_err(|_| invalid())?.as_slice() != bytes {
            return Err(invalid());
        }
        let wire: Value = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        let digest = sha256(bytes);
        match wire.get("v").and_then(Value::as_u64) {
            Some(1) => ScheduleSourceV1::from_bytes(bytes)
                .map(Self::Public)
                .map_err(|_| invalid()),
            Some(2) => InternalSourceVersionedV2::from_bytes(bytes, &digest)
                .map(Self::Internal)
                .map_err(|_| invalid()),
            Some(3) => ScheduleSourceRerunV3::from_bytes(bytes)
                .map(Box::new)
                .map(Self::Rerun)
                .map_err(|_| invalid()),
            Some(4) => InternalScheduleBatchVersionedV4::from_bytes(bytes, &digest)
                .map(Box::new)
                .map(Self::InternalBatch)
                .map_err(|_| invalid()),
            _ => Err(invalid()),
        }
    }

    fn identity(&self) -> &native_step_state::RunIdentity {
        match self {
            Self::Public(source) => &source.identity,
            Self::Internal(source) => &source.identity,
            Self::Rerun(source) => &source.schedule.identity,
            Self::InternalBatch(source) => &source.schedule.identity,
        }
    }

    fn function(&self) -> &native_step_state::schedule::ScheduleFunction {
        match self {
            Self::Public(source) => &source.function,
            Self::Internal(source) => &source.function,
            Self::Rerun(source) => &source.schedule.function,
            Self::InternalBatch(source) => &source.schedule.function,
        }
    }

    fn internal_event_id(&self) -> &str {
        match self {
            Self::Public(source) => &source.internal_event_id,
            Self::Internal(source) => &source.internal_event_id,
            Self::Rerun(source) => &source.schedule.internal_event_id,
            Self::InternalBatch(source) => &source.schedule.internal_event_id,
        }
    }

    fn batch_id(&self) -> Option<&str> {
        match self {
            Self::Public(source) => source.batch.as_ref().map(|batch| batch.id.as_str()),
            Self::Internal(_) | Self::Rerun(_) => None,
            Self::InternalBatch(source) => source
                .schedule
                .batch
                .as_ref()
                .map(|batch| batch.id.as_str()),
        }
    }
}

struct DurableOutboxV2 {
    outbox: Outbox,
    prepared_payload: String,
    prepared_sha256: String,
    outcome: Option<String>,
    completed_at: Option<String>,
}

async fn read_outbox(
    connection: &mut SqliteConnection,
    outbox_id: i64,
) -> Result<DurableOutboxV2, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let rows = sqlx::query(
        "SELECT id, account_id, workspace_id, dedupe_key, kind,
                typeof(payload) AS payload_type, octet_length(payload) AS payload_bytes,
                CASE WHEN typeof(payload)='text'
                       AND octet_length(payload) BETWEEN 1 AND ? THEN payload END AS payload,
                typeof(prepared_payload) AS prepared_type,
                octet_length(prepared_payload) AS prepared_bytes,
                CASE WHEN typeof(prepared_payload)='text'
                       AND octet_length(prepared_payload) BETWEEN 1 AND ?
                     THEN prepared_payload END AS prepared_payload,
                typeof(prepared_sha256) AS prepared_sha_type,
                octet_length(prepared_sha256) AS prepared_sha_bytes,
                prepared_sha256, outcome, completed_at, recovery_halt
         FROM native_outbox WHERE id=? LIMIT 2",
    )
    .bind(native_step_state::terminal::MAX_INTERNAL_SOURCE_BYTES as i64)
    .bind(native_step_state::terminal::MAX_INTERNAL_WITNESS_BYTES as i64)
    .bind(outbox_id)
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() != 1 {
        return Err(invalid());
    }
    let row = &rows[0];
    let payload_bytes: Option<i64> = row.try_get("payload_bytes")?;
    let prepared_bytes: Option<i64> = row.try_get("prepared_bytes")?;
    let prepared_sha_bytes: Option<i64> = row.try_get("prepared_sha_bytes")?;
    let outcome: Option<String> = row.try_get("outcome")?;
    let completed_at: Option<String> = row.try_get("completed_at")?;
    if row.try_get::<i64, _>("id")? <= 0
        || row.try_get::<String, _>("payload_type")? != "text"
        || !payload_bytes.is_some_and(|bytes| {
            (1..=native_step_state::terminal::MAX_INTERNAL_SOURCE_BYTES as i64).contains(&bytes)
        })
        || row.try_get::<String, _>("prepared_type")? != "text"
        || !prepared_bytes.is_some_and(|bytes| {
            (1..=native_step_state::terminal::MAX_INTERNAL_WITNESS_BYTES as i64).contains(&bytes)
        })
        || row.try_get::<String, _>("prepared_sha_type")? != "text"
        || prepared_sha_bytes != Some(64)
        || row.try_get::<Option<String>, _>("recovery_halt")?.is_some()
        || !matches!(
            (outcome.as_deref(), completed_at.is_some()),
            (None, false) | (Some("applied" | "skipped"), true)
        )
    {
        return Err(invalid());
    }
    let outbox = Outbox {
        id: row.try_get("id")?,
        account_id: row.try_get("account_id")?,
        workspace_id: row.try_get("workspace_id")?,
        dedupe_key: row.try_get("dedupe_key")?,
        kind: row.try_get("kind")?,
        payload: row.try_get::<String, _>("payload")?,
    };
    let prepared_payload: String = row.try_get("prepared_payload")?;
    let prepared_sha256: String = row.try_get("prepared_sha256")?;
    if !is_sha256(&prepared_sha256) {
        return Err(invalid());
    }
    Ok(DurableOutboxV2 {
        outbox,
        prepared_payload,
        prepared_sha256,
        outcome,
        completed_at,
    })
}

fn verify_child_source_identity(
    source: &VerifiedScheduledSource,
    outbox: &Outbox,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    scheduled: &CompactScheduledRunV2,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let identity = source.identity();
    let run_id = canonical_ulid(&identity.run_id).ok_or_else(invalid)?;
    let event_id = canonical_ulid(source.internal_event_id()).ok_or_else(invalid)?;
    let parent = receipt.retained.source.identity();
    if matches!(source, VerifiedScheduledSource::Rerun(_))
        || identity.run_id == crate::intake::ulid_string(&receipt.parent_run.run_id)
        || run_id != scheduled.run.run_id
        || event_id != scheduled.internal_event_id
        || identity.account_id != parent.account_id
        || identity.env_id != parent.env_id
        || identity.function_id != decision.function_id
        || decision.app_id.as_deref() != Some(identity.app_id.as_str())
        || decision.function_version != Some(source.function().version)
        || outbox.account_id != identity.account_id
        || outbox.workspace_id != identity.env_id
        || outbox.dedupe_key != format!("schedule:{}", identity.run_id)
        || outbox.kind != "schedule_run"
    {
        return Err(invalid());
    }
    Ok(())
}

fn verify_single_internal_child(
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    source: &InternalSourceVersionedV2,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    if source.internal_event_id != generated.internal_id
        || source.event_json != generated.delivery_event_json
        || !verify_terminal_provenance(terminal, receipt, decision, generated, &source.provenance)
    {
        return Err(invalid());
    }
    Ok(())
}

fn verify_internal_batch_member(
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    source: &InternalScheduleBatchVersionedV4,
    expected_batch_id: &str,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let batch = source.schedule.batch.as_ref().ok_or_else(invalid)?;
    if batch.id != expected_batch_id {
        return Err(invalid());
    }
    let mut matched = 0;
    for (index, member) in source.members.iter().enumerate() {
        let (member_event_id, member_event) = if index == 0 {
            (
                source.schedule.internal_event_id.as_str(),
                &source.schedule.event,
            )
        } else {
            let batch_event = batch.events.get(index - 1).ok_or_else(invalid)?;
            (batch_event.internal_event_id.as_str(), &batch_event.event)
        };
        if member_event_id == generated.internal_id || member_event.id == generated.external_id {
            if member_event_id != generated.internal_id
                || member_event.id != generated.external_id
                || member.event_json.as_deref() != Some(generated.delivery_event_json.as_str())
                || !member.provenance.as_ref().is_some_and(|provenance| {
                    verify_terminal_provenance(terminal, receipt, decision, generated, provenance)
                })
            {
                return Err(invalid());
            }
            matched += 1;
        }
    }
    if matched != 1 {
        return Err(invalid());
    }
    Ok(())
}

fn public_batch_contains_generated(
    source: &native_step_state::schedule::ScheduleSourceV1,
    generated: &TerminalGeneratedEventView,
) -> Result<bool, crate::operation_store::StoreError> {
    let Some(batch) = source.batch.as_ref() else {
        return Ok(false);
    };
    let expected = generated_schedule_event(generated)?;
    let members = std::iter::once((source.internal_event_id.as_str(), &source.event)).chain(
        batch
            .events
            .iter()
            .map(|member| (member.internal_event_id.as_str(), &member.event)),
    );
    let mut matched = 0;
    for (internal_id, event) in members {
        if internal_id == generated.internal_id || event.id == generated.external_id {
            if internal_id != generated.internal_id
                || event.id != generated.external_id
                || *event != expected
            {
                return Ok(false);
            }
            matched += 1;
        }
    }
    Ok(matched == 1)
}

async fn verify_held_member_in(
    connection: &mut SqliteConnection,
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    generated_row: &EventRowFactsV2,
    batch_id: &str,
) -> Result<(), crate::operation_store::StoreError> {
    let batches = sqlx::query("SELECT function_id FROM native_batches WHERE batch_id=? LIMIT 2")
        .bind(batch_id)
        .fetch_all(&mut *connection)
        .await?;
    let members = sqlx::query(
        "SELECT event_id,event_internal_id,event,source_provenance FROM native_batch_items
         WHERE batch_id=? AND (event_id=? OR event_internal_id=?) LIMIT 2",
    )
    .bind(batch_id)
    .bind(&generated.external_id)
    .bind(generated_row.internal_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    let function_ids = if batches.len() == 1 {
        vec![batches[0].try_get("function_id")?]
    } else {
        vec![String::new(); batches.len()]
    };
    let members = if members.len() == 1 {
        let row = &members[0];
        vec![HeldBatchMemberSnapshot {
            event_id: row.try_get("event_id")?,
            internal_id: row.try_get("event_internal_id")?,
            event: row.try_get("event")?,
            provenance: row.try_get("source_provenance")?,
        }]
    } else {
        (0..members.len())
            .map(|_| HeldBatchMemberSnapshot {
                event_id: generated.external_id.clone(),
                internal_id: generated_row.internal_id.to_vec(),
                event: String::new(),
                provenance: None,
            })
            .collect()
    };
    let snapshot = HeldBatchSnapshot {
        function_ids,
        members,
    };
    verify_held_member_snapshot(
        terminal,
        receipt,
        decision,
        generated,
        generated_row,
        batch_id,
        Some(&snapshot),
    )
}

fn verify_held_member_snapshot(
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    generated_row: &EventRowFactsV2,
    batch_id: &str,
    snapshot: Option<&HeldBatchSnapshot>,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let Some(parsed_batch_id) = canonical_ulid(batch_id) else {
        return Err(invalid());
    };
    let index = usize::from(decision.generated_index);
    let commitment = receipt
        .evidence
        .generated_events
        .get(index)
        .filter(|commitment| commitment.generated_index == decision.generated_index)
        .ok_or_else(invalid)?;
    if generated_row.rowid != commitment.rowid
        || generated_row.internal_id != commitment.internal_id
        || generated_row.event_id != generated.external_id
    {
        return Err(invalid());
    }

    // Open batch rows are only a write-time witness. take() deletes both
    // native_batch_items and native_batches before it writes the scheduled
    // child source, so a sealed V32 decision must remain replayable afterward.
    let Some(snapshot) = snapshot else {
        return Ok(());
    };
    let matching_members = snapshot
        .members
        .iter()
        .filter(|member| {
            member.event_id == generated.external_id
                || member.internal_id.as_slice() == generated_row.internal_id.as_slice()
        })
        .collect::<Vec<_>>();
    if snapshot.function_ids.is_empty() && matching_members.is_empty() {
        // The batch was already taken and the historical disposition is now
        // carried by the sealed evidence row and its terminal provenance.
        return Ok(());
    }
    if snapshot.function_ids.len() != 1 || matching_members.len() != 1 {
        return Err(invalid());
    }
    if snapshot.function_ids[0] != decision.function_id {
        return Err(invalid());
    }
    let member = matching_members[0];
    let stored_event_id = &member.event_id;
    let stored_internal = &member.internal_id;
    let stored_event = &member.event;
    let stored_provenance = &member.provenance;
    let stored_member = stored_provenance
        .as_deref()
        .map(serde_json::from_str::<InternalBatchMemberVersioned>)
        .transpose()
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    let canonical_member = serde_json::to_string(&stored_member).map_err(|_| invalid())?;
    let expected_event: Value = generated_event_map(generated)?;
    let actual_event: Value = serde_json::from_str(stored_event).map_err(|_| invalid())?;
    if stored_event_id != &generated.external_id
        || stored_internal.as_slice() != generated_row.internal_id.as_slice()
        || actual_event != expected_event
        || stored_provenance.as_deref() != Some(canonical_member.as_str())
        || stored_member.event_json.as_deref() != Some(generated.delivery_event_json.as_str())
        || !stored_member.provenance.as_ref().is_some_and(|provenance| {
            verify_terminal_provenance(terminal, receipt, decision, generated, provenance)
        })
        || canonical_ulid(batch_id) != Some(parsed_batch_id)
    {
        return Err(invalid());
    }
    Ok(())
}

fn generated_event_map(
    generated: &TerminalGeneratedEventView,
) -> Result<Value, crate::operation_store::StoreError> {
    let invalid = || crate::operation_store::StoreError::InvalidSnapshot;
    let delivery: Value =
        serde_json::from_str(&generated.delivery_event_json).map_err(|_| invalid())?;
    if delivery.get("v").is_some() {
        return Err(invalid());
    }
    let projection =
        native_step_state::terminal::ProjectionEventV1::from_json(&generated.delivery_event_json)
            .map_err(|_| invalid())?;
    let map = projection.map_json().map_err(|_| invalid())?;
    serde_json::from_str(&map).map_err(|_| invalid())
}

fn generated_schedule_event(
    generated: &TerminalGeneratedEventView,
) -> Result<ScheduleEvent, crate::operation_store::StoreError> {
    let invalid = || crate::operation_store::StoreError::InvalidSnapshot;
    let mut map = generated_event_map(generated)?;
    map.as_object_mut()
        .ok_or_else(invalid)?
        .insert("user".into(), serde_json::json!({}));
    serde_json::from_value(map).map_err(|_| invalid())
}

fn verify_terminal_provenance(
    terminal: &TerminalPayloadView,
    receipt: &ValidatedCompactReceipt,
    decision: &CompactMatchDecisionV2,
    generated: &TerminalGeneratedEventView,
    provenance: &TerminalProvenanceWire,
) -> bool {
    let Some(commitment) = receipt
        .evidence
        .generated_events
        .get(usize::from(decision.generated_index))
        .filter(|commitment| commitment.generated_index == decision.generated_index)
    else {
        return false;
    };
    let common = |parent_run_id: &str,
                  parent_outbox_id: i64,
                  parent_source_sha256: &str,
                  parent_schedule_sha256: &str,
                  terminal_sha256: &str,
                  status: native_step_state::terminal::TerminalStatus,
                  event_rowid: i64,
                  external_event_id: &str,
                  internal_event_id: &str| {
        parent_run_id == crate::intake::ulid_string(&terminal.source().run_id)
            && parent_outbox_id == receipt.outbox_id
            && parent_source_sha256 == terminal.source().source_sha256
            && parent_schedule_sha256 == terminal.source().schedule_sha256
            && terminal_sha256 == terminal.digest()
            && status.as_str() == terminal.status().as_str()
            && event_rowid == commitment.rowid
            && external_event_id == generated.external_id
            && internal_event_id == generated.internal_id
    };
    match (terminal.version(), provenance) {
        (1, TerminalProvenanceWire::V1(value)) => {
            u8::try_from(decision.generated_index).is_ok_and(|generated_index| {
                value.v == 1
                    && value.generated_index == generated_index
                    && common(
                        &value.parent_run_id,
                        value.parent_outbox_id,
                        &value.parent_source_sha256,
                        &value.parent_schedule_sha256,
                        &value.terminal_sha256,
                        value.status,
                        value.event_rowid,
                        &value.external_event_id,
                        &value.internal_event_id,
                    )
            })
        }
        (2, TerminalProvenanceWire::V2(value)) => {
            value.v == 2
                && value.generated_index == decision.generated_index
                && common(
                    &value.parent_run_id,
                    value.parent_outbox_id,
                    &value.parent_source_sha256,
                    &value.parent_schedule_sha256,
                    &value.terminal_sha256,
                    value.status,
                    value.event_rowid,
                    &value.external_event_id,
                    &value.internal_event_id,
                )
        }
        _ => false,
    }
}

fn verify_child_run_source(
    source: &VerifiedScheduledSource,
    run: &RunSnapshot,
    scheduled: &CompactScheduledRunV2,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let identity = source.identity();
    let run_id = canonical_ulid(&identity.run_id).ok_or_else(invalid)?;
    let event_id = canonical_ulid(source.internal_event_id()).ok_or_else(invalid)?;
    let batch_id = match source.batch_id() {
        Some(batch_id) => Some(canonical_ulid(batch_id).ok_or_else(invalid)?),
        None => None,
    };
    // SQLite records run_started_at from its clock at insert time. The
    // schedule source's received_at_ms is a separate scheduler timestamp;
    // CompactRunRefV2 binds the exact persisted run row, including its time.
    if run.run_id != run_id
        || run.event_id != event_id
        || run.batch_id != batch_id
        || run.function_id != identity.function_id
        || run.function_version != i64::from(source.function().version)
        || run.trigger_type != "event"
        || run.original_run_id.is_some()
        || run.cron.is_some()
        || run.workspace_id != identity.env_id
        || scheduled.internal_event_id != event_id
    {
        return Err(invalid());
    }
    Ok(())
}

async fn verify_child_status_in(
    connection: &mut SqliteConnection,
    run_id: &[u8; 16],
    function_id: &str,
    event_id: &[u8; 16],
    outbox: &DurableOutboxV2,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let rows = sqlx::query(
        "SELECT run_id,function_id,event_internal_id,status
         FROM native_run_status WHERE run_id=? LIMIT 2",
    )
    .bind(run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() != 1 {
        return Err(invalid());
    }
    let stored_run: Vec<u8> = rows[0].try_get("run_id")?;
    let stored_event: Vec<u8> = rows[0].try_get("event_internal_id")?;
    let status: String = rows[0].try_get("status")?;
    if stored_run.as_slice() != run_id.as_slice()
        || stored_event.as_slice() != event_id.as_slice()
        || rows[0].try_get::<String, _>("function_id")? != function_id
        || !matches!(
            status.as_str(),
            "queued" | "running" | "completed" | "failed" | "cancelled" | "skipped"
        )
        || (status == "skipped") != (outbox.outcome.as_deref() == Some("skipped"))
        || outbox.completed_at.is_some() != outbox.outcome.is_some()
    {
        return Err(invalid());
    }

    let finish_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM function_finishes WHERE run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    let finalization_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *connection)
            .await?;
    match status.as_str() {
        "completed" | "failed" | "cancelled" => {
            let finish = read_finish_snapshot(connection, run_id).await?;
            if finish.status.to_ascii_lowercase() != status
                || finish_count != 1
                || finalization_count != 1
            {
                return Err(invalid());
            }
        }
        "queued" | "running" | "skipped" => {
            if finish_count != 0 || finalization_count != 0 {
                return Err(invalid());
            }
        }
        _ => return Err(invalid()),
    }
    Ok(())
}

async fn require_terminal_link(
    connection: &mut SqliteConnection,
    run_id: &[u8; 16],
    kind: &str,
    role: &str,
    expected_rowid: Option<i64>,
    expected_id: Option<&[u8; 16]>,
) -> Result<(), crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;
    let links = sqlx::query(
        "SELECT target_rowid, target_id FROM native_terminal_links
         WHERE receipt_run_id=? AND kind=? AND role=? LIMIT 2",
    )
    .bind(run_id.as_slice())
    .bind(kind)
    .bind(role)
    .fetch_all(&mut *connection)
    .await?;
    if links.len() != 1 {
        return Err(StoreError::InvalidSnapshot);
    }
    let target_rowid: Option<i64> = links[0].try_get("target_rowid")?;
    let target_id: Option<Vec<u8>> = links[0].try_get("target_id")?;
    if target_rowid != expected_rowid || target_id.as_deref() != expected_id.map(|id| id.as_slice())
    {
        return Err(StoreError::InvalidSnapshot);
    }
    Ok(())
}

async fn read_run_snapshot(
    connection: &mut SqliteConnection,
    run_id: &[u8; 16],
) -> Result<RunSnapshot, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;
    let rows = sqlx::query("SELECT rowid, * FROM function_runs WHERE run_id=? LIMIT 2")
        .bind(run_id.as_slice())
        .fetch_all(&mut *connection)
        .await?;
    if rows.len() != 1 {
        return Err(StoreError::InvalidSnapshot);
    }
    let row = &rows[0];
    let stored_run: Vec<u8> = row.try_get("run_id")?;
    let event_id: Vec<u8> = row.try_get("event_id")?;
    let snapshot = RunSnapshot {
        rowid: row.try_get("rowid")?,
        run_id: stored_run
            .try_into()
            .map_err(|_| StoreError::InvalidSnapshot)?,
        run_started_at: row.try_get("run_started_at")?,
        function_id: row.try_get("function_id")?,
        function_version: row.try_get("function_version")?,
        trigger_type: row.try_get("trigger_type")?,
        event_id: event_id
            .try_into()
            .map_err(|_| StoreError::InvalidSnapshot)?,
        batch_id: row
            .try_get::<Option<Vec<u8>>, _>("batch_id")?
            .map(|id| id.try_into().map_err(|_| StoreError::InvalidSnapshot))
            .transpose()?,
        original_run_id: row
            .try_get::<Option<Vec<u8>>, _>("original_run_id")?
            .map(|id| id.try_into().map_err(|_| StoreError::InvalidSnapshot))
            .transpose()?,
        cron: row.try_get("cron")?,
        workspace_id: row.try_get("workspace_id")?,
        original_row_json: String::new(),
    };
    let mut snapshot = snapshot;
    snapshot.original_row_json = serde_json::json!([
        snapshot.run_id,
        snapshot.run_started_at,
        snapshot.function_id,
        snapshot.function_version,
        snapshot.trigger_type,
        snapshot.event_id,
        snapshot.batch_id,
        snapshot.original_run_id,
        snapshot.cron,
        snapshot.workspace_id
    ])
    .to_string();
    Ok(snapshot)
}

#[cfg(test)]
async fn read_generated_terminal_links_in(
    connection: &mut SqliteConnection,
    run_id: &[u8; 16],
) -> Result<BTreeMap<u16, (Option<i64>, Option<Vec<u8>>)>, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let rows = sqlx::query(
        "SELECT role, target_rowid, target_id FROM native_terminal_links
         WHERE receipt_run_id=? AND kind='event' AND role LIKE 'generated:%'",
    )
    .bind(run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    let mut links = BTreeMap::new();
    for row in rows {
        let role: String = row.try_get("role")?;
        let index = role
            .strip_prefix("generated:")
            .and_then(|index| index.parse::<u16>().ok())
            .ok_or(StoreError::InvalidSnapshot)?;
        let link = (row.try_get("target_rowid")?, row.try_get("target_id")?);
        if links.insert(index, link).is_some() {
            return Err(StoreError::InvalidSnapshot);
        }
    }
    Ok(links)
}

#[cfg(test)]
async fn read_event_row_facts_batch(
    connection: &mut SqliteConnection,
    rowids: &[i64],
) -> Result<BTreeMap<i64, EventRowFactsV2>, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let invalid = || StoreError::InvalidSnapshot;
    let unique_rowids = rowids.iter().copied().collect::<BTreeSet<_>>();
    if unique_rowids.len() != rowids.len() {
        return Err(invalid());
    }
    let rowids_json = serde_json::to_string(rowids).map_err(|_| invalid())?;
    let rows = sqlx::query(
        "SELECT rowid, internal_id, account_id, workspace_id, source, source_id,
                received_at, event_id, event_name, event_data, event_user, event_v, event_ts
         FROM events WHERE rowid IN (
             SELECT CAST(value AS INTEGER) FROM json_each(?)
         )",
    )
    .bind(rowids_json)
    .fetch_all(&mut *connection)
    .await?;
    let mut generated_rows = BTreeMap::new();
    for row in &rows {
        let facts = event_row_facts_from_row(row)?;
        if generated_rows.insert(facts.rowid, facts).is_some() {
            return Err(invalid());
        }
    }
    if generated_rows.len() != rowids.len() {
        return Err(invalid());
    }
    Ok(generated_rows)
}

async fn read_event_row_facts(
    connection: &mut SqliteConnection,
    rowid: i64,
) -> Result<EventRowFactsV2, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;
    let rows = sqlx::query(
        "SELECT rowid, internal_id, account_id, workspace_id, source, source_id,
                received_at, event_id, event_name, event_data, event_user, event_v, event_ts
         FROM events WHERE rowid=? LIMIT 2",
    )
    .bind(rowid)
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() != 1 {
        return Err(StoreError::InvalidSnapshot);
    }
    event_row_facts_from_row(&rows[0])
}

fn event_row_facts_from_row(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<EventRowFactsV2, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;

    let internal_id: Vec<u8> = row.try_get("internal_id")?;
    let mut snapshot = EventRowFactsV2 {
        rowid: row.try_get("rowid")?,
        internal_id: internal_id
            .try_into()
            .map_err(|_| StoreError::InvalidSnapshot)?,
        account_id: row.try_get("account_id")?,
        workspace_id: row.try_get("workspace_id")?,
        source: row.try_get("source")?,
        source_id: row.try_get("source_id")?,
        received_at: row.try_get("received_at")?,
        event_id: row.try_get("event_id")?,
        event_name: row.try_get("event_name")?,
        event_data: row.try_get("event_data")?,
        event_user: row.try_get("event_user")?,
        event_v: row.try_get("event_v")?,
        event_ts: row.try_get("event_ts")?,
        original_row_json: String::new(),
    };
    snapshot.original_row_json = serde_json::json!([
        snapshot.internal_id,
        snapshot.account_id,
        snapshot.workspace_id,
        snapshot.source,
        snapshot.source_id,
        snapshot.received_at,
        snapshot.event_id,
        snapshot.event_name,
        snapshot.event_data,
        snapshot.event_user,
        snapshot.event_v,
        snapshot.event_ts
    ])
    .to_string();
    Ok(snapshot)
}

async fn read_finish_snapshot(
    connection: &mut SqliteConnection,
    run_id: &[u8; 16],
) -> Result<FinishSnapshot, crate::operation_store::StoreError> {
    use crate::operation_store::StoreError;
    let rows = sqlx::query(
        "SELECT rowid, run_id, status, completed_step_count, created_at, output
         FROM function_finishes WHERE run_id=? LIMIT 2",
    )
    .bind(run_id.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() != 1 {
        return Err(StoreError::InvalidSnapshot);
    }
    let row = &rows[0];
    let stored_run: Vec<u8> = row.try_get("run_id")?;
    Ok(FinishSnapshot {
        rowid: row.try_get("rowid")?,
        run_id: stored_run
            .try_into()
            .map_err(|_| StoreError::InvalidSnapshot)?,
        status: row.try_get("status")?,
        completed_step_count: row.try_get("completed_step_count")?,
        created_at: row.try_get("created_at")?,
        output: row.try_get("output")?,
    })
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
        Self::from_disposition(
            u16::from(decision.generated_index),
            &decision.function_id,
            decision.app_id.as_deref(),
            decision.function_version,
            &decision.configuration_sha256,
            &decision.matching_trigger_indices,
            &decision.disposition,
        )
    }

    pub(crate) fn from_disposition(
        generated_index: u16,
        function_id: &str,
        app_id: Option<&str>,
        function_version: Option<u32>,
        configuration_sha256: &str,
        matching_trigger_indices: &[u32],
        disposition: &MatchDisposition,
    ) -> Result<Self, CompactEvidenceError> {
        let disposition = match disposition {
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
                scheduled: Box::new(CompactScheduledRunV2::from_v1(
                    reservation,
                    run_association,
                    internal_event_id,
                    outbox,
                    source_payload,
                    source_sha256,
                )?),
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
            generated_index,
            function_id: function_id.to_owned(),
            app_id: app_id.map(str::to_owned),
            function_version,
            configuration_sha256: configuration_sha256.to_owned(),
            matching_trigger_indices: matching_trigger_indices.to_vec(),
            disposition,
        })
    }

    fn validate(
        &self,
        generated_events: &[GeneratedEventCommitmentV2],
    ) -> Result<(), CompactEvidenceError> {
        let empty_triggers_are_valid = matches!(
            &self.disposition,
            CompactMatchDispositionV2::Skipped { reason }
                if matches!(
                    reason.as_str(),
                    "invalid_configuration"
                        | "no_matching_trigger"
                        | "invalid_function_version"
                        | "unsupported_trigger"
                )
        );
        if usize::from(self.generated_index) >= generated_events.len()
            || self.function_id.is_empty()
            || !is_sha256(&self.configuration_sha256)
            || (self.matching_trigger_indices.is_empty() && !empty_triggers_are_valid)
            || (matches!(
                &self.disposition,
                CompactMatchDispositionV2::Skipped { reason }
                    if matches!(reason.as_str(), "invalid_configuration" | "no_matching_trigger")
            ) && !self.matching_trigger_indices.is_empty())
            || !self
                .matching_trigger_indices
                .windows(2)
                .all(|pair| pair[0] < pair[1])
        {
            return Err(CompactEvidenceError::Invalid);
        }
        match &self.disposition {
            CompactMatchDispositionV2::Skipped { reason } => {
                if !SUPPORTED_SKIP_REASONS.contains(&reason.as_str()) {
                    return Err(CompactEvidenceError::Invalid);
                }
            }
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
                if scheduled.batch_id.is_empty() || scheduled.scheduled.reservation.is_some() {
                    return Err(CompactEvidenceError::Invalid);
                }
                // The generated event can be a non-primary member of the
                // scheduled batch. Membership is checked against the exact
                // retained source by the V32 reader.
                scheduled.scheduled.validate(&self.function_id, None)?;
            }
            CompactMatchDispositionV2::BatchStartedAndHeld {
                held_batch_id,
                scheduled,
            } => {
                if held_batch_id.is_empty()
                    || scheduled.as_deref().is_some_and(|receipt| {
                        receipt.batch_id.is_empty()
                            || receipt.batch_id == *held_batch_id
                            || receipt.scheduled.reservation.is_some()
                    })
                {
                    return Err(CompactEvidenceError::Invalid);
                }
                if let Some(receipt) = scheduled {
                    // This is the older batch taken during overflow. The
                    // current generated event belongs to held_batch_id, not
                    // to this receipt. V32 checks both relations from source
                    // and durable batch evidence.
                    receipt.scheduled.validate(&self.function_id, None)?;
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
    if delivery_object.contains_key("v") {
        return Err(CompactEvidenceError::Invalid);
    }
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
pub(crate) mod tests {
    use super::*;
    use crate::internal_source::MatchDecision;
    use axum::{
        Router,
        body::Bytes,
        extract::State,
        http::{Response, StatusCode, header},
        routing::post,
    };
    use native_step_state::{
        operation::SourceFacts,
        pause_store::{PauseKeys, PauseStore},
        queue_consumer::{ConsumerOptions, Retry, RunError, consume},
        queue_item::QueueItem,
        queue_store::{QueueKeys, QueueStore},
        run_state::{Created, RunStateKeys, RunStateStore},
        schedule::{
            PreparedScheduleV1, ScheduleBatch, ScheduleBatchEvent, ScheduleEvent, ScheduleSourceV1,
            VersionedScheduleSource,
        },
        terminal::{
            CompactDeferredEventV2, CompactGeneratedRefV2, CompactLifecycleKindV2,
            CompactProjectionV2, CompactProjectionV2Input, PinnedEventIdentityV1,
            ProjectionEventV1, TerminalBinding, TerminalInputV1, TerminalOutputV1, TerminalPayload,
            TerminalProvenanceV2, TerminalStatus,
        },
    };
    use serde_json::{Value, json};
    use sqlx::sqlite::SqlitePoolOptions;
    use std::{
        collections::VecDeque,
        net::{SocketAddr, TcpListener},
        path::PathBuf,
        process::{Child, Command, Stdio},
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };
    use tokio::sync::oneshot;

    struct DisposableValkey {
        child: Child,
        _directory: tempfile::TempDir,
        address: SocketAddr,
        password: String,
    }

    impl Drop for DisposableValkey {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl DisposableValkey {
        async fn start() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);
            let password = uuid::Uuid::new_v4().to_string();
            let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
                });
            let child = Command::new(binary)
                .args([
                    "--bind",
                    "127.0.0.1",
                    "--port",
                    &address.port().to_string(),
                    "--requirepass",
                    &password,
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "always",
                    "--save",
                    "",
                    "--dir",
                    directory.path().to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let valkey = Self {
                child,
                _directory: directory,
                address,
                password,
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if native_step_state::schedule::ScheduleClient::connect(&valkey.config())
                    .await
                    .is_ok()
                {
                    return valkey;
                }
                assert!(Instant::now() < deadline, "Valkey did not start");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        fn config(&self) -> native_step_state::schedule::ScheduleStoreConfig {
            native_step_state::schedule::ScheduleStoreConfig {
                address: self.address,
                username: None,
                password: self.password.clone(),
                uri: None,
            }
        }

        async fn connection(&self) -> redis::aio::MultiplexedConnection {
            redis::Client::open(format!(
                "redis://:{}@{}:{}/",
                self.password,
                self.address.ip(),
                self.address.port()
            ))
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap()
        }
    }

    #[derive(Clone)]
    struct VersionedWorkerSdkState {
        requests: Arc<Mutex<Vec<Value>>>,
    }

    async fn versioned_worker_sdk(
        State(state): State<VersionedWorkerSdkState>,
        body: Bytes,
    ) -> Response<axum::body::Body> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let index = {
            let mut requests = state.requests.lock().unwrap();
            let index = requests.len();
            requests.push(request);
            index
        };
        if index == 0 {
            return Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(axum::body::Body::empty())
                .unwrap();
        }
        let response_body = match index {
            1 => r#"[{"op":"StepPlanned","id":"child-step","name":"child step"}]"#,
            2 => r#"[{"op":"StepRun","id":"child-step","name":"child step","data":{"ok":true}}]"#,
            _ => r#"[{"op":"RunComplete","data":{"done":true}}]"#,
        };
        Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-inngest-sdk", "inngest-js:v3.0.0")
            .header("x-inngest-req-version", "2")
            .body(axum::body::Body::from(response_body))
            .unwrap()
    }

    async fn serve_versioned_worker_sdk(
        state: VersionedWorkerSdkState,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new()
            .route("/step", post(versioned_worker_sdk))
            .with_state(state);
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{address}/step"), server)
    }

    struct FixedVersionedClock {
        times: VecDeque<i64>,
        sampled: Vec<i64>,
    }

    impl FixedVersionedClock {
        fn new(times: impl IntoIterator<Item = i64>) -> Self {
            Self {
                times: times.into_iter().collect(),
                sampled: Vec::new(),
            }
        }
    }

    impl crate::schedule_dispatch::VersionedPreparationClock for FixedVersionedClock {
        async fn sampled_valkey_time_ms(
            &mut self,
        ) -> Result<i64, crate::schedule_dispatch::PrepareError> {
            let now = self.times.pop_front().expect("test clock sample");
            self.sampled.push(now);
            Ok(now)
        }
    }

    struct ExpiringProofClock {
        pool: sqlx::SqlitePool,
        times: VecDeque<i64>,
        sampled: Vec<i64>,
        witness_before_final_cas: Option<(Option<String>, Option<String>)>,
    }

    impl ExpiringProofClock {
        fn new(pool: sqlx::SqlitePool, times: impl IntoIterator<Item = i64>) -> Self {
            Self {
                pool,
                times: times.into_iter().collect(),
                sampled: Vec::new(),
                witness_before_final_cas: None,
            }
        }
    }

    impl crate::schedule_dispatch::VersionedPreparationClock for ExpiringProofClock {
        async fn sampled_valkey_time_ms(
            &mut self,
        ) -> Result<i64, crate::schedule_dispatch::PrepareError> {
            let now = self.times.pop_front().expect("test clock sample");
            self.sampled.push(now);
            if self.times.is_empty() {
                self.witness_before_final_cas = Some(
                    sqlx::query_as(
                        "SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2",
                    )
                    .fetch_one(&self.pool)
                    .await
                    .expect("the witness should be durable before the final claim check"),
                );
            }
            Ok(now)
        }
    }

    async fn replay_versioned_state_queue_gap(
        pool: &sqlx::SqlitePool,
        valkey: &DisposableValkey,
        outbox_id: i64,
        key_prefix: &str,
        expected_version: u64,
    ) {
        let outbox =
            sqlx::query("SELECT id, payload FROM native_outbox WHERE id=? AND kind='schedule_run'")
                .bind(outbox_id)
                .fetch_one(pool)
                .await
                .unwrap();
        let outbox_id: i64 = outbox.try_get("id").unwrap();
        let source_payload: String = outbox.try_get("payload").unwrap();
        let source = VersionedScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let run_id = source.identity().run_id.as_str();
        let source_document: Value = serde_json::from_slice(source_payload.as_bytes()).unwrap();
        let source_version = source_document["v"].as_u64().unwrap();
        assert_eq!(source_version, expected_version);
        if expected_version == 2 {
            assert_eq!(source_document["provenance"]["generated_index"], 256);
        }
        let ordered_event_ids = source.internal_event_ids();
        assert_eq!(
            ordered_event_ids.len(),
            if expected_version == 2 { 1 } else { 3 },
            "the source fixture must retain the full ordered versioned event list"
        );

        // The fixture builders install a witness to satisfy SQL ownership
        // triggers. Reset this test row so the dormant preparer must persist it.
        sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload=NULL,prepared_sha256=NULL WHERE id=?",
        )
        .bind(outbox_id)
        .execute(pool)
        .await
        .unwrap();

        let mut schedule_client =
            native_step_state::schedule::ScheduleClient::connect(&valkey.config())
                .await
                .unwrap();
        let first =
            match crate::schedule_dispatch::prepare_next_versioned(pool, &mut schedule_client)
                .await
                .unwrap()
            {
                crate::schedule_dispatch::VersionedPrepareResult::Ready(ready) => ready,
                _ => panic!("expected a persisted versioned witness"),
            };
        assert!(first.inserted());
        assert_eq!(first.claim().id, outbox_id);
        assert_eq!(first.claim().run_id, run_id);
        let first_witness = first.witness().as_bytes().to_vec();
        let first_digest = first.witness().digest().to_owned();
        let stored: (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
                .bind(outbox_id)
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(stored.0.as_bytes(), first_witness);
        assert_eq!(stored.1, first_digest);

        let (first_create, first_item, first_job_id) =
            crate::schedule_dispatch::direct::build_direct_inputs_versioned_for_test(
                source_payload.as_bytes(),
                &first_witness,
                &first_digest,
            )
            .unwrap();
        assert_eq!(first_create.identifier.run_id, run_id);
        assert_eq!(first_create.events.len(), ordered_event_ids.len());
        assert_eq!(first_create.identifier.event_ids, ordered_event_ids);
        assert_eq!(first_item.identifier.event_ids, ordered_event_ids);
        assert_eq!(first_item.kind, native_step_state::queue_item::KIND_START);
        assert_eq!(first_item.job_id.as_deref(), Some(first_job_id.as_str()));

        let connection = valkey.connection().await;
        let state_keys = native_step_state::run_state::RunStateKeys {
            prefix: format!("{key_prefix}:state"),
            sharded: true,
        };
        let queue_keys = native_step_state::queue_store::QueueKeys {
            prefix: format!("{key_prefix}:queue"),
        };
        let queue_item_key = queue_keys.queue_item();
        let state =
            native_step_state::run_state::RunStateStore::new_direct(connection.clone(), state_keys);
        let queue = native_step_state::queue_store::QueueStore::new_direct(connection, queue_keys);
        match state.create(first_create.clone()).await.unwrap() {
            native_step_state::run_state::Created::New(created) => {
                assert_eq!(created.metadata.identifier, first_create.identifier);
                assert_eq!(
                    created.events,
                    first_create
                        .events
                        .iter()
                        .map(|event| String::from_utf8(event.clone()).unwrap())
                        .collect::<Vec<_>>()
                );
            }
            _ => panic!("the first state write should create the run"),
        }

        // Model a crash after durable state creation and before queue enqueue.
        sqlx::query("UPDATE native_outbox SET claim_until_ms=0 WHERE id=?")
            .bind(outbox_id)
            .execute(pool)
            .await
            .unwrap();
        let retry =
            match crate::schedule_dispatch::prepare_next_versioned(pool, &mut schedule_client)
                .await
                .unwrap()
            {
                crate::schedule_dispatch::VersionedPrepareResult::Ready(ready) => ready,
                _ => panic!("the expired claim should replay its stored witness"),
            };
        assert!(!retry.inserted());
        assert_eq!(retry.claim().id, outbox_id);
        assert_eq!(retry.claim().run_id, run_id);
        assert_eq!(retry.witness().as_bytes(), first_witness);
        let stored_after_retry: (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
                .bind(outbox_id)
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(stored_after_retry.0.as_bytes(), first_witness);
        assert_eq!(stored_after_retry.1, first_digest);

        let (retry_create, retry_item, retry_job_id) =
            crate::schedule_dispatch::direct::build_direct_inputs_versioned_for_test(
                source_payload.as_bytes(),
                retry.witness().as_bytes(),
                retry.witness().digest(),
            )
            .unwrap();
        assert_eq!(retry_create.identifier, first_create.identifier);
        assert_eq!(retry_create.events, first_create.events);
        assert_eq!(retry_item.identifier.event_ids, ordered_event_ids);
        assert_eq!(retry_item.kind, native_step_state::queue_item::KIND_START);
        assert_eq!(retry_job_id, first_job_id);
        match state.create(retry_create).await.unwrap() {
            native_step_state::run_state::Created::Exists { run_id, state } => {
                assert_eq!(run_id, first_create.identifier.run_id);
                let state = state.expect("the pre-enqueue run state must be readable");
                assert_eq!(state.metadata.identifier, first_create.identifier);
                assert_eq!(state.events.len(), first_create.events.len());
            }
            _ => panic!("retry should verify the existing run state"),
        }

        let now_ms = schedule_client.server_time_ms().await.unwrap();
        let enqueued = queue
            .enqueue(retry_item.clone(), source.scheduled_at_ms(), now_ms, None)
            .await
            .unwrap();
        assert_eq!(
            enqueued.data.kind,
            native_step_state::queue_item::KIND_START
        );
        assert_eq!(enqueued.data.identifier.event_ids, ordered_event_ids);
        let expected_queue_id = native_step_state::queue_item::hash_id(&first_job_id);
        assert_eq!(enqueued.id, expected_queue_id);
        assert_ne!(enqueued.id, first_job_id);
        assert_eq!(enqueued.data.job_id.as_deref(), Some(first_job_id.as_str()));

        let mut stored_connection = valkey.connection().await;
        let stored_json: String = redis::cmd("HGET")
            .arg(&queue_item_key)
            .arg(&expected_queue_id)
            .query_async(&mut stored_connection)
            .await
            .unwrap();
        let stored_item: Value = serde_json::from_str(&stored_json).unwrap();
        assert_eq!(stored_item["id"].as_str(), Some(expected_queue_id.as_str()));
        assert!(
            stored_item["data"]
                .as_object()
                .unwrap()
                .get("job_id")
                .is_none()
        );

        let loaded = queue.load(&expected_queue_id).await.unwrap();
        assert_eq!(loaded.id, expected_queue_id);
        assert_eq!(
            loaded.data.job_id.as_deref(),
            Some(expected_queue_id.as_str()),
            "queue reads restore the omitted job ID from the hashed queue item ID"
        );
        assert!(matches!(
            queue
                .enqueue(
                    retry_item,
                    source.scheduled_at_ms(),
                    now_ms,
                    None,
                )
                .await,
            Err(native_step_state::queue_store::QueueError::ItemExists { run_id: Some(id), .. }) if id == run_id
        ));
        let queued = queue
            .run_jobs(run_id, &source.identity().env_id)
            .await
            .unwrap();
        assert_eq!(
            queued.len(),
            1,
            "the idempotent retry must leave one start item"
        );
        assert_eq!(
            queued[0].data.kind,
            native_step_state::queue_item::KIND_START
        );
        assert_eq!(queued[0].data.identifier.event_ids, ordered_event_ids);
        assert_eq!(queued[0].id, expected_queue_id);
        assert_eq!(queued[0].data.job_id.as_deref(), Some(enqueued.id.as_str()));
    }

    async fn claim_versioned_public_source(
        source_payload: &str,
    ) -> (sqlx::SqlitePool, crate::schedule_store::Claim) {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        let source = ScheduleSourceV1::from_bytes(source_payload.as_bytes()).unwrap();
        sqlx::query(
            "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
             VALUES(?,?,?,'schedule_run',?)",
        )
        .bind(&source.identity.account_id)
        .bind(&source.identity.env_id)
        .bind(format!("schedule:{}", source.identity.run_id))
        .bind(source_payload)
        .execute(&pool)
        .await
        .unwrap();
        let claim = crate::schedule_store::claim_next(&pool, 1_900_000_000_000)
            .await
            .unwrap()
            .expect("public schedule row should be claimable");
        (pool, claim)
    }

    fn terminal(output: &str) -> (TerminalPayload, TerminalPayloadView) {
        terminal_with_pinned_ids(
            output,
            vec![PinnedEventIdentityV1 {
                external_id: "01HF7YATZ8000000000000001A".into(),
                internal_id: "01HF7YATZ8000000000000001B".into(),
            }],
        )
    }

    fn terminal_with_pinned_ids(
        output: &str,
        pinned_ids: Vec<PinnedEventIdentityV1>,
    ) -> (TerminalPayload, TerminalPayloadView) {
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
                pinned_ids,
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

    fn terminal_without_generated_events() -> (TerminalPayload, TerminalPayloadView) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let facts: SourceFacts = serde_json::from_value(fixture["source"].clone()).unwrap();
        let native_step_state::schedule::ScheduleSource::PublicV1(mut schedule) =
            native_step_state::schedule::ScheduleSource::from_bytes(
                facts.source_payload.as_bytes(),
            )
            .unwrap()
        else {
            panic!("fixture parent uses a public schedule source");
        };
        schedule.event.name = "inngest/function.finished".into();
        let source_payload = String::from_utf8(schedule.to_bytes().unwrap()).unwrap();
        let prepared = native_step_state::schedule::prepare(&schedule, 1_800_000_000_000).unwrap();
        let binding = TerminalBinding::from_data(
            SourceFacts {
                authority: facts.authority,
                run_id: facts.run_id,
                source_sha256: sha256(source_payload.as_bytes()),
                source_payload,
                schedule_sha256: prepared.digest().to_owned(),
            },
            prepared.metadata()["id"].clone(),
        )
        .unwrap();
        let payload = TerminalPayload::new(
            &binding,
            TerminalInputV1 {
                status: TerminalStatus::Completed,
                finished_at_ms: 1_800_000_000_000,
                finished_at: "2027-01-15T08:00:00.000Z".into(),
                output: TerminalOutputV1::Text("done".into()),
                error_json: None,
                pinned_ids: vec![],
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

    fn finish_snapshot_for_terminal(terminal: &TerminalPayloadView) -> FinishSnapshot {
        FinishSnapshot {
            rowid: 3,
            run_id: terminal.source().run_id,
            status: terminal.status().as_str().to_owned(),
            completed_step_count: terminal.completed_step_count(),
            created_at: terminal.finished_at().to_owned(),
            output: terminal.finish_output().to_owned(),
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

    #[derive(Clone, Copy, Debug)]
    enum V31FixtureMutation {
        None,
        EventRowData,
        ParentEventData,
        PayloadInternalId,
        RunBatchId,
        RunOriginalRunId,
        PreparedWitness,
    }

    #[derive(Serialize)]
    struct CompactTerminalWireTestV2 {
        v: u32,
        source: SourceFacts,
        metadata_identifier: String,
        status: TerminalStatus,
        completed_step_count: u32,
        finished_at_ms: i64,
        finished_at: String,
        output: TerminalOutputV1,
        error_json: Option<String>,
        finish_output: String,
        compact_projection: CompactProjectionV2,
        #[serde(default, skip_serializing_if = "is_zero_i64_test")]
        attempt: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        history_result: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_encoding: Option<Value>,
    }

    fn is_zero_i64_test(value: &i64) -> bool {
        *value == 0
    }

    fn compact_terminal_view_for_test(
        source: SourceFacts,
        metadata_identifier: &str,
        projection: CompactProjectionV2,
        finished_at_ms: i64,
    ) -> TerminalPayloadView {
        let output = projection.output.clone();
        let finish_output = projection.finish_output().unwrap();
        let wire = CompactTerminalWireTestV2 {
            v: 2,
            source: source.clone(),
            metadata_identifier: metadata_identifier.to_owned(),
            status: projection.status,
            completed_step_count: 0,
            finished_at_ms,
            finished_at: chrono::DateTime::<chrono::Utc>::from_timestamp_millis(finished_at_ms)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            output,
            error_json: None,
            finish_output,
            compact_projection: projection,
            attempt: 0,
            group_id: None,
            history_result: None,
            error_encoding: None,
        };
        let bytes = serde_json::to_vec(&wire).unwrap();
        let digest = sha256(&bytes);
        let binding = TerminalBinding::from_data(source, metadata_identifier.to_owned()).unwrap();
        TerminalPayloadView::from_bytes(&bytes, &digest, &binding).unwrap()
    }

    fn v31_source_fixture(
        mutation: V31FixtureMutation,
        input_count: usize,
    ) -> (
        ScheduleSourceV1,
        SourceFacts,
        String,
        String,
        CompactProjectionV2,
    ) {
        v31_source_fixture_with_step_uri(mutation, input_count, None)
    }

    fn v31_source_fixture_with_step_uri(
        mutation: V31FixtureMutation,
        input_count: usize,
        step_uri: Option<&str>,
    ) -> (
        ScheduleSourceV1,
        SourceFacts,
        String,
        String,
        CompactProjectionV2,
    ) {
        assert!((1..=native_step_state::schedule::MAX_BATCH_EVENTS).contains(&input_count));
        let fixture: Value = serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let source_raw = fixture["source"]["source_payload"].as_str().unwrap();
        let mut schedule: ScheduleSourceV1 = serde_json::from_str(source_raw).unwrap();
        if let Some(step_uri) = step_uri {
            schedule.function.step_uri = step_uri.to_owned();
        }
        let now_ms = 1_700_000_000_000_i64;
        let finished_at_ms = now_ms + 1_000;
        let public_input = input_count == 1;
        let make_input = |index: usize, _internal_event_id: String| ScheduleEvent {
            id: format!("input-{index}"),
            name: if public_input {
                "test/schedule".into()
            } else {
                native_step_state::schedule::INVOKE_EVENT_NAME.into()
            },
            data: if public_input {
                json!({"ordinal": index})
            } else {
                json!({
                    "_inngest": { "correlation_id": format!("correlation-{index}") },
                    "ordinal": index
                })
            },
            ts: now_ms,
            v: None,
            user: json!({}),
            meta: None,
        };
        let primary_internal_id = schedule.internal_event_id.clone();
        schedule.event = make_input(0, primary_internal_id.clone());
        let batch_id = Ulid::from_parts(now_ms as u64, 500).to_string();
        let mut input_events = vec![
            ProjectionEventV1::from_json(&serde_json::to_string(&schedule.event).unwrap()).unwrap(),
        ];
        let mut batch_events = Vec::new();
        for index in 1..input_count {
            let internal_event_id =
                Ulid::from_parts(now_ms as u64, 1_000 + index as u128).to_string();
            let event = make_input(index, internal_event_id.clone());
            input_events.push(
                ProjectionEventV1::from_json(&serde_json::to_string(&event).unwrap()).unwrap(),
            );
            batch_events.push(ScheduleBatchEvent {
                internal_event_id,
                event,
            });
        }
        schedule.received_at_ms = now_ms;
        schedule.scheduled_at_ms = now_ms;
        schedule.batch = Some(ScheduleBatch {
            id: batch_id.clone(),
            events: batch_events,
        });
        let source_bytes = schedule.to_bytes().unwrap();
        let source_payload = String::from_utf8(source_bytes.clone()).unwrap();
        let prepared = native_step_state::schedule::prepare(&schedule, now_ms + 1).unwrap();
        let (prepared_payload, schedule_sha256) = match mutation {
            V31FixtureMutation::PreparedWitness => {
                let raw = "malformed-prepared-witness".to_owned();
                let digest = sha256(raw.as_bytes());
                (raw, digest)
            }
            _ => (
                String::from_utf8(prepared.as_bytes().to_vec()).unwrap(),
                prepared.digest().to_owned(),
            ),
        };
        let source_facts = SourceFacts {
            authority: native_step_state::operation::SourceAuthority::Schedule { outbox_id: 1 },
            run_id: Ulid::from_string(&schedule.identity.run_id)
                .unwrap()
                .to_bytes(),
            source_sha256: sha256(&source_bytes),
            source_payload,
            schedule_sha256,
        };
        let metadata_identifier = prepared.metadata().get("id").unwrap().clone();

        let mut lifecycle = Vec::with_capacity(input_count * 2);
        for index in 0..input_count as u16 {
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: index,
                kind: CompactLifecycleKindV2::Finished,
                external_id: Ulid::from_parts(finished_at_ms as u64, 40_000 + u128::from(index))
                    .to_string(),
                internal_id: Ulid::from_parts(
                    finished_at_ms as u64,
                    50_000 + u128::from(index) * 2,
                )
                .to_string(),
            });
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: index,
                kind: CompactLifecycleKindV2::Failed,
                external_id: schedule.identity.run_id.clone(),
                internal_id: Ulid::from_parts(
                    finished_at_ms as u64,
                    50_001 + u128::from(index) * 2,
                )
                .to_string(),
            });
        }
        let mut deferred_events = Vec::with_capacity(20);
        for index in 0..20_u128 {
            let deferred_hash = format!("fixture-defer-{index}");
            let external_id =
                crate::run_trace::defer_event_id(&schedule.identity.run_id, &deferred_hash)
                    .unwrap();
            let internal_id = crate::run_trace::defer_internal_event_id(
                &schedule.identity.run_id,
                &deferred_hash,
            )
            .unwrap();
            let defer_span_id =
                crate::run_trace::defer_span_id(&schedule.identity.run_id, &deferred_hash);
            let defer_trace_id = crate::run_trace::trace_id(&schedule.identity.run_id);
            let defer_root_span_id = crate::run_trace::root_span_id(&schedule.identity.run_id);
            let data = json!({
                "_inngest": {
                    "fn_slug": schedule.function.slug,
                    "parent_app_id": schedule.identity.app_id,
                    "parent_defer_span": {
                        "tp": format!("00-{defer_trace_id}-{defer_span_id}-00"),
                        "dsid": defer_span_id,
                        "dstp": format!("00-{defer_trace_id}-{defer_root_span_id}-00")
                    },
                    "parent_fn_id": schedule.identity.function_id,
                    "parent_fn_slug": schedule.function.slug,
                    "parent_run_id": schedule.identity.run_id
                },
                "defer_index": index
            });
            let sql_data_json = native_step_state::go_json::go_json(&data).unwrap();
            let delivery_event_json = format!(
                "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{finished_at_ms}}}",
                serde_json::to_string(&external_id).unwrap(),
                serde_json::to_string("inngest/deferred.schedule").unwrap(),
                sql_data_json,
            );
            let publication_json = format!(
                "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{delivery_event_json}}}",
                serde_json::to_string(&internal_id).unwrap(),
            );
            deferred_events.push(CompactDeferredEventV2 {
                external_id,
                internal_id,
                publication_json,
                delivery_event_json,
                sql_data_json,
                sql_user_json: "null".into(),
            });
        }
        let projection = CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Failed,
            finished_at_ms,
            function_slug: schedule.function.slug.clone(),
            parent_run_id: schedule.identity.run_id.clone(),
            input_events,
            output: TerminalOutputV1::Text("failed output".into()),
            error_json: None,
            lifecycle,
            deferred_events,
        })
        .unwrap();
        assert_eq!(projection.generated_count(), input_count * 2 + 20);
        (
            schedule,
            source_facts,
            metadata_identifier,
            prepared_payload,
            projection,
        )
    }

    fn generated_row_facts_for_test(
        event: &TerminalGeneratedEventView,
        rowid: i64,
        received_at: &str,
        override_event_data: Option<String>,
    ) -> EventRowFactsV2 {
        let internal_id = canonical_ulid(&event.internal_id).unwrap();
        let mut delivery: Value = serde_json::from_str(&event.delivery_event_json).unwrap();
        delivery
            .as_object_mut()
            .unwrap()
            .insert("user".to_owned(), Value::Null);
        let delivery: ScheduleEvent = serde_json::from_value(delivery).unwrap();
        let event_ts = crate::intake::sqlite_timestamp(delivery.ts);
        let mut row = EventRowFactsV2 {
            rowid,
            internal_id,
            account_id: None,
            workspace_id: None,
            source: None,
            source_id: None,
            received_at: received_at.to_owned(),
            event_id: event.external_id.clone(),
            event_name: delivery.name,
            event_data: override_event_data.unwrap_or_else(|| event.sql_data_json.clone()),
            event_user: event.sql_user_json.clone(),
            event_v: delivery.v,
            event_ts,
            original_row_json: String::new(),
        };
        row.original_row_json = serde_json::json!([
            row.internal_id,
            row.account_id,
            row.workspace_id,
            row.source,
            row.source_id,
            row.received_at,
            row.event_id,
            row.event_name,
            row.event_data,
            row.event_user,
            row.event_v,
            row.event_ts
        ])
        .to_string();
        row
    }

    fn parent_row_facts_for_test(schedule: &ScheduleSourceV1) -> EventRowFactsV2 {
        let event = &schedule.event;
        let run_started_at = crate::intake::sqlite_timestamp(event.ts);
        let mut row = EventRowFactsV2 {
            rowid: 1,
            internal_id: canonical_ulid(&schedule.internal_event_id).unwrap(),
            account_id: None,
            workspace_id: None,
            source: None,
            source_id: None,
            received_at: run_started_at,
            event_id: event.id.clone(),
            event_name: event.name.clone(),
            event_data: native_step_state::go_json::go_json(&event.data).unwrap(),
            event_user: native_step_state::go_json::go_json(&event.user).unwrap(),
            event_v: event.v.clone(),
            event_ts: crate::intake::sqlite_timestamp(event.ts),
            original_row_json: String::new(),
        };
        row.original_row_json = serde_json::json!([
            row.internal_id,
            row.account_id,
            row.workspace_id,
            row.source,
            row.source_id,
            row.received_at,
            row.event_id,
            row.event_name,
            row.event_data,
            row.event_user,
            row.event_v,
            row.event_ts
        ])
        .to_string();
        row
    }

    fn run_snapshot_for_test(schedule: &ScheduleSourceV1) -> RunSnapshot {
        let batch_id = schedule
            .batch
            .as_ref()
            .map(|batch| canonical_ulid(&batch.id).unwrap());
        let run_id = canonical_ulid(&schedule.identity.run_id).unwrap();
        let event_id = canonical_ulid(&schedule.internal_event_id).unwrap();
        let run_started_at = crate::intake::sqlite_timestamp(schedule.received_at_ms);
        let mut snapshot = RunSnapshot {
            rowid: 1,
            run_id,
            run_started_at,
            function_id: schedule.identity.function_id.clone(),
            function_version: i64::from(schedule.function.version),
            trigger_type: "event".into(),
            event_id,
            batch_id,
            original_run_id: None,
            cron: None,
            workspace_id: schedule.identity.env_id.clone(),
            original_row_json: String::new(),
        };
        snapshot.original_row_json = serde_json::json!([
            snapshot.run_id,
            snapshot.run_started_at,
            snapshot.function_id,
            snapshot.function_version,
            snapshot.trigger_type,
            snapshot.event_id,
            snapshot.batch_id,
            snapshot.original_run_id,
            snapshot.cron,
            snapshot.workspace_id
        ])
        .to_string();
        snapshot
    }

    async fn seed_v31_reader_fixture(
        mutation: V31FixtureMutation,
    ) -> (sqlx::SqlitePool, TerminalPayloadView) {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::initialize_v31_schema_for_test(&pool).await;
        let terminal = seed_v31_reader_fixture_on_pool(&pool, mutation, 16, None).await;
        (pool, terminal)
    }

    async fn seed_v31_reader_fixture_with_input_count(
        mutation: V31FixtureMutation,
        input_count: usize,
    ) -> (sqlx::SqlitePool, TerminalPayloadView) {
        seed_v31_reader_fixture_with_input_count_and_step_uri(mutation, input_count, None).await
    }

    async fn seed_v31_reader_fixture_with_input_count_and_step_uri(
        mutation: V31FixtureMutation,
        input_count: usize,
        step_uri: Option<&str>,
    ) -> (sqlx::SqlitePool, TerminalPayloadView) {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        let terminal =
            seed_v31_reader_fixture_on_pool(&pool, mutation, input_count, step_uri).await;
        (pool, terminal)
    }

    async fn seed_v31_reader_fixture_on_pool(
        pool: &sqlx::SqlitePool,
        mutation: V31FixtureMutation,
        input_count: usize,
        step_uri: Option<&str>,
    ) -> TerminalPayloadView {
        let (schedule, source, metadata_identifier, prepared_payload, projection) =
            v31_source_fixture_with_step_uri(mutation, input_count, step_uri);
        let base_view = compact_terminal_view_for_test(
            source.clone(),
            &metadata_identifier,
            projection.clone(),
            1_700_000_001_000,
        );
        let terminal = if matches!(mutation, V31FixtureMutation::PayloadInternalId) {
            let mut changed_projection = projection.clone();
            changed_projection.lifecycle[0].internal_id =
                Ulid::from_parts(1_700_000_001_000, 99_999).to_string();
            compact_terminal_view_for_test(
                source.clone(),
                &metadata_identifier,
                changed_projection,
                1_700_000_001_000,
            )
        } else {
            base_view.clone()
        };

        let run_id = source.run_id;
        let parent_event = parent_row_facts_for_test(&schedule);
        let mut run = run_snapshot_for_test(&schedule);
        if matches!(mutation, V31FixtureMutation::RunBatchId) {
            run.batch_id = Some(Ulid::from_parts(1_700_000_000_000, 900).to_bytes());
        }
        if matches!(mutation, V31FixtureMutation::RunOriginalRunId) {
            run.original_run_id = Some(Ulid::from_parts(1_700_000_000_000, 901).to_bytes());
        }
        let finish = FinishSnapshot {
            rowid: 1,
            run_id,
            status: terminal.status().as_str().to_owned(),
            completed_step_count: terminal.completed_step_count(),
            created_at: terminal.finished_at().to_owned(),
            output: terminal.finish_output().to_owned(),
        };

        sqlx::query(
            "INSERT INTO native_outbox
               (id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256)
             VALUES(1,?,?,?,?,?,?,?)",
        )
        .bind(&schedule.identity.account_id)
        .bind(&schedule.identity.env_id)
        .bind(format!("schedule:{}", schedule.identity.run_id))
        .bind("schedule_run")
        .bind(&source.source_payload)
        .bind(&prepared_payload)
        .bind(&source.schedule_sha256)
        .execute(pool)
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO function_runs
               (rowid,run_id,run_started_at,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
             VALUES(1,?,?,?,?,?,?,?,?)",
        )
        .bind(run.run_id.as_slice())
        .bind(&run.run_started_at)
        .bind(&run.function_id)
        .bind(run.function_version)
        .bind(&run.trigger_type)
        .bind(run.event_id.as_slice())
        .bind(run.batch_id.map(|id| id.to_vec()))
        .bind(&run.workspace_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
             VALUES(?,?,?,'failed')",
        )
        .bind(run_id.as_slice())
        .bind(&run.function_id)
        .bind(run.event_id.as_slice())
        .execute(pool)
        .await
        .unwrap();

        let parent_data = if matches!(mutation, V31FixtureMutation::ParentEventData) {
            r#"{"tampered":true}"#.to_owned()
        } else {
            parent_event.event_data.clone()
        };
        sqlx::query(
            "INSERT INTO events
               (rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_v,event_ts)
             VALUES(1,?,?,?,?,?,?,?,?)",
        )
        .bind(parent_event.internal_id.as_slice())
        .bind(&parent_event.received_at)
        .bind(&parent_event.event_id)
        .bind(&parent_event.event_name)
        .bind(&parent_data)
        .bind(&parent_event.event_user)
        .bind(&parent_event.event_v)
        .bind(&parent_event.event_ts)
        .execute(pool)
        .await
        .unwrap();

        let mut expected_rows = Vec::with_capacity(terminal.generated_count());
        for index in 0..terminal.generated_count() {
            let event = base_view.generated_at(index as u16).unwrap().unwrap();
            let expected = generated_row_facts_for_test(
                &event,
                i64::try_from(index).unwrap() + 2,
                &parent_event.received_at,
                None,
            );
            expected_rows.push(expected.clone());
            let physical_data =
                if matches!(mutation, V31FixtureMutation::EventRowData) && index == 0 {
                    r#"{"tampered":true}"#.to_owned()
                } else {
                    expected.event_data
                };
            sqlx::query(
                "INSERT INTO events
                   (rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_v,event_ts)
                 VALUES(?,?,?,?,?,?,?,?,?)",
            )
            .bind(expected.rowid)
            .bind(expected.internal_id.as_slice())
            .bind(&expected.received_at)
            .bind(&expected.event_id)
            .bind(&expected.event_name)
            .bind(physical_data)
            .bind(&expected.event_user)
            .bind(&expected.event_v)
            .bind(&expected.event_ts)
            .execute(pool)
            .await
            .unwrap();
        }
        if matches!(mutation, V31FixtureMutation::None) {
            // An unlinked row must not enter the bounded terminal scan.
            sqlx::query(
                "INSERT INTO events(rowid,internal_id,event_id,event_name,event_ts)
                 VALUES(9000,zeroblob(16),'unrelated','unrelated','raw timestamp')",
            )
            .execute(pool)
            .await
            .unwrap();
        }

        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
            .bind(run_id.as_slice())
            .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO function_finishes(rowid,run_id,status,output,completed_step_count,created_at)
             VALUES(1,?,?,?,?,?)",
        )
        .bind(run_id.as_slice())
        .bind(&finish.status)
        .bind(&finish.output)
        .bind(finish.completed_step_count)
        .bind(&finish.created_at)
        .execute(pool)
        .await
        .unwrap();

        for (kind, role, rowid, target_id) in [
            ("source", "parent", Some(1), None),
            ("status", "parent", None, Some(run_id)),
            ("run", "parent", Some(1), Some(run_id)),
            ("event", "parent", Some(1), Some(parent_event.internal_id)),
            ("finish", "finish", Some(1), Some(run_id)),
        ] {
            insert_terminal_link(pool, &run_id, kind, role, rowid, target_id).await;
        }
        for row in &expected_rows {
            let generated_index = row.rowid - 2;
            insert_terminal_link(
                pool,
                &run_id,
                "event",
                &format!("generated:{generated_index}"),
                Some(row.rowid),
                Some(row.internal_id),
            )
            .await;
        }

        let mut evidence = CompactMatchEvidenceV2::from_terminal_rows(
            &base_view,
            &run,
            &parent_event,
            &finish,
            expected_rows,
            Vec::new(),
        )
        .unwrap();
        // SQL intentionally cannot parse the compact payload's canonical
        // internal ULID string. The Rust read must catch this mismatch after
        // the V31 manifest has bound the physical byte IDs.
        evidence.terminal_sha256 = terminal.digest().to_owned();
        let evidence_bytes = evidence.bounded_bytes().unwrap();
        sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
            .bind(run_id.as_slice())
            .bind(String::from_utf8(evidence_bytes).unwrap())
            .execute(pool)
            .await
            .unwrap();

        terminal
    }
    fn read_compact_fixture_evidence(evidence_bytes: &str) -> CompactMatchEvidenceV2 {
        CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap()
    }

    fn test_terminal_provenance(
        terminal: &TerminalPayloadView,
        evidence: &CompactMatchEvidenceV2,
        generated: &TerminalGeneratedEventView,
    ) -> TerminalProvenanceV2 {
        let parent_outbox_id = match &terminal.source().authority {
            SourceAuthority::Schedule { outbox_id } => *outbox_id,
            SourceAuthority::Adoption { .. } => panic!("fixture uses a scheduled source"),
        };
        TerminalProvenanceV2 {
            v: 2,
            parent_run_id: crate::intake::ulid_string(&terminal.source().run_id),
            parent_outbox_id,
            parent_source_sha256: terminal.source().source_sha256.clone(),
            parent_schedule_sha256: terminal.source().schedule_sha256.clone(),
            terminal_sha256: terminal.digest().to_owned(),
            status: terminal.status(),
            generated_index: generated.generated_index,
            event_rowid: evidence.generated_events[usize::from(generated.generated_index)].rowid,
            external_event_id: generated.external_id.clone(),
            internal_event_id: generated.internal_id.clone(),
        }
    }

    fn internal_child_source_for_test(
        terminal: &TerminalPayloadView,
        evidence: &CompactMatchEvidenceV2,
        generated_index: u16,
        child_run_id: &str,
    ) -> InternalSourceVersionedV2 {
        let generated = terminal.generated_at(generated_index).unwrap().unwrap();
        let parent =
            VersionedScheduleSource::from_bytes(terminal.source().source_payload.as_bytes())
                .unwrap();
        let mut identity = parent.identity().clone();
        identity.run_id = child_run_id.to_owned();
        let child_created_at_ms = i64::try_from(
            Ulid::from_string(child_run_id)
                .expect("fixture child run ID is a ULID")
                .timestamp_ms(),
        )
        .unwrap();
        let event_ts = serde_json::from_str::<Value>(&generated.delivery_event_json).unwrap()["ts"]
            .as_i64()
            .unwrap();
        let received_at_ms = (terminal.finished_at_ms() + 1)
            .max(child_created_at_ms)
            .max(event_ts);
        InternalSourceVersionedV2 {
            v: 2,
            identity,
            internal_event_id: generated.internal_id.clone(),
            function: parent.function().clone(),
            event_json: generated.delivery_event_json.clone(),
            received_at_ms,
            scheduled_at_ms: received_at_ms.max(event_ts),
            provenance: TerminalProvenanceWire::V2(test_terminal_provenance(
                terminal, evidence, &generated,
            )),
        }
    }

    fn internal_batch_source_for_test(
        terminal: &TerminalPayloadView,
        evidence: &CompactMatchEvidenceV2,
        generated_index: u16,
        child_run_id: &str,
        batch_id: &str,
    ) -> InternalScheduleBatchVersionedV4 {
        let generated = terminal.generated_at(generated_index).unwrap().unwrap();
        let parent =
            ScheduleSource::from_bytes(terminal.source().source_payload.as_bytes()).unwrap();
        let ScheduleSource::PublicV1(mut schedule) = parent else {
            panic!("fixture parent source is public V1")
        };
        schedule.identity.run_id = child_run_id.to_owned();
        let child_created_at_ms = i64::try_from(
            Ulid::from_string(child_run_id)
                .expect("fixture child run ID is a ULID")
                .timestamp_ms(),
        )
        .unwrap();
        let generated_event = generated_schedule_event(&generated).unwrap();
        schedule.received_at_ms = (terminal.finished_at_ms() + 1)
            .max(child_created_at_ms)
            .max(generated_event.ts);
        schedule.scheduled_at_ms = schedule.received_at_ms.max(generated_event.ts);
        schedule.internal_event_id = Ulid::from_parts(child_created_at_ms as u64, 703).to_string();
        schedule.event = ScheduleEvent {
            id: Ulid::from_parts(child_created_at_ms as u64, 704).to_string(),
            name: "test/batch-primary".into(),
            data: json!({"primary": true}),
            ts: generated_event.ts,
            v: None,
            user: json!({}),
            meta: None,
        };
        schedule.batch = Some(ScheduleBatch {
            id: batch_id.to_owned(),
            events: vec![ScheduleBatchEvent {
                internal_event_id: generated.internal_id.clone(),
                event: generated_event,
            }],
        });
        InternalScheduleBatchVersionedV4 {
            v: 4,
            schedule,
            members: vec![
                InternalBatchMemberVersioned {
                    event_json: None,
                    provenance: None,
                },
                InternalBatchMemberVersioned {
                    event_json: Some(generated.delivery_event_json.clone()),
                    provenance: Some(TerminalProvenanceWire::V2(test_terminal_provenance(
                        terminal, evidence, &generated,
                    ))),
                },
            ],
        }
    }

    fn child_run_snapshot_for_test(
        source: &VersionedScheduleSource,
        rowid: i64,
        batch_id: Option<&str>,
        received_at_ms: i64,
    ) -> RunSnapshot {
        let identity = source.identity();
        let mut run = RunSnapshot {
            rowid,
            run_id: canonical_ulid(&identity.run_id).unwrap(),
            run_started_at: crate::intake::sqlite_timestamp(received_at_ms),
            function_id: identity.function_id.clone(),
            function_version: i64::from(source.function().version),
            trigger_type: "event".into(),
            event_id: canonical_ulid(source.internal_event_id()).unwrap(),
            batch_id: batch_id.map(|id| canonical_ulid(id).unwrap()),
            original_run_id: None,
            cron: None,
            workspace_id: identity.env_id.clone(),
            original_row_json: String::new(),
        };
        run.original_row_json = serde_json::json!([
            run.run_id,
            run.run_started_at,
            run.function_id,
            run.function_version,
            run.trigger_type,
            run.event_id,
            run.batch_id,
            run.original_run_id,
            run.cron,
            run.workspace_id
        ])
        .to_string();
        run
    }

    async fn insert_v32_child_source(
        pool: &sqlx::SqlitePool,
        source_payload: String,
        received_at_ms: i64,
        batch_id: Option<&str>,
        rowid: i64,
        outbox_id: i64,
    ) -> (RunSnapshot, Outbox) {
        let source = ScheduleSource::from_bytes_versioned(source_payload.as_bytes()).unwrap();
        let prepared =
            native_step_state::schedule::prepare_source_versioned(&source, received_at_ms).unwrap();
        let identity = source.identity();
        let run = child_run_snapshot_for_test(&source, rowid, batch_id, received_at_ms);
        sqlx::query(
            "INSERT INTO native_outbox
               (id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256)
             VALUES(?,?,?,?,?,?,?,?)",
        )
        .bind(outbox_id)
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .bind(format!("schedule:{}", identity.run_id))
        .bind("schedule_run")
        .bind(&source_payload)
        .bind(std::str::from_utf8(prepared.as_bytes()).unwrap())
        .bind(prepared.digest())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO function_runs
               (rowid,run_id,run_started_at,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
             VALUES(?,?,?,?,?,?,?,?,?)",
        )
        .bind(run.rowid)
        .bind(run.run_id.as_slice())
        .bind(&run.run_started_at)
        .bind(&run.function_id)
        .bind(run.function_version)
        .bind(&run.trigger_type)
        .bind(run.event_id.as_slice())
        .bind(run.batch_id.map(|id| id.to_vec()))
        .bind(&run.workspace_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
             VALUES(?,?,?,'queued')",
        )
        .bind(run.run_id.as_slice())
        .bind(&run.function_id)
        .bind(run.event_id.as_slice())
        .execute(pool)
        .await
        .unwrap();
        let outbox = Outbox {
            id: outbox_id,
            account_id: identity.account_id.clone(),
            workspace_id: identity.env_id.clone(),
            dedupe_key: format!("schedule:{}", identity.run_id),
            kind: "schedule_run".into(),
            payload: source_payload,
        };
        (run, outbox)
    }

    async fn install_v32_child_links(
        pool: &sqlx::SqlitePool,
        terminal: &TerminalPayloadView,
        generated_index: u16,
        function_id: &str,
        run: &RunSnapshot,
        outbox: &Outbox,
    ) {
        sqlx::query("DROP TRIGGER native_terminal_link_insert")
            .execute(pool)
            .await
            .unwrap();
        let role = format!("child:{generated_index}:{function_id}");
        insert_terminal_link(
            pool,
            &terminal.source().run_id,
            "source",
            &role,
            Some(outbox.id),
            None,
        )
        .await;
        insert_terminal_link(
            pool,
            &terminal.source().run_id,
            "run",
            &role,
            Some(run.rowid),
            Some(run.run_id),
        )
        .await;
        insert_terminal_link(
            pool,
            &terminal.source().run_id,
            "status",
            &role,
            None,
            Some(run.run_id),
        )
        .await;
    }

    async fn save_v32_evidence(
        pool: &sqlx::SqlitePool,
        terminal: &TerminalPayloadView,
        evidence: &CompactMatchEvidenceV2,
    ) {
        let bytes = evidence.bounded_bytes().unwrap();
        sqlx::query("DROP TRIGGER IF EXISTS native_terminal_evidence_v2_update")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(String::from_utf8(bytes).unwrap())
            .bind(terminal.source().run_id.as_slice())
            .execute(pool)
            .await
            .unwrap();
    }

    async fn seed_v32_internal_child_fixture() -> (sqlx::SqlitePool, TerminalPayloadView, [u8; 16])
    {
        seed_v32_internal_child_fixture_with_provenance_rowid_tampering(false).await
    }

    async fn seed_v32_internal_child_fixture_with_provenance_rowid_tampering(
        tamper_event_rowid: bool,
    ) -> (sqlx::SqlitePool, TerminalPayloadView, [u8; 16]) {
        let (pool, terminal) =
            seed_v31_reader_fixture_with_input_count(V31FixtureMutation::None, 129).await;
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut evidence = read_compact_fixture_evidence(&evidence_bytes);
        let generated_index = 256;
        let generated = terminal.generated_at(generated_index).unwrap().unwrap();
        let child_run_id = Ulid::from_parts(1_700_000_002_000, 700).to_string();
        let mut source =
            internal_child_source_for_test(&terminal, &evidence, generated_index, &child_run_id);
        if tamper_event_rowid {
            let TerminalProvenanceWire::V2(provenance) = &mut source.provenance else {
                unreachable!("compact parent fixtures use V2 provenance")
            };
            provenance.event_rowid += 1;
        }
        let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let (run, outbox) = insert_v32_child_source(
            &pool,
            source_payload.clone(),
            source.received_at_ms,
            None,
            2,
            2,
        )
        .await;
        install_v32_child_links(
            &pool,
            &terminal,
            generated_index,
            &run.function_id,
            &run,
            &outbox,
        )
        .await;
        let created_at_ms = source.received_at_ms;
        let reservation = CompactReservationV2 {
            account_id: source.identity.account_id.clone(),
            workspace_id: source.identity.env_id.clone(),
            function_id: run.function_id.clone(),
            event_id: generated.external_id.clone(),
            run_id: run.run_id,
            created_at_ms,
            expires_at_ms: created_at_ms + 86_400_000,
        };
        let source_sha256 = sha256(source_payload.as_bytes());
        evidence.matches.push(CompactMatchDecisionV2 {
            generated_index,
            function_id: run.function_id.clone(),
            app_id: Some(source.identity.app_id.clone()),
            function_version: Some(source.function.version),
            configuration_sha256: sha256(b"test configuration"),
            matching_trigger_indices: vec![0],
            disposition: CompactMatchDispositionV2::Scheduled {
                scheduled: Box::new(CompactScheduledRunV2 {
                    reservation: Some(reservation),
                    run: CompactRunRefV2::from_snapshot(&run),
                    internal_event_id: run.event_id,
                    outbox: CompactOutboxRefV2 {
                        id: outbox.id,
                        account_id: outbox.account_id.clone(),
                        workspace_id: outbox.workspace_id.clone(),
                        dedupe_key: outbox.dedupe_key.clone(),
                        kind: outbox.kind.clone(),
                        payload_sha256: source_sha256.clone(),
                    },
                    source_sha256,
                }),
            },
        });
        save_v32_evidence(&pool, &terminal, &evidence).await;
        let child_run_id = canonical_ulid(&child_run_id).unwrap();
        (pool, terminal, child_run_id)
    }

    async fn set_v32_parent_direct_owner(pool: &sqlx::SqlitePool, terminal: &TerminalPayloadView) {
        sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=1")
            .bind(crate::intake::ulid_string(&terminal.source().run_id))
            .execute(pool)
            .await
            .unwrap();
    }

    async fn set_v32_run_owner(pool: &sqlx::SqlitePool, run_id: &str, owner: &str) {
        sqlx::query("DROP TRIGGER IF EXISTS native_run_owners_owner_guard")
            .execute(pool)
            .await
            .unwrap();
        let changed = sqlx::query("UPDATE native_run_owners SET owner=? WHERE run_id=?")
            .bind(owner)
            .bind(run_id)
            .execute(pool)
            .await
            .unwrap()
            .rows_affected();
        assert_eq!(changed, 1, "fixture run owner must exist");
    }

    async fn direct_item_from_outbox(
        pool: &sqlx::SqlitePool,
        outbox_id: i64,
    ) -> native_step_state::queue_item::Item {
        let row = sqlx::query(
            "SELECT payload,prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?",
        )
        .bind(outbox_id)
        .fetch_one(pool)
        .await
        .unwrap();
        let payload: String = row.try_get("payload").unwrap();
        let prepared_payload: String = row.try_get("prepared_payload").unwrap();
        let prepared_sha256: String = row.try_get("prepared_sha256").unwrap();
        let source = VersionedScheduleSource::from_bytes(payload.as_bytes()).unwrap();
        let witness =
            PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
                .unwrap();
        let queue_item: QueueItem = serde_json::from_str(witness.queue_item()).unwrap();
        let mut item = queue_item.data;
        // The Go start item carries the batch ID from run metadata; the prepared
        // witness queue encoding predates that field and intentionally omits it.
        item.identifier.batch_id = source.batch_id().map(str::to_owned);
        item
    }

    fn retry_start_item(
        start: &native_step_state::queue_item::Item,
        function_step_id: &str,
    ) -> native_step_state::queue_item::Item {
        let mut retry = start.clone();
        retry.attempt = 1;
        let payload = retry.payload.as_deref().unwrap();
        let mut edge: native_step_state::queue_item::PayloadEdge =
            serde_json::from_str(payload.get()).unwrap();
        edge.edge.incoming = function_step_id.to_owned();
        edge.edge.outgoing = "$trigger".to_owned();
        retry.payload = Some(serde_json::value::to_raw_value(&edge).unwrap());
        retry
    }

    fn continuation_item(
        start: &native_step_state::queue_item::Item,
    ) -> native_step_state::queue_item::Item {
        let mut continuation = start.clone();
        continuation.kind = native_step_state::queue_item::KIND_EDGE.to_owned();
        continuation.group_id = "next-group".to_owned();
        continuation.metadata.clear();
        let payload = native_step_state::queue_item::PayloadEdge {
            edge: native_step_state::queue_item::Edge {
                incoming: "$trigger".to_owned(),
                outgoing: "step-1".to_owned(),
                ..Default::default()
            },
        };
        continuation.payload = Some(serde_json::value::to_raw_value(&payload).unwrap());
        continuation
    }

    async fn assert_direct_lookup_rejects_event_identity_tampering(
        pool: &sqlx::SqlitePool,
        item: &native_step_state::queue_item::Item,
    ) {
        let wrong_id = Ulid::from_parts(1_800_000_000_000, 99_999).to_string();

        let mut wrong_primary = item.clone();
        wrong_primary.identifier.event_id = wrong_id.clone();
        assert!(
            crate::direct_worker::lookup_source_versioned(pool, &wrong_primary)
                .await
                .is_err(),
            "the incoming primary event ID must match the retained source"
        );

        let mut wrong_event_ids = item.clone();
        if wrong_event_ids.identifier.event_ids.len() > 1 {
            wrong_event_ids.identifier.event_ids.swap(0, 1);
        } else {
            wrong_event_ids.identifier.event_ids[0] = wrong_id.clone();
        }
        assert!(
            crate::direct_worker::lookup_source_versioned(pool, &wrong_event_ids)
                .await
                .is_err(),
            "incoming event IDs must match the retained source in order"
        );

        let mut wrong_batch = item.clone();
        wrong_batch.identifier.batch_id = Some(wrong_id);
        assert!(
            crate::direct_worker::lookup_source_versioned(pool, &wrong_batch)
                .await
                .is_err(),
            "the incoming batch ID must match the retained source"
        );

        if item.identifier.batch_id.is_some() {
            let mut missing_batch = item.clone();
            missing_batch.identifier.batch_id = None;
            assert!(
                crate::direct_worker::lookup_source_versioned(pool, &missing_batch)
                    .await
                    .is_err(),
                "a versioned batched run cannot omit its retained batch ID"
            );
        }
    }

    async fn load_v32_single_internal_child(
        pool: &sqlx::SqlitePool,
        child_run_id: &[u8; 16],
    ) -> Result<crate::internal_source::InternalSourceSnapshot, crate::operation_store::StoreError>
    {
        let payload: String = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE id=2 AND kind='schedule_run'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        let child_id = crate::intake::ulid_string(child_run_id);
        assert!(payload.contains(&child_id));
        let mut connection = pool.acquire().await.unwrap();
        crate::internal_source::load_source_versioned(&mut connection, &payload, 2).await
    }

    async fn seed_v32_internal_batch_fixture() -> (sqlx::SqlitePool, TerminalPayloadView) {
        seed_v32_internal_batch_fixture_with_step_uri(None).await
    }

    async fn seed_v32_internal_batch_fixture_with_step_uri(
        step_uri: Option<&str>,
    ) -> (sqlx::SqlitePool, TerminalPayloadView) {
        let (pool, terminal) = seed_v31_reader_fixture_with_input_count_and_step_uri(
            V31FixtureMutation::None,
            16,
            step_uri,
        )
        .await;
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut evidence = read_compact_fixture_evidence(&evidence_bytes);
        let generated_index = 32;
        let generated = terminal.generated_at(generated_index).unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&generated.delivery_event_json).unwrap()["name"],
            "inngest/deferred.schedule"
        );
        let child_id = Ulid::from_parts(1_700_000_002_000, 701).to_string();
        let batch_id = Ulid::from_parts(1_700_000_002_000, 702).to_string();
        let source = internal_batch_source_for_test(
            &terminal,
            &evidence,
            generated_index,
            &child_id,
            &batch_id,
        );
        let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let (run, outbox) = insert_v32_child_source(
            &pool,
            source_payload,
            source.schedule.received_at_ms,
            Some(&batch_id),
            2,
            2,
        )
        .await;
        install_v32_child_links(
            &pool,
            &terminal,
            generated_index,
            &run.function_id,
            &run,
            &outbox,
        )
        .await;
        let source_sha256 = sha256(outbox.payload.as_bytes());
        evidence.matches.push(CompactMatchDecisionV2 {
            generated_index,
            function_id: run.function_id.clone(),
            app_id: Some(source.schedule.identity.app_id.clone()),
            function_version: Some(source.schedule.function.version),
            configuration_sha256: sha256(b"test configuration"),
            matching_trigger_indices: vec![0],
            disposition: CompactMatchDispositionV2::BatchScheduled {
                scheduled: Box::new(CompactBatchScheduleV2 {
                    batch_id,
                    scheduled: CompactScheduledRunV2 {
                        reservation: None,
                        run: CompactRunRefV2::from_snapshot(&run),
                        internal_event_id: run.event_id,
                        outbox: CompactOutboxRefV2 {
                            id: outbox.id,
                            account_id: outbox.account_id.clone(),
                            workspace_id: outbox.workspace_id.clone(),
                            dedupe_key: outbox.dedupe_key.clone(),
                            kind: outbox.kind.clone(),
                            payload_sha256: source_sha256.clone(),
                        },
                        source_sha256,
                    },
                }),
            },
        });
        save_v32_evidence(&pool, &terminal, &evidence).await;
        (pool, terminal)
    }

    struct LegacyParentForMixedBatch {
        terminal: TerminalPayloadView,
        evidence: MatchEvidenceV1,
    }

    async fn seed_legacy_parent_for_mixed_batch(
        pool: &sqlx::SqlitePool,
    ) -> LegacyParentForMixedBatch {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let mut schedule: ScheduleSourceV1 =
            serde_json::from_str(fixture["source"]["source_payload"].as_str().unwrap()).unwrap();
        schedule.identity.run_id = Ulid::from_parts(1_700_000_000_000, 900).to_string();
        schedule.internal_event_id = Ulid::from_parts(1_700_000_000_000, 901).to_string();
        schedule.event.id = "legacy-mixed-batch-parent-event".into();
        schedule.received_at_ms = 1_700_000_000_000;
        schedule.scheduled_at_ms = schedule.received_at_ms;

        let prepared =
            native_step_state::schedule::prepare(&schedule, schedule.received_at_ms + 1).unwrap();
        let prepared_payload = String::from_utf8(prepared.as_bytes().to_vec()).unwrap();
        let source_payload = String::from_utf8(schedule.to_bytes().unwrap()).unwrap();
        let source = SourceFacts {
            authority: SourceAuthority::Schedule { outbox_id: 3 },
            run_id: canonical_ulid(&schedule.identity.run_id).unwrap(),
            source_sha256: sha256(source_payload.as_bytes()),
            source_payload: source_payload.clone(),
            schedule_sha256: prepared.digest().to_owned(),
        };
        let binding =
            TerminalBinding::from_data(source, prepared.metadata().get("id").unwrap().clone())
                .unwrap();
        let defer_hash = "legacy-mixed-v4-sibling";
        let deferred_external =
            crate::run_trace::defer_event_id(&schedule.identity.run_id, defer_hash).unwrap();
        let deferred_internal =
            crate::run_trace::defer_internal_event_id(&schedule.identity.run_id, defer_hash)
                .unwrap();
        let defer_span_id = crate::run_trace::defer_span_id(&schedule.identity.run_id, defer_hash);
        let defer_trace_id = crate::run_trace::trace_id(&schedule.identity.run_id);
        let defer_root_span_id = crate::run_trace::root_span_id(&schedule.identity.run_id);
        let deferred_data = serde_json::json!({
            "_inngest": {
                "fn_slug": schedule.function.slug,
                "parent_app_id": schedule.identity.app_id,
                "parent_defer_span": {
                    "tp": format!("00-{defer_trace_id}-{defer_span_id}-00"),
                    "dsid": defer_span_id,
                    "dstp": format!("00-{defer_trace_id}-{defer_root_span_id}-00")
                },
                "parent_fn_id": schedule.identity.function_id,
                "parent_fn_slug": schedule.function.slug,
                "parent_run_id": schedule.identity.run_id
            }
        });
        let deferred_sql_json = native_step_state::go_json::go_json(&deferred_data).unwrap();
        let deferred_delivery_json = format!(
            "{{\"id\":{},\"name\":\"inngest/deferred.schedule\",\"data\":{},\"ts\":1700000001000}}",
            serde_json::to_string(&deferred_external).unwrap(),
            deferred_sql_json,
        );
        let deferred_event = native_step_state::terminal::GeneratedEventV1 {
            generated_index: 1,
            external_id: deferred_external.clone(),
            internal_id: deferred_internal.clone(),
            publication_json: format!(
                "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{}}}",
                serde_json::to_string(&deferred_internal).unwrap(),
                deferred_delivery_json,
            ),
            delivery_event_json: deferred_delivery_json,
            sql_data_json: deferred_sql_json,
            sql_user_json: "null".into(),
        };
        let legacy_payload = TerminalPayload::new_with_deferred_events(
            &binding,
            TerminalInputV1 {
                status: TerminalStatus::Completed,
                finished_at_ms: 1_700_000_001_000,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Text("legacy mixed batch parent".into()),
                error_json: None,
                pinned_ids: vec![PinnedEventIdentityV1 {
                    external_id: "01HF7YATZ8000000000000001A".into(),
                    internal_id: "01HF7YATZ8000000000000001B".into(),
                }],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
            vec![deferred_event],
        )
        .unwrap();
        let terminal = TerminalPayloadView::from_bytes(
            legacy_payload.as_bytes(),
            legacy_payload.digest(),
            &binding,
        )
        .unwrap();

        let mut run = run_snapshot_for_test(&schedule);
        run.rowid = 3;
        run.original_row_json = serde_json::json!([
            run.run_id,
            run.run_started_at,
            run.function_id,
            run.function_version,
            run.trigger_type,
            run.event_id,
            run.batch_id,
            run.original_run_id,
            run.cron,
            run.workspace_id
        ])
        .to_string();
        let mut parent_event = parent_row_facts_for_test(&schedule);
        parent_event.rowid = 10_000;
        parent_event.original_row_json = serde_json::json!([
            parent_event.internal_id,
            parent_event.account_id,
            parent_event.workspace_id,
            parent_event.source,
            parent_event.source_id,
            parent_event.received_at,
            parent_event.event_id,
            parent_event.event_name,
            parent_event.event_data,
            parent_event.event_user,
            parent_event.event_v,
            parent_event.event_ts
        ])
        .to_string();
        let finish = FinishSnapshot {
            rowid: 3,
            run_id: run.run_id,
            status: terminal.status().as_str().to_owned(),
            completed_step_count: terminal.completed_step_count(),
            created_at: terminal.finished_at().to_owned(),
            output: terminal.finish_output().to_owned(),
        };
        let mut generated_rows = Vec::with_capacity(terminal.generated_count());
        for index in 0..terminal.generated_count() {
            let generated = terminal.generated_at(index as u16).unwrap().unwrap();
            let row = generated_row_facts_for_test(
                &generated,
                10_001 + i64::try_from(index).unwrap(),
                &parent_event.received_at,
                None,
            );
            generated_rows.push((generated, row));
        }

        sqlx::query(
            "INSERT INTO native_outbox
               (id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256)
             VALUES(3,?,?,?,?,?,?,?)",
        )
        .bind(&schedule.identity.account_id)
        .bind(&schedule.identity.env_id)
        .bind(format!("schedule:{}", schedule.identity.run_id))
        .bind("schedule_run")
        .bind(&source_payload)
        .bind(&prepared_payload)
        .bind(prepared.digest())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO function_runs
               (rowid,run_id,run_started_at,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
             VALUES(3,?,?,?,?,?,?,?,?)",
        )
        .bind(run.run_id.as_slice())
        .bind(&run.run_started_at)
        .bind(&run.function_id)
        .bind(run.function_version)
        .bind(&run.trigger_type)
        .bind(run.event_id.as_slice())
        .bind(run.batch_id.map(|id| id.to_vec()))
        .bind(&run.workspace_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
             VALUES(?,?,?,'completed')",
        )
        .bind(run.run_id.as_slice())
        .bind(&run.function_id)
        .bind(run.event_id.as_slice())
        .execute(pool)
        .await
        .unwrap();
        for row in std::iter::once(&parent_event).chain(generated_rows.iter().map(|(_, row)| row)) {
            sqlx::query(
                "INSERT INTO events
                   (rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_v,event_ts)
                 VALUES(?,?,?,?,?,?,?,?,?)",
            )
            .bind(row.rowid)
            .bind(row.internal_id.as_slice())
            .bind(&row.received_at)
            .bind(&row.event_id)
            .bind(&row.event_name)
            .bind(&row.event_data)
            .bind(&row.event_user)
            .bind(&row.event_v)
            .bind(&row.event_ts)
            .execute(pool)
            .await
            .unwrap();
        }
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
            .bind(run.run_id.as_slice())
            .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO function_finishes(rowid,run_id,status,output,completed_step_count,created_at)
             VALUES(3,?,?,?,?,?)",
        )
        .bind(run.run_id.as_slice())
        .bind(finish.status.as_str())
        .bind(&finish.output)
        .bind(finish.completed_step_count)
        .bind(&finish.created_at)
        .execute(pool)
        .await
        .unwrap();
        for (kind, role, rowid, target_id) in [
            ("source", "parent", Some(3), None),
            ("status", "parent", None, Some(run.run_id)),
            ("run", "parent", Some(run.rowid), Some(run.run_id)),
            (
                "event",
                "parent",
                Some(parent_event.rowid),
                Some(parent_event.internal_id),
            ),
            ("finish", "finish", Some(finish.rowid), Some(run.run_id)),
        ] {
            insert_terminal_link(pool, &run.run_id, kind, role, rowid, target_id).await;
        }
        for (index, (_, row)) in generated_rows.iter().enumerate() {
            insert_terminal_link(
                pool,
                &run.run_id,
                "event",
                &format!("generated:{index}"),
                Some(row.rowid),
                Some(row.internal_id),
            )
            .await;
        }

        let evidence = MatchEvidenceV1 {
            v: 1,
            terminal_sha256: terminal.digest().to_owned(),
            parent_run: run,
            parent_event: snapshot(&parent_event, None),
            finish,
            generated_events: generated_rows
                .iter()
                .map(|(generated, row)| snapshot(row, Some(generated)))
                .collect(),
            matches: Vec::new(),
        };
        LegacyParentForMixedBatch { terminal, evidence }
    }

    async fn seed_v32_held_fixture() -> (sqlx::SqlitePool, TerminalPayloadView, String) {
        let (pool, terminal) = seed_v31_reader_fixture(V31FixtureMutation::None).await;
        crate::migrations::migrate(&pool).await.unwrap();
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut evidence = read_compact_fixture_evidence(&evidence_bytes);
        let generated_index = 32;
        let generated = terminal.generated_at(generated_index).unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&generated.delivery_event_json).unwrap()["name"],
            "inngest/deferred.schedule"
        );
        let batch_id = Ulid::from_parts(1_700_000_002_000, 703).to_string();
        let function_id = "00000000-0000-0000-0000-000000000001".to_owned();
        let provenance = test_terminal_provenance(&terminal, &evidence, &generated);
        let member = InternalBatchMemberVersioned {
            event_json: Some(generated.delivery_event_json.clone()),
            provenance: Some(TerminalProvenanceWire::V2(provenance)),
        };
        let event_json = serde_json::to_string(&generated_event_map(&generated).unwrap()).unwrap();
        let internal_id = canonical_ulid(&generated.internal_id).unwrap();
        sqlx::query(
            "INSERT INTO native_batches(batch_id,function_id,batch_key,fire_at_ms,event_bytes)
             VALUES(?,?,'test-key',1700000002000,1)",
        )
        .bind(&batch_id)
        .bind(&function_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_batch_items(batch_id,seq,event_id,event_internal_id,event,source_provenance)
             VALUES(?,0,?,?,?,?)",
        )
        .bind(&batch_id)
        .bind(&generated.external_id)
        .bind(internal_id.as_slice())
        .bind(event_json)
        .bind(serde_json::to_string(&member).unwrap())
        .execute(&pool)
        .await
        .unwrap();
        evidence.matches.push(CompactMatchDecisionV2 {
            generated_index,
            function_id,
            app_id: Some("00000000-0000-0000-0000-000000000002".into()),
            function_version: Some(1),
            configuration_sha256: sha256(b"test configuration"),
            matching_trigger_indices: vec![0],
            disposition: CompactMatchDispositionV2::BatchHeld {
                batch_id: batch_id.clone(),
            },
        });
        save_v32_evidence(&pool, &terminal, &evidence).await;
        (pool, terminal, batch_id)
    }

    #[derive(Clone, Copy, Debug)]
    enum HeldDispositionFixture {
        Held,
        StartedAndHeld,
    }

    async fn seed_v32_two_member_held_batch_fixture(
        disposition: HeldDispositionFixture,
    ) -> (
        sqlx::SqlitePool,
        TerminalPayloadView,
        InternalScheduleBatchVersionedV4,
        [u8; 16],
        String,
    ) {
        let (pool, terminal) =
            seed_v31_reader_fixture_with_input_count(V31FixtureMutation::None, 129).await;
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut evidence = read_compact_fixture_evidence(&evidence_bytes);
        // The 258 lifecycle events precede this fixture's 20 deferred events.
        let generated_indices = [258_u16, 259_u16];
        let generated =
            generated_indices.map(|index| terminal.generated_at(index).unwrap().unwrap());
        let child_id = Ulid::from_parts(1_700_000_002_100, 710).to_string();
        let batch_id = Ulid::from_parts(1_700_000_002_100, 711).to_string();
        let parent =
            ScheduleSource::from_bytes(terminal.source().source_payload.as_bytes()).unwrap();
        let ScheduleSource::PublicV1(mut schedule) = parent else {
            panic!("fixture parent source is public V1")
        };
        schedule.identity.run_id = child_id.clone();
        let child_created_at_ms =
            i64::try_from(Ulid::from_string(&child_id).unwrap().timestamp_ms()).unwrap();
        let received_at_ms = generated
            .iter()
            .map(|event| generated_schedule_event(event).unwrap().ts)
            .fold(terminal.finished_at_ms() + 1, i64::max)
            .max(child_created_at_ms);
        schedule.received_at_ms = received_at_ms;
        schedule.scheduled_at_ms = received_at_ms;
        schedule.internal_event_id = generated[0].internal_id.clone();
        schedule.event = generated_schedule_event(&generated[0]).unwrap();
        schedule.batch = Some(ScheduleBatch {
            id: batch_id.clone(),
            events: vec![ScheduleBatchEvent {
                internal_event_id: generated[1].internal_id.clone(),
                event: generated_schedule_event(&generated[1]).unwrap(),
            }],
        });
        let source = InternalScheduleBatchVersionedV4 {
            v: 4,
            schedule,
            members: generated
                .iter()
                .map(|event| InternalBatchMemberVersioned {
                    event_json: Some(event.delivery_event_json.clone()),
                    provenance: Some(TerminalProvenanceWire::V2(test_terminal_provenance(
                        &terminal, &evidence, event,
                    ))),
                })
                .collect(),
        };
        let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let (run, _) =
            insert_v32_child_source(&pool, source_payload, received_at_ms, Some(&batch_id), 2, 2)
                .await;

        for (index, event) in generated.iter().enumerate() {
            let generated_index = generated_indices[index];
            let match_disposition = match disposition {
                HeldDispositionFixture::Held => CompactMatchDispositionV2::BatchHeld {
                    batch_id: batch_id.clone(),
                },
                HeldDispositionFixture::StartedAndHeld => {
                    CompactMatchDispositionV2::BatchStartedAndHeld {
                        held_batch_id: batch_id.clone(),
                        scheduled: None,
                    }
                }
            };
            evidence.matches.push(CompactMatchDecisionV2 {
                generated_index,
                function_id: run.function_id.clone(),
                app_id: Some(source.schedule.identity.app_id.clone()),
                function_version: Some(source.schedule.function.version),
                configuration_sha256: sha256(b"test configuration"),
                matching_trigger_indices: vec![0],
                disposition: match_disposition,
            });
            let member = InternalBatchMemberVersioned {
                event_json: Some(event.delivery_event_json.clone()),
                provenance: Some(TerminalProvenanceWire::V2(test_terminal_provenance(
                    &terminal, &evidence, event,
                ))),
            };
            let event_json = serde_json::to_string(&generated_event_map(event).unwrap()).unwrap();
            let internal_id = canonical_ulid(&event.internal_id).unwrap();
            if index == 0 {
                sqlx::query(
                    "INSERT INTO native_batches(batch_id,function_id,batch_key,fire_at_ms,event_bytes)
                     VALUES(?,?,'test-key',1700000002100,2)",
                )
                .bind(&batch_id)
                .bind(&run.function_id)
                .execute(&pool)
                .await
                .unwrap();
            }
            sqlx::query(
                "INSERT INTO native_batch_items(batch_id,seq,event_id,event_internal_id,event,source_provenance)
                 VALUES(?,?,?,?,?,?)",
            )
            .bind(&batch_id)
            .bind(index as i64)
            .bind(&event.external_id)
            .bind(internal_id.as_slice())
            .bind(event_json)
            .bind(serde_json::to_string(&member).unwrap())
            .execute(&pool)
            .await
            .unwrap();
        }
        save_v32_evidence(&pool, &terminal, &evidence).await;
        // `batch::fire_due` removes both tables before writing the V4 source.
        sqlx::query("DELETE FROM native_batch_items WHERE batch_id=?")
            .bind(&batch_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_batches WHERE batch_id=?")
            .bind(&batch_id)
            .execute(&pool)
            .await
            .unwrap();
        (pool, terminal, source, run.run_id, batch_id)
    }

    fn compact_deferred_event_for_nested_test(
        source: &InternalScheduleBatchVersionedV4,
        finished_at_ms: i64,
        index: usize,
    ) -> CompactDeferredEventV2 {
        let parent_run_id = &source.schedule.identity.run_id;
        let deferred_hash = format!("nested-ancestry-{index}");
        let external_id = crate::run_trace::defer_event_id(parent_run_id, &deferred_hash).unwrap();
        let internal_id =
            crate::run_trace::defer_internal_event_id(parent_run_id, &deferred_hash).unwrap();
        let defer_span_id = crate::run_trace::defer_span_id(parent_run_id, &deferred_hash);
        let defer_trace_id = crate::run_trace::trace_id(parent_run_id);
        let defer_root_span_id = crate::run_trace::root_span_id(parent_run_id);
        let data = json!({
            "_inngest": {
                "fn_slug": source.schedule.function.slug,
                "parent_app_id": source.schedule.identity.app_id,
                "parent_defer_span": {
                    "tp": format!("00-{defer_trace_id}-{defer_span_id}-00"),
                    "dsid": defer_span_id,
                    "dstp": format!("00-{defer_trace_id}-{defer_root_span_id}-00")
                },
                "parent_fn_id": source.schedule.identity.function_id,
                "parent_fn_slug": source.schedule.function.slug,
                "parent_run_id": parent_run_id
            },
            "defer_index": index
        });
        let sql_data_json = native_step_state::go_json::go_json(&data).unwrap();
        let delivery_event_json = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{finished_at_ms}}}",
            serde_json::to_string(&external_id).unwrap(),
            serde_json::to_string("inngest/deferred.schedule").unwrap(),
            sql_data_json,
        );
        let publication_json = format!(
            "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{delivery_event_json}}}",
            serde_json::to_string(&internal_id).unwrap(),
        );
        CompactDeferredEventV2 {
            external_id,
            internal_id,
            publication_json,
            delivery_event_json,
            sql_data_json,
            sql_user_json: "null".into(),
        }
    }

    async fn seal_v32_batch_terminal_for_nested_test(
        pool: &sqlx::SqlitePool,
        source: &InternalScheduleBatchVersionedV4,
        outbox_id: i64,
    ) -> (TerminalPayloadView, CompactMatchEvidenceV2, RunSnapshot) {
        seal_v32_batch_terminal_for_nested_test_with_deferred_count(pool, source, outbox_id, 0)
            .await
    }

    async fn seal_v32_batch_terminal_for_nested_test_with_deferred_count(
        pool: &sqlx::SqlitePool,
        source: &InternalScheduleBatchVersionedV4,
        outbox_id: i64,
        deferred_count: usize,
    ) -> (TerminalPayloadView, CompactMatchEvidenceV2, RunSnapshot) {
        let source_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=?")
                .bind(outbox_id)
                .fetch_one(pool)
                .await
                .unwrap();
        let versioned_source =
            VersionedScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let batch_id = source.schedule.batch.as_ref().unwrap().id.clone();
        let run = child_run_snapshot_for_test(
            &versioned_source,
            outbox_id,
            Some(&batch_id),
            source.schedule.received_at_ms,
        );
        let (prepared_payload, prepared_sha256): (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
                .bind(outbox_id)
                .fetch_one(pool)
                .await
                .unwrap();
        let witness =
            PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
                .unwrap();
        let facts = SourceFacts {
            authority: SourceAuthority::Schedule { outbox_id },
            run_id: run.run_id,
            source_sha256: sha256(source_payload.as_bytes()),
            source_payload,
            schedule_sha256: witness.digest().to_owned(),
        };
        let finished_at_ms = source.schedule.received_at_ms + 1_000;
        let mut input_events = vec![
            ProjectionEventV1::from_json(&serde_json::to_string(&source.schedule.event).unwrap())
                .unwrap(),
        ];
        if let Some(batch) = &source.schedule.batch {
            input_events.extend(batch.events.iter().map(|event| {
                ProjectionEventV1::from_json(&serde_json::to_string(&event.event).unwrap()).unwrap()
            }));
        }
        let mut lifecycle = Vec::with_capacity(input_events.len() * 2);
        for (input_index, input_event) in input_events.iter().enumerate() {
            let has_invoke_correlation = input_event
                .data
                .as_ref()
                .and_then(|data| data.get("_inngest"))
                .and_then(|inngest| inngest.get("correlation_id"))
                .and_then(Value::as_str)
                .is_some();
            // The primary input gets lifecycle events unconditionally. Batch
            // secondaries need invoke correlation, which deferred inputs lack.
            if input_index > 0 && !has_invoke_correlation {
                continue;
            }
            let index = input_index as u128;
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: input_index as u16,
                kind: CompactLifecycleKindV2::Finished,
                external_id: Ulid::from_parts(finished_at_ms as u64, 30_000 + index).to_string(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 31_000 + index * 2)
                    .to_string(),
            });
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: input_index as u16,
                kind: CompactLifecycleKindV2::Failed,
                external_id: source.schedule.identity.run_id.clone(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 31_001 + index * 2)
                    .to_string(),
            });
        }
        let deferred_events = (0..deferred_count)
            .map(|index| compact_deferred_event_for_nested_test(source, finished_at_ms, index))
            .collect();
        let projection = CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Failed,
            finished_at_ms,
            function_slug: source.schedule.function.slug.clone(),
            parent_run_id: source.schedule.identity.run_id.clone(),
            input_events,
            output: TerminalOutputV1::Text("sealed V4 parent fixture".into()),
            error_json: None,
            lifecycle,
            deferred_events,
        })
        .unwrap();
        let terminal = compact_terminal_view_for_test(
            facts,
            witness.metadata().get("id").unwrap(),
            projection,
            finished_at_ms,
        );
        let parent_event_id = canonical_ulid(&source.schedule.internal_event_id).unwrap();
        let parent_event_rowid: i64 =
            sqlx::query_scalar("SELECT rowid FROM events WHERE internal_id=?")
                .bind(parent_event_id.as_slice())
                .fetch_one(pool)
                .await
                .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let parent_event = read_event_row_facts(&mut connection, parent_event_rowid)
            .await
            .unwrap();
        drop(connection);
        let finish = FinishSnapshot {
            rowid: outbox_id,
            run_id: run.run_id,
            status: terminal.status().as_str().to_owned(),
            completed_step_count: terminal.completed_step_count(),
            created_at: terminal.finished_at().to_owned(),
            output: terminal.finish_output().to_owned(),
        };
        sqlx::query("UPDATE native_run_status SET status='failed' WHERE run_id=?")
            .bind(run.run_id.as_slice())
            .execute(pool)
            .await
            .unwrap();
        let mut generated_rows = Vec::with_capacity(terminal.generated_count());
        let mut next_generated_rowid: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(rowid),0)+1 FROM events")
                .fetch_one(pool)
                .await
                .unwrap();
        for index in 0..terminal.generated_count() {
            let event = terminal.generated_at(index as u16).unwrap().unwrap();
            let row = generated_row_facts_for_test(
                &event,
                next_generated_rowid,
                &parent_event.received_at,
                None,
            );
            next_generated_rowid = next_generated_rowid.checked_add(1).unwrap();
            sqlx::query(
                "INSERT INTO events
                   (rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_v,event_ts)
                 VALUES(?,?,?,?,?,?,?,?,?)",
            )
            .bind(row.rowid)
            .bind(row.internal_id.as_slice())
            .bind(&row.received_at)
            .bind(&row.event_id)
            .bind(&row.event_name)
            .bind(&row.event_data)
            .bind(&row.event_user)
            .bind(&row.event_v)
            .bind(&row.event_ts)
            .execute(pool)
            .await
            .unwrap();
            generated_rows.push(row);
        }
        let receipt_rowid: i64 = sqlx::query_scalar(
            "INSERT INTO native_finalizations(run_id,payload) VALUES(?,?) RETURNING rowid",
        )
        .bind(run.run_id.as_slice())
        .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO function_finishes(rowid,run_id,status,output,completed_step_count,created_at)
             VALUES(?,?,?,?,?,?)",
        )
        .bind(finish.rowid)
        .bind(run.run_id.as_slice())
        .bind(&finish.status)
        .bind(&finish.output)
        .bind(finish.completed_step_count)
        .bind(&finish.created_at)
        .execute(pool)
        .await
        .unwrap();
        for (kind, role, rowid, target_id) in [
            ("source", "parent", Some(receipt_rowid), None),
            ("status", "parent", None, Some(run.run_id)),
            ("run", "parent", Some(run.rowid), Some(run.run_id)),
            (
                "event",
                "parent",
                Some(parent_event.rowid),
                Some(parent_event.internal_id),
            ),
            ("finish", "finish", Some(finish.rowid), Some(run.run_id)),
        ] {
            insert_terminal_link(pool, &run.run_id, kind, role, rowid, target_id).await;
        }
        for (index, row) in generated_rows.iter().enumerate() {
            insert_terminal_link(
                pool,
                &run.run_id,
                "event",
                &format!("generated:{index}"),
                Some(row.rowid),
                Some(row.internal_id),
            )
            .await;
        }
        let mut evidence = CompactMatchEvidenceV2::from_terminal_rows(
            &terminal,
            &run,
            &parent_event,
            &finish,
            generated_rows,
            Vec::new(),
        )
        .unwrap();
        evidence.terminal_sha256 = terminal.digest().to_owned();
        let evidence_bytes = evidence.bounded_bytes().unwrap();
        sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
            .bind(run.run_id.as_slice())
            .bind(String::from_utf8(evidence_bytes).unwrap())
            .execute(pool)
            .await
            .unwrap();
        (terminal, evidence, run)
    }

    async fn direct_v4_batch_terminal_for_test(
        pool: &sqlx::SqlitePool,
        source: &InternalScheduleBatchVersionedV4,
        outbox_id: i64,
    ) -> TerminalPayloadView {
        let source_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=?")
                .bind(outbox_id)
                .fetch_one(pool)
                .await
                .unwrap();
        let versioned_source =
            VersionedScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let (prepared_payload, prepared_sha256): (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
                .bind(outbox_id)
                .fetch_one(pool)
                .await
                .unwrap();
        let witness =
            PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
                .unwrap();
        let facts = SourceFacts {
            authority: SourceAuthority::Schedule { outbox_id },
            run_id: canonical_ulid(&versioned_source.identity().run_id).unwrap(),
            source_sha256: sha256(source_payload.as_bytes()),
            source_payload,
            schedule_sha256: witness.digest().to_owned(),
        };
        let finished_at_ms = source.schedule.received_at_ms + 1_000;
        let mut input_events = vec![
            ProjectionEventV1::from_json(&serde_json::to_string(&source.schedule.event).unwrap())
                .unwrap(),
        ];
        if let Some(batch) = &source.schedule.batch {
            input_events.extend(batch.events.iter().map(|event| {
                ProjectionEventV1::from_json(&serde_json::to_string(&event.event).unwrap()).unwrap()
            }));
        }
        let mut lifecycle = Vec::with_capacity(input_events.len() * 2);
        for (input_index, input_event) in input_events.iter().enumerate() {
            let has_invoke_correlation = input_event
                .data
                .as_ref()
                .and_then(|data| data.get("_inngest"))
                .and_then(|inngest| inngest.get("correlation_id"))
                .and_then(Value::as_str)
                .is_some();
            if input_index > 0 && !has_invoke_correlation {
                continue;
            }
            let index = input_index as u128;
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: input_index as u16,
                kind: CompactLifecycleKindV2::Finished,
                external_id: Ulid::from_parts(finished_at_ms as u64, 30_000 + index).to_string(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 31_000 + index * 2)
                    .to_string(),
            });
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: input_index as u16,
                kind: CompactLifecycleKindV2::Failed,
                external_id: source.schedule.identity.run_id.clone(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 31_001 + index * 2)
                    .to_string(),
            });
        }
        let projection = CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Failed,
            finished_at_ms,
            function_slug: source.schedule.function.slug.clone(),
            parent_run_id: source.schedule.identity.run_id.clone(),
            input_events,
            output: TerminalOutputV1::RawJson("null".into()),
            error_json: None,
            lifecycle,
            deferred_events: Vec::new(),
        })
        .unwrap();
        compact_terminal_view_for_test(
            facts,
            witness.metadata().get("id").unwrap(),
            projection,
            finished_at_ms,
        )
    }

    #[tokio::test]
    async fn direct_v4_batch_projection_replays_and_rejects_tampered_ancestor() {
        let (pool, parent_terminal, source, run_id, _) =
            seed_v32_two_member_held_batch_fixture(HeldDispositionFixture::Held).await;
        let terminal = direct_v4_batch_terminal_for_test(&pool, &source, 2).await;
        assert_eq!(terminal.version(), 2);
        assert_eq!(terminal.source().run_id, run_id);
        assert_eq!(source.members.len(), 2);
        assert!(source.members.iter().all(|member| matches!(
            member.provenance.as_ref(),
            Some(TerminalProvenanceWire::V2(_))
        )));

        set_v32_parent_direct_owner(&pool, &parent_terminal).await;
        set_v32_run_owner(&pool, &source.schedule.identity.run_id, "direct").await;
        let original_evidence: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(parent_terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut tampered = read_compact_fixture_evidence(&original_evidence);
        tampered.generated_events[258].rowid += 1_000;
        save_v32_evidence(&pool, &parent_terminal, &tampered).await;
        assert!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &pool, &terminal, None,
            )
            .await
            .is_err(),
            "direct V4 prewrite must reject a tampered V2 ancestor"
        );
        let child_receipts: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(child_receipts, 0, "failed ancestry must leave no receipt");
        let restored = read_compact_fixture_evidence(&original_evidence);
        save_v32_evidence(&pool, &parent_terminal, &restored).await;

        let mut connection = pool.acquire().await.unwrap();
        let retained = crate::operation_store::retained_source_versioned_for_test_in(
            &mut connection,
            terminal.source(),
        )
        .await
        .expect("the restored V2 ancestors should bind the exact V4 source");
        assert_eq!(retained.facts, *terminal.source());
        assert!(retained.internal.is_some());
        assert_eq!(
            retained.witness.metadata().get("id").map(String::as_str),
            Some(terminal.metadata_identifier()),
        );
        drop(connection);

        let witness_before: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        crate::operation_store::terminal_store::project_direct_v2_for_test(&pool, &terminal, None)
            .await
            .expect("a valid two-member V4 source should project through the direct owner");
        crate::operation_store::terminal_store::project_direct_v2_for_test(&pool, &terminal, None)
            .await
            .expect("the exact V4 direct receipt should replay");
        let witness_after: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(witness_after.as_bytes(), witness_before.as_bytes());
        let receipt: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(receipt.as_bytes(), terminal.as_bytes());
    }

    #[tokio::test]
    async fn inactive_versioned_v2_child_expands_sealed_v4_parent_siblings_and_rejects_tampered_ancestor()
     {
        let (pool, base_terminal, v4_source, v4_run_id, _) =
            seed_v32_two_member_held_batch_fixture(HeldDispositionFixture::Held).await;
        let (v4_terminal, mut v4_evidence, v4_run) =
            seal_v32_batch_terminal_for_nested_test(&pool, &v4_source, 2).await;
        assert_eq!(v4_run.run_id, v4_run_id);
        set_v32_parent_direct_owner(&pool, &base_terminal).await;
        set_v32_run_owner(&pool, &crate::intake::ulid_string(&v4_run_id), "direct").await;
        assert_eq!(
            v4_terminal.generated_count(),
            2,
            "only the primary deferred input emits the finished and failed lifecycle refs",
        );
        assert_eq!(
            v4_terminal.source().source_payload,
            v4_source
                .to_bytes()
                .map(String::from_utf8)
                .unwrap()
                .unwrap()
        );

        let child_run_id = Ulid::from_parts(1_700_000_003_000, 900).to_string();
        let child_source =
            internal_child_source_for_test(&v4_terminal, &v4_evidence, 0, &child_run_id);
        let child_payload = String::from_utf8(child_source.to_bytes().unwrap()).unwrap();
        let (child_run, child_outbox) = insert_v32_child_source(
            &pool,
            child_payload.clone(),
            child_source.received_at_ms,
            None,
            3,
            3,
        )
        .await;
        set_v32_run_owner(&pool, &child_run_id, "direct").await;
        install_v32_child_links(
            &pool,
            &v4_terminal,
            0,
            &child_run.function_id,
            &child_run,
            &child_outbox,
        )
        .await;
        let generated = v4_terminal.generated_at(0).unwrap().unwrap();
        let child_source_sha256 = sha256(child_payload.as_bytes());
        let created_at_ms = child_source.received_at_ms;
        v4_evidence.matches.push(CompactMatchDecisionV2 {
            generated_index: 0,
            function_id: child_run.function_id.clone(),
            app_id: Some(child_source.identity.app_id.clone()),
            function_version: Some(child_source.function.version),
            configuration_sha256: sha256(b"test configuration"),
            matching_trigger_indices: vec![0],
            disposition: CompactMatchDispositionV2::Scheduled {
                scheduled: Box::new(CompactScheduledRunV2 {
                    reservation: Some(CompactReservationV2 {
                        account_id: child_source.identity.account_id.clone(),
                        workspace_id: child_source.identity.env_id.clone(),
                        function_id: child_run.function_id.clone(),
                        event_id: generated.external_id,
                        run_id: child_run.run_id,
                        created_at_ms,
                        expires_at_ms: created_at_ms + 86_400_000,
                    }),
                    run: CompactRunRefV2::from_snapshot(&child_run),
                    internal_event_id: child_run.event_id,
                    outbox: CompactOutboxRefV2 {
                        id: child_outbox.id,
                        account_id: child_outbox.account_id.clone(),
                        workspace_id: child_outbox.workspace_id.clone(),
                        dedupe_key: child_outbox.dedupe_key.clone(),
                        kind: child_outbox.kind.clone(),
                        payload_sha256: child_source_sha256.clone(),
                    },
                    source_sha256: child_source_sha256,
                }),
            },
        });
        let evidence_bytes = v4_evidence.bounded_bytes().unwrap();
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(String::from_utf8(evidence_bytes).unwrap())
            .bind(v4_terminal.source().run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let ancestry = crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
            &mut connection,
            &child_payload,
            child_outbox.id,
            3,
        )
        .await
        .expect("the sealed V4 ancestor and both ordered V2 members should replay");
        assert_eq!(ancestry.len(), 3);
        assert_eq!(
            ancestry[0].parent_run_id,
            crate::intake::ulid_string(&v4_terminal.source().run_id)
        );
        assert_eq!(
            ancestry[1].parent_run_id,
            crate::intake::ulid_string(&base_terminal.source().run_id)
        );
        assert_eq!(ancestry[1].parent_run_id, ancestry[2].parent_run_id);
        assert_eq!(ancestry[1].member_index, 0);
        assert_eq!(ancestry[2].member_index, 1);
        assert!(ancestry.iter().all(|edge| edge.provenance_version == 2));
        assert_eq!(ancestry[1].generated_index, 258);
        assert_eq!(ancestry[2].generated_index, 259);
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                &mut connection,
                &child_payload,
                child_outbox.id,
                2,
            )
            .await
            .is_err(),
            "the eight-edge budget is global across siblings, not reset per branch"
        );
        drop(connection);

        let base_evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(base_terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut tampered_base_evidence = read_compact_fixture_evidence(&base_evidence_bytes);
        tampered_base_evidence.generated_events[258].rowid += 1_000;
        let tampered_evidence_bytes = tampered_base_evidence.bounded_bytes().unwrap();
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(String::from_utf8(tampered_evidence_bytes).unwrap())
            .bind(base_terminal.source().run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                &mut connection,
                &child_payload,
                child_outbox.id,
                3,
            )
            .await
            .is_err(),
            "tampering with evidence beyond the sealed V4 parent must invalidate expansion"
        );
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum RegisteredDueBatchMode {
        V2Only,
        V2PublicV2,
        V1V2,
    }

    async fn seed_registered_due_versioned_batch(
        mode: RegisteredDueBatchMode,
    ) -> (
        sqlx::SqlitePool,
        TerminalPayloadView,
        String,
        i64,
        Vec<u16>,
        Option<(String, String, String)>,
    ) {
        const OPENED_AT_MS: i64 = 1_700_000_000_000;
        const FIRE_AT_MS: i64 = 1_700_000_002_000;
        let (pool, terminal) =
            seed_v31_reader_fixture_with_input_count(V31FixtureMutation::None, 129).await;
        let parent =
            ScheduleSource::from_bytes(terminal.source().source_payload.as_bytes()).unwrap();
        let function_id = parent.identity().function_id.clone();
        let app_id = parent.identity().app_id.clone();
        let v1_parent = if mode == RegisteredDueBatchMode::V1V2 {
            Some(seed_legacy_parent_for_mixed_batch(&pool).await)
        } else {
            None
        };
        if let Some(v1_parent) = &v1_parent {
            let v1_source =
                ScheduleSource::from_bytes(v1_parent.terminal.source().source_payload.as_bytes())
                    .unwrap();
            assert_eq!(v1_source.identity().function_id, function_id);
            assert_eq!(v1_source.identity().app_id, app_id);
        }
        let config = json!({
            "fv": 1,
            "name": "registered-batch-child",
            "slug": "registered-batch-child",
            "steps": [{
                "id": "step",
                "name": "step",
                "uri": "http://localhost:3000/serve",
                "retries": 1
            }],
            "batchEvents": {"maxSize": 5, "timeout": "1s"}
        });
        sqlx::query(
            "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url,method)
             VALUES(?, 'registered-batch-app', 'ts', '1.0.0', 'ready', 'fixture',
                    'http://localhost', 'serve')
             ON CONFLICT(id) DO UPDATE SET method=excluded.method, archived_at=NULL",
        )
        .bind(&app_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES(?, ?, 'registered-batch-child', 'registered-batch-child', ?)
             ON CONFLICT(id) DO UPDATE SET app_id=excluded.app_id, config=excluded.config,
                                           archived_at=NULL",
        )
        .bind(&function_id)
        .bind(&app_id)
        .bind(config.to_string())
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let registration = crate::intake::current_schedule(&mut connection, &function_id)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(connection);
        let batch_config = registration.batch.as_ref().unwrap();
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut evidence = read_compact_fixture_evidence(&evidence_bytes);
        let generated_indices: Vec<u16> = if mode == RegisteredDueBatchMode::V2PublicV2 {
            vec![258, 259]
        } else {
            vec![258]
        };
        let generated = generated_indices
            .iter()
            .map(|index| terminal.generated_at(*index).unwrap().unwrap())
            .collect::<Vec<_>>();
        let mut batch_id = None;
        let mut connection = pool.acquire().await.unwrap();
        for (position, event) in generated.iter().enumerate() {
            let member = InternalBatchMemberVersioned {
                event_json: Some(event.delivery_event_json.clone()),
                provenance: Some(TerminalProvenanceWire::V2(test_terminal_provenance(
                    &terminal, &evidence, event,
                ))),
            };
            let event_map = generated_event_map(event).unwrap();
            let internal_id = canonical_ulid(&event.internal_id).unwrap();
            let appended = crate::batch::append_with_member_versioned(
                &mut connection,
                &function_id,
                batch_config,
                &event_map,
                &internal_id,
                OPENED_AT_MS,
                Some(&member),
            )
            .await
            .unwrap();
            let crate::batch::AppendedWithMember::Held {
                batch_id: appended_id,
            } = appended
            else {
                panic!("the registered due fixture should leave its batch open")
            };
            if let Some(expected) = &batch_id {
                assert_eq!(expected, &appended_id);
            } else {
                batch_id = Some(appended_id.clone());
            }
            evidence.matches.push(CompactMatchDecisionV2 {
                generated_index: event.generated_index,
                function_id: function_id.clone(),
                app_id: Some(app_id.clone()),
                function_version: Some(registration.function_version as u32),
                configuration_sha256: sha256(config.to_string().as_bytes()),
                matching_trigger_indices: vec![0],
                disposition: CompactMatchDispositionV2::BatchHeld {
                    batch_id: appended_id,
                },
            });

            if mode == RegisteredDueBatchMode::V2PublicV2 && position == 0 {
                let public_internal_id = Ulid::from_parts(OPENED_AT_MS as u64, 790).to_bytes();
                let public_event = json!({
                    "id": "registered-public-batch-member",
                    "name": "svc/public-batch-member",
                    "data": {"kind": "public"},
                    "user": {},
                    "ts": OPENED_AT_MS - 1,
                });
                let appended = crate::batch::append_with_member_versioned(
                    &mut connection,
                    &function_id,
                    batch_config,
                    &public_event,
                    &public_internal_id,
                    OPENED_AT_MS,
                    None,
                )
                .await
                .unwrap();
                let crate::batch::AppendedWithMember::Held {
                    batch_id: appended_id,
                } = appended
                else {
                    panic!("the public event should join the generated batch")
                };
                assert_eq!(batch_id.as_deref(), Some(appended_id.as_str()));
            }
        }

        let v1_parent = if let Some(mut v1_parent) = v1_parent {
            let v1_generated = v1_parent.terminal.generated_at(1).unwrap().unwrap();
            let v1_member = InternalBatchMemberVersioned {
                event_json: Some(v1_generated.delivery_event_json.clone()),
                provenance: Some(TerminalProvenanceWire::V1(
                    native_step_state::terminal::TerminalProvenanceV1 {
                        v: 1,
                        parent_run_id: crate::intake::ulid_string(
                            &v1_parent.terminal.source().run_id,
                        ),
                        parent_outbox_id: 3,
                        parent_source_sha256: v1_parent.terminal.source().source_sha256.clone(),
                        parent_schedule_sha256: v1_parent.terminal.source().schedule_sha256.clone(),
                        terminal_sha256: v1_parent.terminal.digest().to_owned(),
                        status: v1_parent.terminal.status(),
                        generated_index: u8::try_from(v1_generated.generated_index).unwrap(),
                        event_rowid: v1_parent.evidence.generated_events
                            [usize::from(v1_generated.generated_index)]
                        .rowid,
                        external_event_id: v1_generated.external_id.clone(),
                        internal_event_id: v1_generated.internal_id.clone(),
                    },
                )),
            };
            let event_map = generated_event_map(&v1_generated).unwrap();
            let internal_id = canonical_ulid(&v1_generated.internal_id).unwrap();
            let appended = crate::batch::append_with_member_versioned(
                &mut connection,
                &function_id,
                batch_config,
                &event_map,
                &internal_id,
                OPENED_AT_MS,
                Some(&v1_member),
            )
            .await
            .unwrap();
            let crate::batch::AppendedWithMember::Held {
                batch_id: appended_id,
            } = appended
            else {
                panic!("the V1 sibling should join the registered due batch")
            };
            assert_eq!(batch_id.as_deref(), Some(appended_id.as_str()));
            v1_parent.evidence.matches.push(MatchDecision {
                generated_index: u8::try_from(v1_generated.generated_index).unwrap(),
                function_id: function_id.clone(),
                app_id: Some(app_id.clone()),
                function_version: Some(registration.function_version as u32),
                configuration_sha256: sha256(config.to_string().as_bytes()),
                matching_trigger_indices: vec![0],
                disposition: MatchDisposition::BatchHeld {
                    batch_id: appended_id,
                },
            });
            let evidence = String::from_utf8(v1_parent.evidence.bounded_bytes().unwrap()).unwrap();
            sqlx::query("UPDATE native_finalizations SET match_evidence=? WHERE run_id=?")
                .bind(evidence)
                .bind(v1_parent.terminal.source().run_id.as_slice())
                .execute(&mut *connection)
                .await
                .unwrap();
            Some((
                crate::intake::ulid_string(&v1_parent.terminal.source().run_id),
                v1_generated.external_id.clone(),
                v1_generated.internal_id.clone(),
            ))
        } else {
            None
        };
        drop(connection);
        let batch_id = batch_id.unwrap();
        save_v32_evidence(&pool, &terminal, &evidence).await;
        let due_at: i64 =
            sqlx::query_scalar("SELECT fire_at_ms FROM native_batches WHERE batch_id=?")
                .bind(&batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(due_at <= FIRE_AT_MS);
        (
            pool,
            terminal,
            batch_id,
            FIRE_AT_MS,
            generated_indices,
            v1_parent,
        )
    }

    async fn replace_v32_child_source_payload(
        pool: &sqlx::SqlitePool,
        payload: &str,
        prepared_at_ms: i64,
    ) {
        let source = ScheduleSource::from_bytes_versioned(payload.as_bytes()).unwrap();
        let prepared =
            native_step_state::schedule::prepare_source_versioned(&source, prepared_at_ms).unwrap();
        sqlx::query("DROP TRIGGER IF EXISTS native_outbox_source_immutable")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER IF EXISTS native_terminal_source_update")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER IF EXISTS native_outbox_prepared_immutable")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_outbox SET payload=?,prepared_payload=?,prepared_sha256=? WHERE id=2",
        )
        .bind(payload)
        .bind(std::str::from_utf8(prepared.as_bytes()).unwrap())
        .bind(prepared.digest())
        .execute(pool)
        .await
        .unwrap();
    }

    async fn insert_terminal_link(
        pool: &sqlx::SqlitePool,
        run_id: &[u8; 16],
        kind: &str,
        role: &str,
        rowid: Option<i64>,
        target_id: Option<[u8; 16]>,
    ) {
        sqlx::query(
            "INSERT INTO native_terminal_links(receipt_run_id,kind,role,target_rowid,target_id)
             VALUES(?,?,?,?,?)",
        )
        .bind(run_id.as_slice())
        .bind(kind)
        .bind(role)
        .bind(rowid)
        .bind(target_id.map(|id| id.to_vec()))
        .execute(pool)
        .await
        .unwrap();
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
    fn compact_v2_builder_rejects_terminal_finish_mismatches_on_both_finish_paths() {
        let (_payload, view) = terminal("done");
        let event = view.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let parent_event = parent_event_row();

        for field in [
            "parent_run_id",
            "finish_run_id",
            "status",
            "created_at",
            "completed_step_count",
            "output",
        ] {
            let mut parent_run = run_snapshot();
            let mut finish = finish_snapshot_for_terminal(&view);
            match field {
                "parent_run_id" => parent_run.run_id = [9; 16],
                "finish_run_id" => finish.run_id = [9; 16],
                "status" => finish.status = "Failed".into(),
                "created_at" => finish.created_at.push('x'),
                "completed_step_count" => finish.completed_step_count += 1,
                "output" => finish.output.push(' '),
                _ => unreachable!(),
            }

            let mut builder = CompactMatchEvidenceV2Builder::new(
                &view,
                &parent_run,
                &EventRowFactsV2::from_snapshot(&snapshot(&parent_event, None)),
                &finish,
            )
            .unwrap();
            builder.push_generated(&row).unwrap();
            assert_eq!(
                builder.finish(),
                Err(CompactEvidenceError::Invalid),
                "finish rejects mismatched {field}"
            );

            let mut builder = CompactMatchEvidenceV2Builder::new(
                &view,
                &parent_run,
                &EventRowFactsV2::from_snapshot(&snapshot(&parent_event, None)),
                &finish,
            )
            .unwrap();
            builder.push_generated(&row).unwrap();
            assert_eq!(
                builder.finish_bounded(),
                Err(CompactEvidenceError::Invalid),
                "finish_bounded rejects mismatched {field}"
            );
        }
    }

    #[test]
    fn compact_terminal_builder_rejects_same_index_row_from_another_terminal() {
        let (_payload, bound_view) = terminal("bound output");
        let (_other_payload, other_view) = terminal("other output");
        assert_eq!(bound_view.generated_count(), other_view.generated_count());

        let bound_event = bound_view.generated_at(0).unwrap().unwrap();
        let other_event = other_view.generated_at(0).unwrap().unwrap();
        assert_eq!(bound_event.generated_index, other_event.generated_index);
        assert_ne!(
            bound_event.delivery_event_json,
            other_event.delivery_event_json
        );
        let other_row = event_row(&other_event, 4);
        let parent_run = run_snapshot();
        let parent_event = EventRowFactsV2::from_snapshot(&snapshot(&parent_event_row(), None));
        let finish = finish_snapshot_for_terminal(&bound_view);

        let mut builder =
            CompactMatchEvidenceV2Builder::new(&bound_view, &parent_run, &parent_event, &finish)
                .unwrap();
        assert_eq!(
            builder.push_generated(&other_row),
            Err(CompactEvidenceError::Invalid),
            "the builder pairs the row with its own bound terminal event"
        );
        assert_eq!(
            builder.finish(),
            Err(CompactEvidenceError::Invalid),
            "finish cannot accept a foreign same-index row"
        );

        let mut builder =
            CompactMatchEvidenceV2Builder::new(&bound_view, &parent_run, &parent_event, &finish)
                .unwrap();
        assert_eq!(
            builder.push_generated(&other_row),
            Err(CompactEvidenceError::Invalid),
            "the builder does not accept a caller-supplied foreign event view"
        );
        assert_eq!(
            builder.finish_bounded(),
            Err(CompactEvidenceError::Invalid),
            "finish_bounded cannot accept a foreign same-index row"
        );
    }

    #[test]
    fn compact_v2_builder_requires_exact_generated_coverage() {
        let (_, source, metadata_identifier, _, projection) =
            v31_source_fixture(V31FixtureMutation::None, 1);
        let view = compact_terminal_view_for_test(
            source,
            &metadata_identifier,
            projection,
            1_700_000_001_000,
        );
        assert!(view.generated_count() > 1);

        let parent_run = run_snapshot();
        let parent_event = EventRowFactsV2::from_snapshot(&snapshot(&parent_event_row(), None));
        let finish = finish_snapshot_for_terminal(&view);

        let builder =
            CompactMatchEvidenceV2Builder::new(&view, &parent_run, &parent_event, &finish).unwrap();
        assert_eq!(
            builder.finish(),
            Err(CompactEvidenceError::Invalid),
            "an empty builder cannot finish a nonempty terminal"
        );

        let first = view.generated_at(0).unwrap().unwrap();
        let mut prefix =
            CompactMatchEvidenceV2Builder::new(&view, &parent_run, &parent_event, &finish).unwrap();
        prefix.push_generated(&event_row(&first, 4)).unwrap();
        assert_eq!(
            prefix.finish_bounded(),
            Err(CompactEvidenceError::Invalid),
            "a prefix builder cannot finish a nonempty terminal"
        );

        let fill = || {
            let mut builder =
                CompactMatchEvidenceV2Builder::new(&view, &parent_run, &parent_event, &finish)
                    .unwrap();
            for index in 0..view.generated_count() {
                let generated_index = u16::try_from(index).unwrap();
                let event = view.generated_at(generated_index).unwrap().unwrap();
                let rowid = i64::try_from(index).unwrap() + 4;
                builder.push_generated(&event_row(&event, rowid)).unwrap();
            }
            builder
        };

        let complete = fill().finish().unwrap();
        assert_eq!(complete.generated_events.len(), view.generated_count());
        let complete_bytes = fill().finish_bounded().unwrap();
        let decoded = CompactMatchEvidenceV2::from_bounded_bytes(&complete_bytes).unwrap();
        assert_eq!(decoded.generated_events.len(), view.generated_count());

        let last_index = u16::try_from(view.generated_count() - 1).unwrap();
        let last_event = view.generated_at(last_index).unwrap().unwrap();
        let mut complete = fill();
        assert_eq!(
            complete.push_generated(&event_row(
                &last_event,
                i64::try_from(view.generated_count()).unwrap() + 4,
            )),
            Err(CompactEvidenceError::Invalid),
            "a complete builder cannot accept an event past the exact count"
        );
    }

    #[test]
    fn compact_v2_builder_accepts_zero_generated_coverage() {
        let (_payload, view) = terminal_without_generated_events();
        assert_eq!(view.generated_count(), 0);

        let mut parent_run = run_snapshot();
        parent_run.run_id = view.source().run_id;
        let parent_event = EventRowFactsV2::from_snapshot(&snapshot(&parent_event_row(), None));
        let finish = finish_snapshot_for_terminal(&view);
        let evidence =
            CompactMatchEvidenceV2Builder::new(&view, &parent_run, &parent_event, &finish)
                .unwrap()
                .finish()
                .unwrap();
        assert!(evidence.generated_events.is_empty());

        let bytes = CompactMatchEvidenceV2Builder::new(&view, &parent_run, &parent_event, &finish)
            .unwrap()
            .finish_bounded()
            .unwrap();
        let decoded = CompactMatchEvidenceV2::from_bounded_bytes(&bytes).unwrap();
        assert!(decoded.generated_events.is_empty());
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
    fn v2_decision_builder_preserves_all_dispositions_at_index_256() {
        let run = || RunSnapshot {
            rowid: 5,
            run_id: [5; 16],
            run_started_at: "2023-11-14T22:13:22.000Z".into(),
            function_id: "function".into(),
            function_version: 1,
            trigger_type: "event".into(),
            event_id: [6; 16],
            batch_id: None,
            original_run_id: None,
            cron: None,
            workspace_id: "workspace".into(),
            original_row_json: "{}".into(),
        };
        let reservation = || Reservation {
            account_id: "account".into(),
            workspace_id: "workspace".into(),
            function_id: "function".into(),
            event_id: "event".into(),
            run_id: [5; 16],
            created_at_ms: 100,
            expires_at_ms: 200,
        };
        let outbox = || Outbox {
            id: 8,
            account_id: "account".into(),
            workspace_id: "workspace".into(),
            dedupe_key: "schedule:child".into(),
            kind: "schedule_run".into(),
            payload: "{}".into(),
        };
        let batch_receipt = || BatchScheduleReceipt {
            batch_id: "01HF7YATZ8000000000000001C".into(),
            run_association: Box::new(run()),
            internal_event_id: [6; 16],
            outbox: outbox(),
            source_payload: "{}".into(),
            source_sha256: sha256(b"{}"),
        };
        let common = |disposition: &MatchDisposition| {
            CompactMatchDecisionV2::from_disposition(
                256,
                "function",
                Some("app"),
                Some(1),
                &sha256(b"configuration"),
                &[0],
                disposition,
            )
            .unwrap()
        };

        let skipped = common(&MatchDisposition::Skipped {
            reason: "unsupported_connect".into(),
        });
        assert_eq!(skipped.generated_index, 256);
        assert!(matches!(
            skipped.disposition,
            CompactMatchDispositionV2::Skipped { .. }
        ));

        let deduplicated = common(&MatchDisposition::Deduplicated {
            reservation: reservation(),
        });
        assert_eq!(deduplicated.generated_index, 256);
        assert!(matches!(
            deduplicated.disposition,
            CompactMatchDispositionV2::Deduplicated { .. }
        ));

        let scheduled = common(&MatchDisposition::Scheduled {
            reservation: reservation(),
            run_association: Box::new(run()),
            internal_event_id: [6; 16],
            outbox: outbox(),
            source_payload: "{}".into(),
            source_sha256: sha256(b"{}"),
        });
        assert_eq!(scheduled.generated_index, 256);
        assert!(matches!(
            scheduled.disposition,
            CompactMatchDispositionV2::Scheduled { .. }
        ));

        let held = common(&MatchDisposition::BatchHeld {
            batch_id: "01HF7YATZ8000000000000001C".into(),
        });
        assert_eq!(held.generated_index, 256);
        assert!(matches!(
            held.disposition,
            CompactMatchDispositionV2::BatchHeld { .. }
        ));

        let batch_scheduled = common(&MatchDisposition::BatchScheduled {
            scheduled: Box::new(batch_receipt()),
        });
        assert_eq!(batch_scheduled.generated_index, 256);
        assert!(matches!(
            batch_scheduled.disposition,
            CompactMatchDispositionV2::BatchScheduled { .. }
        ));

        let started_and_held = common(&MatchDisposition::BatchStartedAndHeld {
            held_batch_id: "01HF7YATZ8000000000000001D".into(),
            scheduled: Some(Box::new(batch_receipt())),
        });
        assert_eq!(started_and_held.generated_index, 256);
        assert!(matches!(
            started_and_held.disposition,
            CompactMatchDispositionV2::BatchStartedAndHeld { .. }
        ));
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
    fn compact_decisions_keep_the_supported_skip_reasons_and_batch_primary_contract() {
        let (_, terminal) = terminal("done");
        let event = terminal.generated_at(0).unwrap().unwrap();
        let row = event_row(&event, 4);
        let generated = GeneratedEventCommitmentV2::from_payload_event(0, &event, &row).unwrap();
        let child = RunSnapshot {
            rowid: 5,
            run_id: [5; 16],
            run_started_at: "2023-11-14T22:13:22.000Z".into(),
            function_id: "function".into(),
            function_version: 1,
            trigger_type: "event".into(),
            event_id: [6; 16],
            batch_id: Some([7; 16]),
            original_run_id: None,
            cron: None,
            workspace_id: "workspace".into(),
            original_row_json: "{}".into(),
        };
        let source_sha256 = sha256(b"batch source");
        let batch_receipt = CompactBatchScheduleV2 {
            batch_id: "01HF7YATZ8000000000000001C".into(),
            scheduled: CompactScheduledRunV2 {
                reservation: None,
                run: CompactRunRefV2::from_snapshot(&child),
                internal_event_id: child.event_id,
                outbox: CompactOutboxRefV2 {
                    id: 8,
                    account_id: "account".into(),
                    workspace_id: "workspace".into(),
                    dedupe_key: "schedule:child".into(),
                    kind: "schedule_run".into(),
                    payload_sha256: source_sha256.clone(),
                },
                source_sha256,
            },
        };
        let decision = |disposition| CompactMatchDecisionV2 {
            generated_index: 0,
            function_id: "function".into(),
            app_id: Some("app".into()),
            function_version: Some(1),
            configuration_sha256: "a".repeat(64),
            matching_trigger_indices: vec![0],
            disposition,
        };

        decision(CompactMatchDispositionV2::BatchScheduled {
            scheduled: Box::new(batch_receipt.clone()),
        })
        .validate(std::slice::from_ref(&generated))
        .expect("a batch receipt may have a different primary event");
        decision(CompactMatchDispositionV2::BatchStartedAndHeld {
            held_batch_id: "01HF7YATZ8000000000000001D".into(),
            scheduled: Some(Box::new(batch_receipt)),
        })
        .validate(std::slice::from_ref(&generated))
        .expect("an overflow receipt belongs to the older scheduled batch");

        let unsupported_skip = decision(CompactMatchDispositionV2::Skipped {
            reason: "not_a_current_skip_reason".into(),
        });
        assert_eq!(
            unsupported_skip.validate(std::slice::from_ref(&generated)),
            Err(CompactEvidenceError::Invalid)
        );
        for reason in SUPPORTED_SKIP_REASONS {
            let mut skipped = decision(CompactMatchDispositionV2::Skipped {
                reason: (*reason).into(),
            });
            if matches!(*reason, "invalid_configuration" | "no_matching_trigger") {
                skipped.matching_trigger_indices.clear();
            }
            skipped
                .validate(std::slice::from_ref(&generated))
                .unwrap_or_else(|_| panic!("producer skip reason {reason} must remain valid"));
        }
        for reason in ["invalid_configuration", "no_matching_trigger"] {
            let mut skipped = decision(CompactMatchDispositionV2::Skipped {
                reason: reason.into(),
            });
            skipped.matching_trigger_indices.clear();
            skipped
                .validate(std::slice::from_ref(&generated))
                .unwrap_or_else(|_| {
                    panic!("producer skip reason {reason} can have no trigger indices")
                });

            skipped.matching_trigger_indices.push(0);
            assert_eq!(
                skipped.validate(std::slice::from_ref(&generated)),
                Err(CompactEvidenceError::Invalid),
                "producer skip reason {reason} must have no trigger indices"
            );
        }
        for reason in ["invalid_function_version", "unsupported_trigger"] {
            decision(CompactMatchDispositionV2::Skipped {
                reason: reason.into(),
            })
            .validate(std::slice::from_ref(&generated))
            .unwrap_or_else(|_| panic!("producer skip reason {reason} can retain trigger indices"));
        }
        let mut invalid_empty_triggers = decision(CompactMatchDispositionV2::Skipped {
            reason: "invalid_app".into(),
        });
        invalid_empty_triggers.matching_trigger_indices.clear();
        assert_eq!(
            invalid_empty_triggers.validate(std::slice::from_ref(&generated)),
            Err(CompactEvidenceError::Invalid),
            "a selected trigger must be retained for later skipped outcomes"
        );

        let ordinary_scheduled = decision(CompactMatchDispositionV2::Scheduled {
            scheduled: Box::new(CompactScheduledRunV2 {
                reservation: None,
                run: CompactRunRefV2::from_snapshot(&child),
                internal_event_id: child.event_id,
                outbox: CompactOutboxRefV2 {
                    id: 9,
                    account_id: "account".into(),
                    workspace_id: "workspace".into(),
                    dedupe_key: "schedule:child".into(),
                    kind: "schedule_run".into(),
                    payload_sha256: "b".repeat(64),
                },
                source_sha256: "b".repeat(64),
            }),
        });
        assert_eq!(
            ordinary_scheduled.validate(std::slice::from_ref(&generated)),
            Err(CompactEvidenceError::Invalid),
            "single-event scheduled children still require their exact generated event"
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
            function_id: "x".repeat(MAX_COMPACT_MATCH_EVIDENCE_BYTES + 1),
            app_id: None,
            function_version: None,
            configuration_sha256: "a".repeat(64),
            matching_trigger_indices: vec![],
            disposition: CompactMatchDispositionV2::Skipped {
                reason: "no_matching_trigger".into(),
            },
        });
        assert_eq!(
            evidence.bounded_bytes(),
            Err(CompactEvidenceError::Oversize)
        );

        let mut builder = CompactMatchEvidenceV2Builder::new(
            &view,
            &run_snapshot(),
            &parent_event,
            &FinishSnapshot {
                output: payload.payload().finish_output.clone(),
                ..finish_snapshot()
            },
        )
        .unwrap();
        let decision = CompactMatchDecisionV2::from_disposition(
            0,
            &"x".repeat(MAX_COMPACT_MATCH_EVIDENCE_BYTES + 1),
            None,
            None,
            &"a".repeat(64),
            &[],
            &MatchDisposition::Skipped {
                reason: "no_matching_trigger".into(),
            },
        )
        .unwrap();
        builder
            .next_pending_event()
            .unwrap()
            .unwrap()
            .commit(&row, vec![decision])
            .unwrap();
        assert_eq!(
            builder.finish_bounded(),
            Err(CompactEvidenceError::Oversize),
            "V2 event-major construction uses the same bounded encoder"
        );
    }

    async fn snapshot_terminal_upgrade_rows(pool: &sqlx::SqlitePool) -> Vec<(String, Vec<String>)> {
        let tables = [
            ("native_outbox", "id"),
            ("function_runs", "rowid"),
            ("native_run_status", "run_id"),
            ("events", "rowid"),
            ("function_finishes", "rowid"),
            ("native_finalizations", "rowid"),
            ("native_terminal_links", "receipt_run_id,kind,role"),
            ("native_terminal_anchors", "run_id"),
            ("native_terminal_evidence_v2", "run_id"),
        ];
        let mut snapshots = Vec::with_capacity(tables.len());
        for (table, order) in tables {
            let columns: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
                    .bind(table)
                    .fetch_all(pool)
                    .await
                    .unwrap();
            let quoted = columns
                .iter()
                .map(|column| format!("quote(\"{}\")", column.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(",");
            let query = format!("SELECT json_array({quoted}) FROM \"{table}\" ORDER BY {order}");
            let rows = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(query))
                .fetch_all(pool)
                .await
                .unwrap();
            snapshots.push((table.to_owned(), rows));
        }
        snapshots
    }

    async fn snapshot_sqlite_schema(pool: &sqlx::SqlitePool) -> Vec<(String, String, String)> {
        sqlx::query_as(
            "SELECT type,name,sql FROM sqlite_master
             WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY type,name",
        )
        .fetch_all(pool)
        .await
        .unwrap()
    }

    async fn snapshot_migration_ledgers(
        pool: &sqlx::SqlitePool,
    ) -> (Vec<(i64, i64, i64, Option<String>)>, Vec<(i64, String)>) {
        let goose = sqlx::query_as(
            "SELECT id,version_id,is_applied,tstamp FROM goose_db_version ORDER BY id",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        let native =
            sqlx::query_as("SELECT version,applied_at FROM native_schema_version ORDER BY version")
                .fetch_all(pool)
                .await
                .unwrap();
        (goose, native)
    }

    #[tokio::test]
    async fn registered_v32_upgrade_preserves_populated_v31_receipts_and_backup() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("v31.sqlite");
        let backup_path = directory.path().join("v31-before-upgrade.sqlite");
        let restored_path = directory.path().join("restored-v31.sqlite");
        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&database_path)
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options.clone())
            .await
            .unwrap();
        crate::migrations::initialize_v31_schema_for_test(&pool).await;

        let compact_terminal =
            seed_v31_reader_fixture_on_pool(&pool, V31FixtureMutation::None, 1, None).await;
        let legacy = seed_legacy_parent_for_mixed_batch(&pool).await;
        let legacy_evidence = String::from_utf8(legacy.evidence.bounded_bytes().unwrap()).unwrap();
        sqlx::query("UPDATE native_finalizations SET match_evidence=? WHERE run_id=?")
            .bind(&legacy_evidence)
            .bind(legacy.terminal.source().run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();

        let compact_evidence_before: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(compact_terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let compact_evidence = read_compact_fixture_evidence(&compact_evidence_before);
        assert!(compact_evidence.matches.is_empty());
        let stored_legacy_evidence: String =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=?")
                .bind(legacy.terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            stored_legacy_evidence.as_bytes(),
            legacy_evidence.as_bytes()
        );
        let rows_before = snapshot_terminal_upgrade_rows(&pool).await;
        let schema_before = snapshot_sqlite_schema(&pool).await;
        let (goose_before, native_before) = snapshot_migration_ledgers(&pool).await;
        assert_eq!(native_before.len(), 31);
        assert_eq!(native_before.last().map(|row| row.0), Some(31));
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM native_terminal_evidence_v2_invalid",
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            0,
            "V31-valid V2 no-match sidecars must pass before upgrade"
        );

        // The connection is closed before taking the pre-upgrade file copy.
        pool.close().await;
        std::fs::copy(&database_path, &backup_path).unwrap();

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE TRIGGER r008_test_reject_v32_record
             BEFORE INSERT ON native_schema_version WHEN NEW.version=32
             BEGIN SELECT RAISE(ABORT,'injected V32 ledger rejection'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
        let schema_with_failure = snapshot_sqlite_schema(&pool).await;
        let failed_migration_rows = snapshot_terminal_upgrade_rows(&pool).await;
        let failed_migration_ledgers = snapshot_migration_ledgers(&pool).await;

        let error = crate::migrations::migrate(&pool)
            .await
            .expect_err("the ledger trigger must reject V32 after its SQL has executed");
        assert!(
            error.contains("could not record native SQLite migration 32"),
            "unexpected migration failure: {error}"
        );
        assert_eq!(snapshot_sqlite_schema(&pool).await, schema_with_failure);
        assert_eq!(
            snapshot_terminal_upgrade_rows(&pool).await,
            failed_migration_rows
        );
        assert_eq!(
            snapshot_migration_ledgers(&pool).await,
            failed_migration_ledgers
        );
        assert_eq!(
            failed_migration_rows, rows_before,
            "a late V32 failure must preserve V1 evidence and V31 sidecars"
        );
        assert_eq!(
            failed_migration_ledgers,
            (goose_before.clone(), native_before.clone())
        );
        sqlx::query("DROP TRIGGER r008_test_reject_v32_record")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(snapshot_sqlite_schema(&pool).await, schema_before);

        crate::migrations::migrate(&pool).await.unwrap();
        let schema_after_upgrade = snapshot_sqlite_schema(&pool).await;
        let v31_insert_trigger = schema_before
            .iter()
            .find(|(kind, name, _)| {
                kind == "trigger" && name == "native_terminal_evidence_v2_insert"
            })
            .map(|(_, _, sql)| sql)
            .expect("V31 insert trigger is present before upgrade");
        let v32_insert_trigger = schema_after_upgrade
            .iter()
            .find(|(kind, name, _)| {
                kind == "trigger" && name == "native_terminal_evidence_v2_insert"
            })
            .map(|(_, _, sql)| sql)
            .expect("V32 insert trigger is present after upgrade");
        assert_ne!(v32_insert_trigger, v31_insert_trigger);
        assert!(
            v32_insert_trigger.contains("registration_stats"),
            "registered V32 SQL must replace the V31 insert trigger with the registration-aware decision CTE"
        );
        let (goose_after, native_after) = snapshot_migration_ledgers(&pool).await;
        assert_eq!(goose_after, goose_before);
        assert_eq!(native_after.len(), 32);
        assert_eq!(native_after.last().map(|row| row.0), Some(32));
        assert_eq!(snapshot_terminal_upgrade_rows(&pool).await, rows_before);

        let compact_evidence_after: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(compact_terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            compact_evidence_after.as_bytes(),
            compact_evidence_before.as_bytes(),
            "V32 must leave the V31 no-match sidecar bytes untouched"
        );
        let legacy_evidence_after: String =
            sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id=?")
                .bind(legacy.terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            legacy_evidence_after.as_bytes(),
            legacy_evidence.as_bytes(),
            "V32 must leave the V1 evidence bytes untouched"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_terminal_v2_matches")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0,
            "an empty V31 decision set remains empty"
        );

        let mut old_validator = pool.begin().await.unwrap();
        let old_version_error = crate::migrations::validate_schema(
            &mut old_validator,
            crate::migrations::latest_goose_version(),
            Some(31),
        )
        .await
        .expect_err("the V31 schema validator must refuse the upgraded V32 schema");
        old_validator.rollback().await.unwrap();
        assert!(
            old_version_error.contains("does not match its migration version"),
            "unexpected V31 refusal: {old_version_error}"
        );

        crate::migrations::migrate(&pool)
            .await
            .expect("registered V32 migration is idempotent");
        assert_eq!(snapshot_terminal_upgrade_rows(&pool).await, rows_before);
        pool.close().await;

        let reopened = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(&database_path)
                    .create_if_missing(false),
            )
            .await
            .unwrap();
        assert_eq!(snapshot_terminal_upgrade_rows(&reopened).await, rows_before);
        let reopened_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
                .fetch_all(&reopened)
                .await
                .unwrap();
        assert_eq!(reopened_versions, (1..=32).collect::<Vec<_>>());
        reopened.close().await;

        // Restore the stopped-service pre-upgrade backup to another path and
        // verify it still opens as the original V31 store.
        std::fs::copy(&backup_path, &restored_path).unwrap();
        let restored = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(&restored_path)
                    .create_if_missing(false),
            )
            .await
            .unwrap();
        let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_one(&restored)
            .await
            .unwrap();
        assert_eq!(integrity, "ok");
        assert_eq!(snapshot_terminal_upgrade_rows(&restored).await, rows_before);
        let restored_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
                .fetch_all(&restored)
                .await
                .unwrap();
        assert_eq!(restored_versions, (1..=31).collect::<Vec<_>>());
        let mut restored_validator = restored.begin().await.unwrap();
        crate::migrations::validate_schema(
            &mut restored_validator,
            crate::migrations::latest_goose_version(),
            Some(31),
        )
        .await
        .expect("the backup must retain a valid V31 schema");
        restored_validator.rollback().await.unwrap();
        restored.close().await;
    }

    #[tokio::test]
    async fn v31_reader_streams_a_real_52_event_receipt_and_ignores_unlinked_rows() {
        let (pool, terminal) = seed_v31_reader_fixture(V31FixtureMutation::None).await;
        assert_eq!(terminal.generated_count(), 52);
        let mut connection = pool.acquire().await.unwrap();
        verify_v31_no_match_receipt_in(&mut connection, &terminal)
            .await
            .unwrap();
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(rows, 54, "one parent, 52 generated, and one unlinked row");
    }

    #[tokio::test]
    async fn v31_reader_rejects_row_payload_id_parent_and_witness_tampering() {
        for (mutation, label) in [
            (V31FixtureMutation::EventRowData, "generated event row data"),
            (V31FixtureMutation::ParentEventData, "parent event row data"),
            (
                V31FixtureMutation::PayloadInternalId,
                "payload internal ID against the linked row",
            ),
            (
                V31FixtureMutation::RunBatchId,
                "function_runs batch ID against the retained source",
            ),
            (
                V31FixtureMutation::RunOriginalRunId,
                "function_runs original run ID against the retained source",
            ),
            (
                V31FixtureMutation::PreparedWitness,
                "retained prepared witness",
            ),
        ] {
            let (pool, terminal) = seed_v31_reader_fixture(mutation).await;
            let mut connection = pool.acquire().await.unwrap();
            assert!(
                verify_v31_no_match_receipt_in(&mut connection, &terminal)
                    .await
                    .is_err(),
                "V31 replay must fail closed on {label} tampering"
            );
        }
    }

    #[tokio::test]
    async fn v32_reader_replays_high_index_internal_child_without_rematching() {
        let (pool, terminal, child_run_id) = seed_v32_internal_child_fixture().await;
        assert_eq!(terminal.generated_count(), 278);
        let mut connection = pool.acquire().await.unwrap();
        verify_v32_receipt_in(&mut connection, &terminal)
            .await
            .expect("a durable internal child receipt must replay");
        let status: String =
            sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=?")
                .bind(child_run_id.as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(status, "queued");
    }

    #[tokio::test]
    async fn inactive_versioned_lookup_replays_single_v2_child_at_index_256() {
        let (pool, terminal, child_run_id) = seed_v32_internal_child_fixture().await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        load_v32_single_internal_child(&pool, &child_run_id)
            .await
            .unwrap();

        let item = direct_item_from_outbox(&pool, 2).await;
        set_v32_run_owner(&pool, &item.identifier.run_id, "direct").await;
        let persisted_witness_bytes: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        let loaded = crate::direct_worker::lookup_source_versioned(&pool, &item)
            .await
            .expect("the retained direct lookup should read V2 generated index 256");
        assert_eq!(loaded.source.run_id(), item.identifier.run_id);
        assert_eq!(
            loaded.witness.as_bytes(),
            persisted_witness_bytes.as_bytes()
        );
        let exact_source_bytes: String =
            sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(loaded.outbox_id, 2);
        assert_eq!(
            loaded.source_bytes.as_slice(),
            exact_source_bytes.as_bytes()
        );
        assert_eq!(
            loaded.witness.source_digest(),
            sha256(exact_source_bytes.as_bytes())
        );
        assert_eq!(
            loaded.witness.identity().run_id,
            loaded.source.identity().run_id
        );
        assert_eq!(
            loaded.witness.identity().function_id,
            loaded.source.identity().function_id
        );
        assert_eq!(
            loaded.witness.identity().account_id,
            loaded.source.identity().account_id
        );
        assert_eq!(
            loaded.witness.identity().env_id,
            loaded.source.identity().env_id
        );
        assert_eq!(
            loaded.witness.identity().app_id,
            loaded.source.identity().app_id
        );
        assert_eq!(
            loaded.trace_carrier,
            item.metadata["user-otel-ctx"].as_str().unwrap()
        );
        assert_direct_lookup_rejects_event_identity_tampering(&pool, &item).await;

        let retried_start = retry_start_item(&item, &loaded.source.function().step_id);
        let retried = crate::direct_worker::lookup_source_versioned(&pool, &retried_start)
            .await
            .expect("a retried start item retains its authenticated event identity");
        assert_eq!(
            retried.witness.as_bytes(),
            persisted_witness_bytes.as_bytes()
        );

        let continuation = continuation_item(&item);
        let continued = crate::direct_worker::lookup_source_versioned(&pool, &continuation)
            .await
            .expect("a continuation item retains its authenticated event identity");
        assert_eq!(
            continued.witness.as_bytes(),
            persisted_witness_bytes.as_bytes()
        );

        set_v32_run_owner(&pool, &item.identifier.run_id, "legacy").await;
        assert!(
            crate::direct_worker::lookup_source_versioned(&pool, &item)
                .await
                .is_err(),
            "a legacy-owned run must not be read by the direct lookup"
        );
        set_v32_run_owner(&pool, &item.identifier.run_id, "direct").await;
        sqlx::query("DROP TRIGGER IF EXISTS native_schedule_owner_insert")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload)
             SELECT 99,account_id,workspace_id,'schedule:duplicate-direct-source','schedule_run',payload
             FROM native_outbox WHERE id=2",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            crate::direct_worker::lookup_source_versioned(&pool, &item)
                .await
                .is_err(),
            "a second retained source for the run must fail the unique-source lookup"
        );
    }

    #[tokio::test]
    async fn inactive_direct_versioned_lookup_rejects_v2_source_index_and_witness_tampering() {
        let (pool, terminal, _) = seed_v32_internal_child_fixture().await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        let item = direct_item_from_outbox(&pool, 2).await;
        set_v32_run_owner(&pool, &item.identifier.run_id, "direct").await;
        let (witness_bytes, witness_sha256): (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        let loaded = crate::direct_worker::lookup_source_versioned(&pool, &item)
            .await
            .expect("untampered V2 index 256 source and witness should load");
        assert_eq!(loaded.witness.as_bytes(), witness_bytes.as_bytes());
        sqlx::query("DROP TRIGGER IF EXISTS native_outbox_prepared_immutable")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET prepared_sha256=? WHERE id=2")
            .bind("0".repeat(64))
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            crate::direct_worker::lookup_source_versioned(&pool, &item)
                .await
                .is_err(),
            "the exact stored witness SHA must be checked"
        );
        sqlx::query("UPDATE native_outbox SET prepared_sha256=? WHERE id=2")
            .bind(&witness_sha256)
            .execute(&pool)
            .await
            .unwrap();

        let payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=2")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(payload.contains("\"generated_index\":256"));
        let changed_payload =
            payload.replacen("\"generated_index\":256", "\"generated_index\":257", 1);
        sqlx::query("DROP TRIGGER IF EXISTS native_outbox_source_immutable")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER IF EXISTS native_terminal_source_update")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_outbox SET payload=? WHERE id=2")
            .bind(&changed_payload)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            crate::direct_worker::lookup_source_versioned(&pool, &item)
                .await
                .is_err(),
            "tampering the retained generated index must be rejected"
        );
    }

    #[tokio::test]
    async fn inactive_direct_versioned_lookup_rejects_rebound_v2_source_with_wrong_generated_index()
    {
        let (pool, terminal, _) = seed_v32_internal_child_fixture().await;
        assert_eq!(terminal.generated_count(), 278);
        set_v32_parent_direct_owner(&pool, &terminal).await;
        let original_item = direct_item_from_outbox(&pool, 2).await;
        set_v32_run_owner(&pool, &original_item.identifier.run_id, "direct").await;
        let payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=2")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(payload.contains("\"generated_index\":256"));

        // A newly prepared witness for the unchanged canonical source remains a valid control.
        let source = ScheduleSource::from_bytes_versioned(payload.as_bytes()).unwrap();
        assert_eq!(source.to_bytes().unwrap().as_slice(), payload.as_bytes());
        replace_v32_child_source_payload(&pool, &payload, 1_700_000_002_120).await;
        let control_item = direct_item_from_outbox(&pool, 2).await;
        let (control_witness_bytes, control_witness_sha256): (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        let control_witness = PreparedScheduleV1::from_bytes_versioned(
            control_witness_bytes.as_bytes(),
            &control_witness_sha256,
        )
        .unwrap();
        assert_eq!(control_witness.source_digest(), sha256(payload.as_bytes()));
        let loaded_control = crate::direct_worker::lookup_source_versioned(&pool, &control_item)
            .await
            .expect("a canonical source with a valid rebound witness should load");
        assert_eq!(
            loaded_control.witness.as_bytes(),
            control_witness_bytes.as_bytes()
        );

        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence = read_compact_fixture_evidence(&evidence_bytes);
        assert!(257 < terminal.generated_count());
        let changed_source = internal_child_source_for_test(
            &terminal,
            &evidence,
            257,
            &control_item.identifier.run_id,
        );
        let changed_payload = String::from_utf8(changed_source.to_bytes().unwrap()).unwrap();
        assert!(changed_payload.contains("\"generated_index\":257"));
        let changed_source = ScheduleSource::from_bytes_versioned(changed_payload.as_bytes())
            .expect("the changed source must be a valid versioned source");
        assert_eq!(
            changed_source.to_bytes().unwrap().as_slice(),
            changed_payload.as_bytes(),
            "the changed source must retain its canonical encoding"
        );
        replace_v32_child_source_payload(&pool, &changed_payload, 1_700_000_002_120).await;

        let (witness_bytes, witness_sha256): (String, String) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        let witness =
            PreparedScheduleV1::from_bytes_versioned(witness_bytes.as_bytes(), &witness_sha256)
                .expect("the rebound witness bytes and digest must validate");
        assert_eq!(witness.source_digest(), sha256(changed_payload.as_bytes()));
        assert_eq!(witness.run_id(), changed_source.run_id());

        let changed_item = direct_item_from_outbox(&pool, 2).await;
        assert_eq!(
            changed_item.identifier.run_id,
            control_item.identifier.run_id
        );
        assert_eq!(
            changed_item.identifier.function_id,
            control_item.identifier.function_id
        );
        let error = crate::direct_worker::lookup_source_versioned(&pool, &changed_item)
            .await
            .err()
            .expect("a fully rebound wrong generated index must fail physical evidence checks");
        assert_eq!(error.message, "internal schedule source failed validation");
    }

    #[tokio::test]
    async fn inactive_versioned_outbox_preparation_v2_index_256_retries_stored_bytes() {
        const CLAIM_TIME_MS: i64 = 1_900_000_000_000;
        let (pool, terminal, _) = seed_v32_internal_child_fixture().await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        let payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=2")
            .fetch_one(&pool)
            .await
            .unwrap();
        let source: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(source["v"], 2);
        assert_eq!(source["provenance"]["generated_index"], 256);

        sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload=NULL,prepared_sha256=NULL WHERE id=2",
        )
        .execute(&pool)
        .await
        .unwrap();
        let claim = crate::schedule_store::claim_next(&pool, CLAIM_TIME_MS)
            .await
            .unwrap()
            .expect("versioned child should be claimable");
        assert_eq!(claim.id, 2);
        let mut first_clock = FixedVersionedClock::new([
            claim.deadline_ms - 3,
            claim.deadline_ms - 2,
            claim.deadline_ms - 1,
        ]);
        let first = match crate::schedule_dispatch::prepare_claim_versioned(
            &pool,
            claim.clone(),
            &mut first_clock,
        )
        .await
        .unwrap()
        {
            crate::schedule_dispatch::VersionedPrepareResult::Ready(ready) => ready,
            _ => panic!("expected a persisted versioned witness"),
        };
        assert!(first.inserted());
        let stored_bytes: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(first.witness().as_bytes(), stored_bytes.as_bytes());

        let retry_claim = crate::schedule_store::claim_next(&pool, claim.deadline_ms)
            .await
            .unwrap()
            .expect("expired prepared claim should be reclaimable");
        assert_eq!(retry_claim.id, 2);
        let mut retry_clock = FixedVersionedClock::new([retry_claim.deadline_ms - 1]);
        let retry = match crate::schedule_dispatch::prepare_claim_versioned(
            &pool,
            retry_claim,
            &mut retry_clock,
        )
        .await
        .unwrap()
        {
            crate::schedule_dispatch::VersionedPrepareResult::Ready(ready) => ready,
            _ => panic!("stored witness should remain ready on retry"),
        };
        assert!(!retry.inserted());
        assert_eq!(retry.witness().as_bytes(), stored_bytes.as_bytes());
        assert_eq!(retry.witness().source_digest(), sha256(payload.as_bytes()));
    }

    #[tokio::test]
    async fn inactive_versioned_state_queue_gap_replays_v2_index_256() {
        let valkey = DisposableValkey::start().await;

        let (v2_pool, v2_terminal, _) = seed_v32_internal_child_fixture().await;
        set_v32_parent_direct_owner(&v2_pool, &v2_terminal).await;
        replay_versioned_state_queue_gap(
            &v2_pool,
            &valkey,
            2,
            &format!("rust-gap-v2-{}", uuid::Uuid::new_v4()),
            2,
        )
        .await;
    }

    #[tokio::test]
    async fn inactive_versioned_outbox_expiry_after_proof_loses_claim_and_retries_witness() {
        const CLAIM_TIME_MS: i64 = 1_900_000_000_000;
        let (pool, terminal, child_run_id) = seed_v32_internal_child_fixture().await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload=NULL,prepared_sha256=NULL WHERE id=2",
        )
        .execute(&pool)
        .await
        .unwrap();
        let claim = crate::schedule_store::claim_next(&pool, CLAIM_TIME_MS)
            .await
            .unwrap()
            .expect("versioned child should be claimable");
        assert_eq!(claim.id, 2);

        // The first sample timestamps the candidate, the second persists it
        // while the claim is live, and the fresh post-proof sample is expired.
        let mut clock = ExpiringProofClock::new(
            pool.clone(),
            [
                claim.deadline_ms - 3,
                claim.deadline_ms - 2,
                claim.deadline_ms + 1,
            ],
        );
        assert!(matches!(
            crate::schedule_dispatch::prepare_claim_versioned(&pool, claim.clone(), &mut clock)
                .await
                .unwrap(),
            crate::schedule_dispatch::VersionedPrepareResult::LostClaim
        ));
        assert_eq!(
            clock.sampled,
            [
                claim.deadline_ms - 3,
                claim.deadline_ms - 2,
                claim.deadline_ms + 1,
            ],
            "the final CAS must use a fresh sample after proof with the stored witness unchanged"
        );

        let stored: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        let witness_before_final_cas = clock
            .witness_before_final_cas
            .expect("the final sample should observe the durable witness after proof");
        assert_eq!(stored, witness_before_final_cas);
        let stored_payload = stored.0.expect("the live claim persisted its witness");
        let stored_sha256 = stored.1.expect("the persisted witness has a digest");
        assert_eq!(stored_sha256, sha256(stored_payload.as_bytes()));

        let (outcome, completed_at, recovery_halt): (
            Option<String>,
            Option<String>,
            Option<String>,
        ) = sqlx::query_as(
            "SELECT outcome,completed_at,recovery_halt FROM native_outbox WHERE id=2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((outcome, completed_at, recovery_halt), (None, None, None));
        let status: String =
            sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id=?")
                .bind(child_run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "queued", "preparation must not dispatch the child");

        let retry_claim = crate::schedule_store::claim_next(&pool, claim.deadline_ms)
            .await
            .unwrap()
            .expect("expired prepared claim should be reclaimable by its owner");
        assert_eq!(retry_claim.id, 2);
        assert_eq!(retry_claim.attempts, claim.attempts + 1);
        let mut retry_clock = FixedVersionedClock::new([retry_claim.deadline_ms - 1]);
        let retry = match crate::schedule_dispatch::prepare_claim_versioned(
            &pool,
            retry_claim,
            &mut retry_clock,
        )
        .await
        .unwrap()
        {
            crate::schedule_dispatch::VersionedPrepareResult::Ready(ready) => ready,
            _ => panic!("the valid retry should return its stored witness"),
        };
        assert!(!retry.inserted());
        assert_eq!(retry.witness().as_bytes(), stored_payload.as_bytes());
        assert_eq!(
            retry.witness().source_digest(),
            sha256(claim.source_payload.as_bytes())
        );
        assert_eq!(retry_clock.sampled, [retry.claim().deadline_ms - 1]);

        let after_retry: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(after_retry, (Some(stored_payload), Some(stored_sha256)));
    }

    #[tokio::test]
    async fn inactive_versioned_outbox_preparation_rejects_source_and_tenant_mismatch() {
        let (source, _, _, _, _) = v31_source_fixture(V31FixtureMutation::None, 1);
        let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();

        let (pool, mut claim) = claim_versioned_public_source(&source_payload).await;
        let mut changed_source =
            ScheduleSourceV1::from_bytes(claim.source_payload.as_bytes()).unwrap();
        changed_source.identity.run_id = Ulid::from_parts(1_700_000_000_000, 991).to_string();
        claim.source_payload = String::from_utf8(changed_source.to_bytes().unwrap()).unwrap();
        let mut source_clock = FixedVersionedClock::new([claim.deadline_ms - 1]);
        assert!(matches!(
            crate::schedule_dispatch::prepare_claim_versioned(&pool, claim, &mut source_clock)
                .await,
            Err(crate::schedule_dispatch::PrepareError::Invariant)
        ));
        let halted: Option<String> = sqlx::query_scalar("SELECT recovery_halt FROM native_outbox")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(halted.as_deref(), Some("schedule_source_binding_mismatch"));

        let (pool, mut claim) = claim_versioned_public_source(&source_payload).await;
        claim.account_id = "wrong-account".to_owned();
        claim.workspace_id = "wrong-workspace".to_owned();
        let mut tenant_clock = FixedVersionedClock::new([claim.deadline_ms - 1]);
        assert!(matches!(
            crate::schedule_dispatch::prepare_claim_versioned(&pool, claim, &mut tenant_clock)
                .await,
            Err(crate::schedule_dispatch::PrepareError::Invariant)
        ));
        let halted: Option<String> = sqlx::query_scalar("SELECT recovery_halt FROM native_outbox")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(halted.as_deref(), Some("schedule_source_binding_mismatch"));
    }

    #[tokio::test]
    async fn inactive_versioned_lookup_rejects_v2_child_rowid_tampering() {
        let (pool, terminal, child_run_id) =
            seed_v32_internal_child_fixture_with_provenance_rowid_tampering(true).await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        assert!(
            load_v32_single_internal_child(&pool, &child_run_id)
                .await
                .is_err(),
            "the selected V2 member must bind the physical generated row"
        );
    }

    #[tokio::test]
    async fn inactive_versioned_lookup_rejects_generated_physical_row_tampering() {
        let (pool, terminal, child_run_id) = seed_v32_internal_child_fixture().await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let evidence = read_compact_fixture_evidence(&evidence_bytes);
        let rowid = evidence.generated_events[256].rowid;
        sqlx::query("DROP TRIGGER native_terminal_event_update")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE events SET event_data='{}' WHERE rowid=?")
            .bind(rowid)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            load_v32_single_internal_child(&pool, &child_run_id)
                .await
                .is_err(),
            "the compact commitment must match the current physical event row"
        );
        let claim = crate::schedule_store::claim_next(&pool, 1_900_000_000_000)
            .await
            .unwrap()
            .expect("tampered versioned child should still be claimed for inspection");
        assert_eq!(claim.id, 2);
        let mut halt_clock = FixedVersionedClock::new([claim.deadline_ms - 1]);
        assert!(matches!(
            crate::schedule_dispatch::prepare_claim_versioned(&pool, claim, &mut halt_clock).await,
            Err(crate::schedule_dispatch::PrepareError::Invariant)
        ));
        let recovery_halt: Option<String> =
            sqlx::query_scalar("SELECT recovery_halt FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            recovery_halt.as_deref(),
            Some("versioned_internal_source_evidence_mismatch")
        );
    }

    #[tokio::test]
    async fn inactive_versioned_lookup_rejects_parent_prepared_witness_tampering() {
        let (pool, terminal, child_run_id) = seed_v32_internal_child_fixture().await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
            .execute(&pool)
            .await
            .unwrap();
        let bad_witness = "not-a-prepared-schedule";
        sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=? WHERE id=1")
            .bind(bad_witness)
            .bind(sha256(bad_witness.as_bytes()))
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            load_v32_single_internal_child(&pool, &child_run_id)
                .await
                .is_err(),
            "the parent prepared witness must bind both its digest and retained source"
        );
    }

    #[tokio::test]
    async fn inactive_versioned_lookup_requires_the_exact_parent_owner_proof() {
        let (pool, terminal, child_run_id) = seed_v32_internal_child_fixture().await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        sqlx::query("UPDATE native_run_owners SET owner='legacy' WHERE outbox_id=1")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            load_v32_single_internal_child(&pool, &child_run_id)
                .await
                .is_err(),
            "legacy ownership requires one matching terminal-intent proof"
        );
    }

    #[tokio::test]
    async fn v32_reader_rejects_high_index_single_provenance_rowid_tampering() {
        let (pool, terminal, _) =
            seed_v32_internal_child_fixture_with_provenance_rowid_tampering(true).await;
        let mut connection = pool.acquire().await.unwrap();
        assert!(
            verify_v32_receipt_in(&mut connection, &terminal)
                .await
                .is_err(),
            "a V2 child must bind the exact event row for generated index 256"
        );
    }

    #[tokio::test]
    async fn v32_reader_rejects_child_tenant_source_witness_status_and_link_tampering() {
        #[derive(Clone, Copy, Debug)]
        enum Mutation {
            Tenant,
            Source,
            Witness,
            Status,
            Link,
        }

        for mutation in [
            Mutation::Tenant,
            Mutation::Source,
            Mutation::Witness,
            Mutation::Status,
            Mutation::Link,
        ] {
            let (pool, terminal, child_run_id) = seed_v32_internal_child_fixture().await;
            match mutation {
                Mutation::Tenant => {
                    sqlx::query("DROP TRIGGER native_outbox_source_immutable")
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query("DROP TRIGGER native_terminal_source_update")
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query("UPDATE native_outbox SET account_id='wrong-tenant' WHERE id=2")
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                Mutation::Source => {
                    sqlx::query("DROP TRIGGER native_outbox_source_immutable")
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query("DROP TRIGGER native_terminal_source_update")
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query("UPDATE native_outbox SET payload='{}' WHERE id=2")
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                Mutation::Witness => {
                    sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
                        .execute(&pool)
                        .await
                        .unwrap();
                    let bad_witness = "not-a-prepared-schedule";
                    sqlx::query(
                        "UPDATE native_outbox SET prepared_payload=?,prepared_sha256=? WHERE id=2",
                    )
                    .bind(bad_witness)
                    .bind(sha256(bad_witness.as_bytes()))
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                Mutation::Status => {
                    sqlx::query("DROP TRIGGER native_terminal_status_update")
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query("DROP TRIGGER native_terminal_status_after_update")
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query(
                        "UPDATE native_run_status SET event_internal_id=zeroblob(16) WHERE run_id=?",
                    )
                    .bind(child_run_id.as_slice())
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                Mutation::Link => {
                    sqlx::query("DROP TRIGGER native_terminal_link_update")
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query(
                        "UPDATE native_terminal_links SET target_rowid=999
                         WHERE receipt_run_id=? AND kind='source' AND role LIKE 'child:%'",
                    )
                    .bind(terminal.source().run_id.as_slice())
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            }
            let mut connection = pool.acquire().await.unwrap();
            assert!(
                verify_v32_receipt_in(&mut connection, &terminal)
                    .await
                    .is_err(),
                "V32 replay must fail closed on child durable {mutation:?} tampering"
            );
        }
    }

    #[tokio::test]
    async fn v32_reader_replays_deferred_index_32_batch_and_held_decisions_after_take() {
        let (pool, terminal) = seed_v32_internal_batch_fixture().await;
        let mut connection = pool.acquire().await.unwrap();
        verify_v32_receipt_in(&mut connection, &terminal)
            .await
            .expect("the exact V4 member provenance must replay");
        drop(connection);

        let (pool, terminal, batch_id) = seed_v32_held_fixture().await;
        let mut connection = pool.acquire().await.unwrap();
        verify_v32_receipt_in(&mut connection, &terminal)
            .await
            .expect("the open batch member must match the held disposition");
        drop(connection);

        let function_id: String =
            sqlx::query_scalar("SELECT function_id FROM native_batches WHERE batch_id=?")
                .bind(&batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let registered_function: Option<String> = sqlx::query_scalar(
            "SELECT functions.id FROM functions JOIN apps ON apps.id=functions.app_id
             WHERE functions.id=? AND functions.archived_at IS NULL AND apps.archived_at IS NULL",
        )
        .bind(&function_id)
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert!(
            registered_function.is_none(),
            "the held batch should have no currently registered function"
        );
        let fire_at_ms: i64 =
            sqlx::query_scalar("SELECT fire_at_ms FROM native_batches WHERE batch_id=?")
                .bind(&batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(
            fire_at_ms <= 1_700_000_002_000,
            "the held batch must be due"
        );

        let scheduled = crate::batch::fire_due(&pool, 1_700_000_002_000)
            .await
            .expect("taking a due batch without a registered function should succeed");
        assert_eq!(scheduled, 0, "an unregistered function must not schedule");
        let remaining_batches: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM native_batches WHERE batch_id=?")
                .bind(&batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let remaining_items: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM native_batch_items WHERE batch_id=?")
                .bind(&batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(remaining_batches, 0, "take() should remove the batch row");
        assert_eq!(remaining_items, 0, "take() should remove the batch items");

        let mut connection = pool.acquire().await.unwrap();
        verify_v32_receipt_in(&mut connection, &terminal)
            .await
            .expect("a sealed held decision remains replayable after take() deletes batch rows");
    }

    #[tokio::test]
    async fn inactive_versioned_lookup_replays_v4_with_a_v2_member() {
        let (pool, terminal) = seed_v32_internal_batch_fixture().await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        let payload: String = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE id=2 AND kind='schedule_run'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        crate::internal_source::load_source_versioned(&mut connection, &payload, 2)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn inactive_versioned_worker_retries_then_runs_planned_continuation_in_event_order() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let (step_uri, server) = serve_versioned_worker_sdk(VersionedWorkerSdkState {
            requests: requests.clone(),
        })
        .await;
        let (pool, terminal) = seed_v32_internal_batch_fixture_with_step_uri(Some(&step_uri)).await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        let item = direct_item_from_outbox(&pool, 2).await;
        set_v32_run_owner(&pool, &item.identifier.run_id, "direct").await;

        let (source_payload, witness_payload, witness_sha256): (String, String, String) =
            sqlx::query_as(
                "SELECT payload,prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
        let source = VersionedScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let witness =
            PreparedScheduleV1::from_bytes_versioned(witness_payload.as_bytes(), &witness_sha256)
                .unwrap();
        let retained_parent_evidence: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let (create, start_item, _) =
            crate::schedule_dispatch::direct::build_direct_inputs_versioned_for_test(
                source_payload.as_bytes(),
                witness_payload.as_bytes(),
                &witness_sha256,
            )
            .unwrap();
        assert_eq!(create.identifier.batch_id.as_deref(), source.batch_id());
        assert_eq!(start_item.identifier.batch_id.as_deref(), source.batch_id());
        assert_eq!(
            start_item.identifier.event_ids,
            source.internal_event_ids(),
            "the exact source order must reach the initial queue item"
        );
        let expected_events: Vec<Value> = serde_json::from_str(witness.events()).unwrap();
        assert_eq!(
            expected_events.len(),
            2,
            "the fixture is a two-event V4 batch"
        );
        let expected_event_ids = expected_events
            .iter()
            .map(|event| event["id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        let sdk_expected_events = expected_events
            .iter()
            .cloned()
            .map(|mut event| {
                let fields = event.as_object_mut().expect("witness event is an object");
                fields
                    .entry("user".to_owned())
                    .or_insert_with(|| Value::Object(serde_json::Map::new()));
                event
            })
            .collect::<Vec<_>>();
        let source_wire: Value = serde_json::from_slice(source_payload.as_bytes()).unwrap();
        assert_eq!(expected_event_ids[0], source.event().unwrap().id);
        assert_eq!(
            expected_event_ids[1],
            source_wire
                .pointer("/schedule/batch/events/0/event/id")
                .and_then(Value::as_str)
                .unwrap()
        );

        let valkey = DisposableValkey::start().await;
        let connection = valkey.connection().await;
        let prefix = format!("inactive-versioned-worker:{}", uuid::Uuid::new_v4());
        let queue_keys = QueueKeys {
            prefix: format!("{prefix}:queue"),
        };
        let queue = QueueStore::new_direct(connection.clone(), queue_keys);
        let run_state = RunStateStore::new_direct(
            connection.clone(),
            RunStateKeys {
                prefix: format!("{prefix}:run-state"),
                sharded: true,
            },
        );
        let pauses = PauseStore::new_direct(connection, PauseKeys::new(format!("{prefix}:pauses")));
        let executor = crate::executor::Executor {
            state: run_state.clone(),
            queue: queue.clone(),
            pauses,
        };
        assert!(matches!(
            run_state.create(create).await.unwrap(),
            Created::New(_)
        ));
        let now_ms = chrono::Utc::now().timestamp_millis();
        queue
            .enqueue(start_item, now_ms, now_ms, None)
            .await
            .unwrap();

        let adapter = crate::direct_worker::DirectRequestAdapter::new(
            pool.clone(),
            executor,
            sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
            b"inactive-versioned-worker-test-key",
        );
        let (completed_tx, completed_rx) = oneshot::channel();
        let completed_tx = Arc::new(Mutex::new(Some(completed_tx)));
        let worker_outcomes = Arc::new(Mutex::new(Vec::new()));
        let worker_outcomes_for_run = worker_outcomes.clone();
        let run = move |info, item| {
            let adapter = adapter.clone();
            let completed_tx = completed_tx.clone();
            let worker_outcomes = worker_outcomes_for_run.clone();
            async move {
                let outcome = adapter.handle_versioned_for_test(info, item).await?;
                worker_outcomes.lock().unwrap().push(match &outcome {
                    crate::direct_worker::DirectRunOutcome::Continued => "continued",
                    crate::direct_worker::DirectRunOutcome::NoRequest => "no request",
                    crate::direct_worker::DirectRunOutcome::Cancelled => "cancelled",
                    crate::direct_worker::DirectRunOutcome::Completed { .. } => "completed",
                    crate::direct_worker::DirectRunOutcome::Failed { .. } => "failed",
                });
                match outcome {
                    crate::direct_worker::DirectRunOutcome::Continued
                    | crate::direct_worker::DirectRunOutcome::NoRequest
                    | crate::direct_worker::DirectRunOutcome::Cancelled => Ok(()),
                    crate::direct_worker::DirectRunOutcome::Completed {
                        history_result, ..
                    } => {
                        if let Some(sender) = completed_tx.lock().unwrap().take() {
                            let _ = sender.send(history_result);
                        }
                        Ok(())
                    }
                    crate::direct_worker::DirectRunOutcome::Failed { .. } => Err(RunError::new(
                        Retry::Never,
                        "inactive versioned worker unexpectedly failed the SDK response",
                    )),
                }
            }
        };
        let options = ConsumerOptions {
            workers: 8,
            partition_workers: 2,
            poll_tick: Duration::from_millis(10),
            sequential: false,
            scavenger: false,
            retry_interval: Some(Duration::from_millis(20)),
            ..ConsumerOptions::default()
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let consumer = tokio::spawn(consume(queue, options, run, async move {
            let _ = shutdown_rx.await;
        }));
        let history_result = match tokio::time::timeout(Duration::from_secs(12), completed_rx).await
        {
            Ok(completed) => completed
                .unwrap()
                .expect("206 RunComplete lost its history output"),
            Err(_) => {
                let run_id = crate::run_status::ulid_bytes(&source.identity().run_id).unwrap();
                let status: (String, Option<String>) = sqlx::query_as(
                    "SELECT status, blocked_reason FROM native_run_status WHERE run_id=?",
                )
                .bind(run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
                panic!(
                    "versioned StepPlanned continuation did not complete; requests={:?}; worker outcomes={:?}; run status={:?}",
                    requests.lock().unwrap(),
                    worker_outcomes.lock().unwrap(),
                    status
                )
            }
        };
        assert_eq!(history_result.output, "");
        assert_eq!(
            history_result.raw_output,
            Value::String(r#"[{"op":"RunComplete","data":{"done":true}}]"#.into())
        );
        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(4), consumer)
            .await
            .expect("versioned queue consumer did not stop")
            .unwrap()
            .unwrap();
        server.abort();

        let requests = requests.lock().unwrap().clone();
        assert_eq!(
            requests.len(),
            4,
            "expected retry plus planned continuation"
        );
        for request in &requests {
            assert_eq!(request["ctx"]["run_id"], source.identity().run_id);
            let events = request["events"]
                .as_array()
                .expect("SDK request did not retain the ordered event list");
            assert_eq!(
                events, &sdk_expected_events,
                "SDK request changed retained event payload or order after Go event normalization"
            );
            assert_eq!(request["event"], events[0]);
        }
        assert_eq!(requests[0]["ctx"]["attempt"], 0);
        assert_eq!(requests[1]["ctx"]["attempt"], 1);

        let retained_after: (String, String, String) = sqlx::query_as(
            "SELECT payload,prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(retained_after.0.as_bytes(), source_payload.as_bytes());
        assert_eq!(retained_after.1.as_bytes(), witness_payload.as_bytes());
        assert_eq!(retained_after.2, witness_sha256);
        let parent_evidence_after: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(parent_evidence_after, retained_parent_evidence);

        let run_id = crate::run_status::ulid_bytes(&source.identity().run_id).unwrap();
        let scheduled_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM history WHERE run_id=? AND type='StepScheduled'",
        )
        .bind(run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(scheduled_count, 1);
        let execution_statuses: Vec<String> = sqlx::query_scalar(
            "SELECT status FROM spans WHERE run_id=? AND name='executor.execution' ORDER BY start_time,span_id",
        )
        .bind(&source.identity().run_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(execution_statuses.len(), 4);
        assert!(execution_statuses.iter().any(|status| status == "Errored"));
        let finalization_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM native_finalizations WHERE run_id=?")
                .bind(run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(finalization_count, 0, "the worker slice has no finalizer");
    }

    #[tokio::test]
    async fn compact_terminal_inactive_lookup_rechecks_v2_member_provenance_after_held_batch_take()
    {
        #[derive(Clone, Copy, Debug)]
        enum ProvenanceField {
            ParentOutboxId,
            ParentSourceDigest,
            ParentScheduleDigest,
            TerminalDigest,
            Status,
        }

        for disposition in [
            HeldDispositionFixture::Held,
            HeldDispositionFixture::StartedAndHeld,
        ] {
            let (pool, terminal, source, child_run_id, batch_id) =
                seed_v32_two_member_held_batch_fixture(disposition).await;
            set_v32_parent_direct_owner(&pool, &terminal).await;

            let payload: String =
                sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=2")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            let mut connection = pool.acquire().await.unwrap();
            let ancestry = crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
                &mut connection,
                &payload,
                2,
                2,
            )
            .await
            .expect("both V2 held decisions replay after the batch take");
            assert_eq!(ancestry.len(), 2);
            assert_eq!(ancestry[0].parent_run_id, ancestry[1].parent_run_id);
            assert!(ancestry.iter().all(|edge| edge.provenance_version == 2));
            crate::internal_source::load_source_versioned(&mut connection, &payload, 2)
                .await
                .unwrap_or_else(|error| {
                    panic!("two valid V2 members from {disposition:?} should replay after take: {error}")
                });
            drop(connection);

            let (batch_rows, member_rows): (i64, i64) = sqlx::query_as(
                "SELECT
                    (SELECT count(*) FROM native_batches WHERE batch_id=?),
                    (SELECT count(*) FROM native_batch_items WHERE batch_id=?)",
            )
            .bind(&batch_id)
            .bind(&batch_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                (batch_rows, member_rows),
                (0, 0),
                "fixture must represent a taken batch"
            );

            for field in [
                ProvenanceField::ParentOutboxId,
                ProvenanceField::ParentSourceDigest,
                ProvenanceField::ParentScheduleDigest,
                ProvenanceField::TerminalDigest,
                ProvenanceField::Status,
            ] {
                let mut changed = source.clone();
                let Some(TerminalProvenanceWire::V2(provenance)) =
                    changed.members[1].provenance.as_mut()
                else {
                    panic!("second batch member must use V2 provenance")
                };
                match field {
                    ProvenanceField::ParentOutboxId => provenance.parent_outbox_id = 999,
                    ProvenanceField::ParentSourceDigest => {
                        provenance.parent_source_sha256 = sha256(b"wrong parent source")
                    }
                    ProvenanceField::ParentScheduleDigest => {
                        provenance.parent_schedule_sha256 = sha256(b"wrong parent schedule")
                    }
                    ProvenanceField::TerminalDigest => {
                        provenance.terminal_sha256 = sha256(b"wrong terminal")
                    }
                    ProvenanceField::Status => {
                        provenance.status = if terminal.status() == TerminalStatus::Completed {
                            TerminalStatus::Failed
                        } else {
                            TerminalStatus::Completed
                        }
                    }
                }
                let changed_payload = String::from_utf8(changed.to_bytes().unwrap()).unwrap();
                replace_v32_child_source_payload(
                    &pool,
                    &changed_payload,
                    changed.schedule.received_at_ms,
                )
                .await;
                let mut connection = pool.acquire().await.unwrap();
                assert!(
                    crate::internal_source::load_source_versioned(
                        &mut connection,
                        &changed_payload,
                        2,
                    )
                    .await
                    .is_err(),
                    "second member {field:?} tampering must fail after the first member populated the shared parent cache ({disposition:?}, child {})",
                    crate::intake::ulid_string(&child_run_id),
                );
            }
        }
    }

    pub(crate) struct MixedV4PendingRecoveryFixture {
        pub pool: sqlx::SqlitePool,
        pub parent_terminal: TerminalPayloadView,
        pub source: InternalScheduleBatchVersionedV4,
        pub terminal: TerminalPayloadView,
        pub run_id: [u8; 16],
    }

    /// Build a canonical V4 batch source whose ordered siblings retain both
    /// V1 and V2 parent provenance. The source and terminal are reusable by
    /// the real-Valkey pending recovery test in `direct_terminal`.
    pub(crate) async fn seed_mixed_v4_pending_recovery_fixture() -> MixedV4PendingRecoveryFixture {
        let (pool, parent_terminal) =
            seed_v31_reader_fixture_with_input_count(V31FixtureMutation::None, 128).await;
        let parent_evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(parent_terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut parent_evidence = read_compact_fixture_evidence(&parent_evidence_bytes);
        let v2_generated_index = 256;
        let mut v1_parent = seed_legacy_parent_for_mixed_batch(&pool).await;
        let v1_generated_index = 1;
        let v1_generated = v1_parent
            .terminal
            .generated_at(v1_generated_index)
            .unwrap()
            .unwrap();

        let child_id = Ulid::from_parts(1_700_000_002_000, 701).to_string();
        let batch_id = Ulid::from_parts(1_700_000_002_000, 702).to_string();
        let mut source = internal_batch_source_for_test(
            &parent_terminal,
            &parent_evidence,
            v2_generated_index,
            &child_id,
            &batch_id,
        );
        source
            .schedule
            .batch
            .as_mut()
            .unwrap()
            .events
            .push(ScheduleBatchEvent {
                internal_event_id: v1_generated.internal_id.clone(),
                event: generated_schedule_event(&v1_generated).unwrap(),
            });
        let v1_provenance = native_step_state::terminal::TerminalProvenanceV1 {
            v: 1,
            parent_run_id: crate::intake::ulid_string(&v1_parent.terminal.source().run_id),
            parent_outbox_id: 3,
            parent_source_sha256: v1_parent.terminal.source().source_sha256.clone(),
            parent_schedule_sha256: v1_parent.terminal.source().schedule_sha256.clone(),
            terminal_sha256: v1_parent.terminal.digest().to_owned(),
            status: v1_parent.terminal.status(),
            generated_index: v1_generated.generated_index as u8,
            event_rowid: v1_parent.evidence.generated_events
                [usize::from(v1_generated.generated_index)]
            .rowid,
            external_event_id: v1_generated.external_id.clone(),
            internal_event_id: v1_generated.internal_id.clone(),
        };
        source.members.push(InternalBatchMemberVersioned {
            event_json: Some(v1_generated.delivery_event_json.clone()),
            provenance: Some(TerminalProvenanceWire::V1(v1_provenance)),
        });
        assert!(source.members.iter().any(|member| matches!(
            member.provenance.as_ref(),
            Some(TerminalProvenanceWire::V1(_))
        )));
        assert!(source.members.iter().any(|member| matches!(
            member.provenance.as_ref(),
            Some(TerminalProvenanceWire::V2(_))
        )));

        let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let (run, outbox) = insert_v32_child_source(
            &pool,
            source_payload.clone(),
            source.schedule.received_at_ms,
            Some(&batch_id),
            2,
            2,
        )
        .await;
        let primary_internal_id =
            crate::run_status::ulid_bytes(&source.schedule.internal_event_id).unwrap();
        let primary = &source.schedule.event;
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at)
             VALUES(?,?,?,?,?,?,?,?)",
        )
        .bind(primary_internal_id.as_slice())
        .bind(&primary.id)
        .bind(&primary.name)
        .bind(native_step_state::go_json::go_json(&primary.data).unwrap())
        .bind(native_step_state::go_json::go_json(&primary.user).unwrap())
        .bind(&primary.v)
        .bind(crate::intake::sqlite_timestamp(primary.ts))
        .bind(crate::intake::sqlite_timestamp(source.schedule.received_at_ms))
        .execute(&pool)
        .await
        .unwrap();
        install_v32_child_links(
            &pool,
            &parent_terminal,
            v2_generated_index,
            &run.function_id,
            &run,
            &outbox,
        )
        .await;
        let v1_role = format!("child:{v1_generated_index}:{}", run.function_id);
        insert_terminal_link(
            &pool,
            &v1_parent.terminal.source().run_id,
            "source",
            &v1_role,
            Some(outbox.id),
            None,
        )
        .await;
        insert_terminal_link(
            &pool,
            &v1_parent.terminal.source().run_id,
            "run",
            &v1_role,
            Some(run.rowid),
            Some(run.run_id),
        )
        .await;
        insert_terminal_link(
            &pool,
            &v1_parent.terminal.source().run_id,
            "status",
            &v1_role,
            None,
            Some(run.run_id),
        )
        .await;

        let source_sha256 = sha256(source_payload.as_bytes());
        parent_evidence.matches.push(CompactMatchDecisionV2 {
            generated_index: v2_generated_index,
            function_id: run.function_id.clone(),
            app_id: Some(source.schedule.identity.app_id.clone()),
            function_version: Some(source.schedule.function.version),
            configuration_sha256: sha256(b"test configuration"),
            matching_trigger_indices: vec![0],
            disposition: CompactMatchDispositionV2::BatchScheduled {
                scheduled: Box::new(CompactBatchScheduleV2 {
                    batch_id: batch_id.clone(),
                    scheduled: CompactScheduledRunV2 {
                        reservation: None,
                        run: CompactRunRefV2::from_snapshot(&run),
                        internal_event_id: run.event_id,
                        outbox: CompactOutboxRefV2 {
                            id: outbox.id,
                            account_id: outbox.account_id.clone(),
                            workspace_id: outbox.workspace_id.clone(),
                            dedupe_key: outbox.dedupe_key.clone(),
                            kind: outbox.kind.clone(),
                            payload_sha256: source_sha256.clone(),
                        },
                        source_sha256: source_sha256.clone(),
                    },
                }),
            },
        });
        save_v32_evidence(&pool, &parent_terminal, &parent_evidence).await;

        let versioned_source =
            VersionedScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let run_association = child_run_snapshot_for_test(
            &versioned_source,
            run.rowid,
            Some(&batch_id),
            source.schedule.received_at_ms,
        );
        v1_parent.evidence.matches.push(MatchDecision {
            generated_index: v1_generated_index as u8,
            function_id: run.function_id.clone(),
            app_id: Some(source.schedule.identity.app_id.clone()),
            function_version: Some(source.schedule.function.version),
            configuration_sha256: sha256(b"test configuration"),
            matching_trigger_indices: vec![0],
            disposition: MatchDisposition::BatchScheduled {
                scheduled: Box::new(BatchScheduleReceipt {
                    batch_id: batch_id.clone(),
                    run_association: Box::new(run_association),
                    internal_event_id: run.event_id,
                    outbox: Outbox {
                        id: outbox.id,
                        account_id: outbox.account_id.clone(),
                        workspace_id: outbox.workspace_id.clone(),
                        dedupe_key: outbox.dedupe_key.clone(),
                        kind: outbox.kind.clone(),
                        payload: source_payload.clone(),
                    },
                    source_payload: source_payload.clone(),
                    source_sha256,
                }),
            },
        });
        sqlx::query("UPDATE native_finalizations SET match_evidence=? WHERE run_id=?")
            .bind(String::from_utf8(v1_parent.evidence.bounded_bytes().unwrap()).unwrap())
            .bind(v1_parent.terminal.source().run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();

        set_v32_parent_direct_owner(&pool, &parent_terminal).await;
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=3")
            .bind(crate::intake::ulid_string(
                &v1_parent.terminal.source().run_id,
            ))
            .execute(&pool)
            .await
            .unwrap();
        set_v32_run_owner(&pool, &source.schedule.identity.run_id, "direct").await;
        let terminal = direct_v4_batch_terminal_for_test(&pool, &source, outbox.id).await;

        MixedV4PendingRecoveryFixture {
            pool,
            parent_terminal,
            source,
            terminal,
            run_id: run.run_id,
        }
    }

    #[tokio::test]
    async fn inactive_versioned_mixed_v4_adapters_validate_index_256_and_ordered_siblings() {
        let (pool, v2_terminal) =
            seed_v31_reader_fixture_with_input_count(V31FixtureMutation::None, 128).await;
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(v2_terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut v2_evidence = read_compact_fixture_evidence(&evidence_bytes);
        let v2_generated_index = 256;
        assert_eq!(
            serde_json::from_str::<Value>(
                &v2_terminal
                    .generated_at(v2_generated_index)
                    .unwrap()
                    .unwrap()
                    .delivery_event_json,
            )
            .unwrap()["name"],
            "inngest/deferred.schedule",
            "the V2 index-256 member must be a generated deferred event",
        );
        let mut v1_parent = seed_legacy_parent_for_mixed_batch(&pool).await;
        let v1_generated_index = 1;
        let v1_generated = v1_parent
            .terminal
            .generated_at(v1_generated_index)
            .unwrap()
            .unwrap();

        let child_id = Ulid::from_parts(1_700_000_002_000, 701).to_string();
        let batch_id = Ulid::from_parts(1_700_000_002_000, 702).to_string();
        let mut source = internal_batch_source_for_test(
            &v2_terminal,
            &v2_evidence,
            v2_generated_index,
            &child_id,
            &batch_id,
        );
        source
            .schedule
            .batch
            .as_mut()
            .unwrap()
            .events
            .push(ScheduleBatchEvent {
                internal_event_id: v1_generated.internal_id.clone(),
                event: generated_schedule_event(&v1_generated).unwrap(),
            });
        let v1_provenance = native_step_state::terminal::TerminalProvenanceV1 {
            v: 1,
            parent_run_id: crate::intake::ulid_string(&v1_parent.terminal.source().run_id),
            parent_outbox_id: 3,
            parent_source_sha256: v1_parent.terminal.source().source_sha256.clone(),
            parent_schedule_sha256: v1_parent.terminal.source().schedule_sha256.clone(),
            terminal_sha256: v1_parent.terminal.digest().to_owned(),
            status: v1_parent.terminal.status(),
            generated_index: v1_generated.generated_index as u8,
            event_rowid: v1_parent.evidence.generated_events
                [usize::from(v1_generated.generated_index)]
            .rowid,
            external_event_id: v1_generated.external_id.clone(),
            internal_event_id: v1_generated.internal_id.clone(),
        };
        source.members.push(InternalBatchMemberVersioned {
            event_json: Some(v1_generated.delivery_event_json.clone()),
            provenance: Some(TerminalProvenanceWire::V1(v1_provenance)),
        });
        let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let (run, outbox) = insert_v32_child_source(
            &pool,
            source_payload.clone(),
            source.schedule.received_at_ms,
            Some(&batch_id),
            2,
            2,
        )
        .await;
        let primary_internal_id =
            crate::run_status::ulid_bytes(&source.schedule.internal_event_id).unwrap();
        assert_eq!(run.event_id, primary_internal_id);
        install_v32_child_links(
            &pool,
            &v2_terminal,
            v2_generated_index,
            &run.function_id,
            &run,
            &outbox,
        )
        .await;
        let v1_role = format!("child:{v1_generated_index}:{}", run.function_id);
        insert_terminal_link(
            &pool,
            &v1_parent.terminal.source().run_id,
            "source",
            &v1_role,
            Some(outbox.id),
            None,
        )
        .await;
        insert_terminal_link(
            &pool,
            &v1_parent.terminal.source().run_id,
            "run",
            &v1_role,
            Some(run.rowid),
            Some(run.run_id),
        )
        .await;
        insert_terminal_link(
            &pool,
            &v1_parent.terminal.source().run_id,
            "status",
            &v1_role,
            None,
            Some(run.run_id),
        )
        .await;

        let source_sha256 = sha256(source_payload.as_bytes());
        v2_evidence.matches.push(CompactMatchDecisionV2 {
            generated_index: v2_generated_index,
            function_id: run.function_id.clone(),
            app_id: Some(source.schedule.identity.app_id.clone()),
            function_version: Some(source.schedule.function.version),
            configuration_sha256: sha256(b"test configuration"),
            matching_trigger_indices: vec![0],
            disposition: CompactMatchDispositionV2::BatchScheduled {
                scheduled: Box::new(CompactBatchScheduleV2 {
                    batch_id: batch_id.clone(),
                    scheduled: CompactScheduledRunV2 {
                        reservation: None,
                        run: CompactRunRefV2::from_snapshot(&run),
                        internal_event_id: run.event_id,
                        outbox: CompactOutboxRefV2 {
                            id: outbox.id,
                            account_id: outbox.account_id.clone(),
                            workspace_id: outbox.workspace_id.clone(),
                            dedupe_key: outbox.dedupe_key.clone(),
                            kind: outbox.kind.clone(),
                            payload_sha256: source_sha256.clone(),
                        },
                        source_sha256: source_sha256.clone(),
                    },
                }),
            },
        });
        save_v32_evidence(&pool, &v2_terminal, &v2_evidence).await;

        let versioned_source =
            VersionedScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let run_association = child_run_snapshot_for_test(
            &versioned_source,
            run.rowid,
            Some(&batch_id),
            source.schedule.received_at_ms,
        );
        v1_parent.evidence.matches.push(MatchDecision {
            generated_index: v1_generated_index as u8,
            function_id: run.function_id.clone(),
            app_id: Some(source.schedule.identity.app_id.clone()),
            function_version: Some(source.schedule.function.version),
            configuration_sha256: sha256(b"test configuration"),
            matching_trigger_indices: vec![0],
            disposition: MatchDisposition::BatchScheduled {
                scheduled: Box::new(BatchScheduleReceipt {
                    batch_id: batch_id.clone(),
                    run_association: Box::new(run_association),
                    internal_event_id: run.event_id,
                    outbox: Outbox {
                        id: outbox.id,
                        account_id: outbox.account_id.clone(),
                        workspace_id: outbox.workspace_id.clone(),
                        dedupe_key: outbox.dedupe_key.clone(),
                        kind: outbox.kind.clone(),
                        payload: source_payload.clone(),
                    },
                    source_payload: source_payload.clone(),
                    source_sha256,
                }),
            },
        });
        sqlx::query("UPDATE native_finalizations SET match_evidence=? WHERE run_id=?")
            .bind(String::from_utf8(v1_parent.evidence.bounded_bytes().unwrap()).unwrap())
            .bind(v1_parent.terminal.source().run_id.as_slice())
            .execute(&pool)
            .await
            .unwrap();

        set_v32_parent_direct_owner(&pool, &v2_terminal).await;
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=3")
            .bind(crate::intake::ulid_string(
                &v1_parent.terminal.source().run_id,
            ))
            .execute(&pool)
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let v2_receipt = validate_v32_compact_receipt_in(&mut connection, &v2_terminal)
            .await
            .unwrap();
        let v2_member = verify_v32_selected_match_in(
            &mut connection,
            &v2_terminal,
            &v2_receipt,
            v2_generated_index,
            &run.function_id,
        )
        .await
        .unwrap();
        assert_eq!(v2_member.generated.generated_index, v2_generated_index);
        assert_eq!(
            crate::run_status::ulid_bytes(&source.schedule.internal_event_id),
            Some(run.event_id),
            "the V4 function run must bind to its primary event ID"
        );
        drop(connection);
        drop(v1_generated);
        drop(v1_parent);
        drop(v2_evidence);
        drop(v2_terminal);
        let direct_item = direct_item_from_outbox(&pool, outbox.id).await;
        set_v32_run_owner(&pool, &direct_item.identifier.run_id, "direct").await;
        let source_schedule_sha256: String =
            sqlx::query_scalar("SELECT prepared_sha256 FROM native_outbox WHERE id=?")
                .bind(outbox.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let source_facts = SourceFacts {
            authority: SourceAuthority::Schedule {
                outbox_id: outbox.id,
            },
            run_id: run.run_id,
            source_sha256: sha256(source_payload.as_bytes()),
            source_payload: source_payload.clone(),
            schedule_sha256: source_schedule_sha256,
        };
        let mut connection = pool.acquire().await.unwrap();
        let receipt_only = crate::operation_store::retained_source_versioned_receipt_for_test_in(
            &mut connection,
            &source_facts,
        )
        .await
        .expect("the receipt-only V4 adapter retains its exact mixed source and witness");
        assert!(receipt_only.versioned.is_some());
        assert!(receipt_only.internal.is_none());
        let full = crate::operation_store::retained_source_versioned_for_test_in(
            &mut connection,
            &source_facts,
        )
        .await
        .expect("the full V4 adapter validates every internal member ancestry edge");
        assert!(full.versioned.is_some());
        assert!(full.internal.is_some());
        drop(connection);
        let loaded_direct = crate::direct_worker::lookup_source_versioned(&pool, &direct_item)
            .await
            .expect("the direct lookup should read a mixed V1/V2 V4 source");
        let persisted_witness_bytes: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=?")
                .bind(outbox.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(loaded_direct.source.run_id(), direct_item.identifier.run_id);
        assert_eq!(
            loaded_direct.witness.as_bytes(),
            persisted_witness_bytes.as_bytes()
        );
        assert_eq!(loaded_direct.outbox_id, outbox.id);
        assert_eq!(
            loaded_direct.source_bytes.as_slice(),
            source_payload.as_bytes()
        );
        assert_eq!(
            loaded_direct.witness.source_digest(),
            sha256(source_payload.as_bytes())
        );
        assert_eq!(
            loaded_direct.witness.identity().run_id,
            loaded_direct.source.identity().run_id
        );
        assert_eq!(
            loaded_direct.witness.identity().function_id,
            loaded_direct.source.identity().function_id
        );
        assert_eq!(
            loaded_direct.witness.identity().account_id,
            loaded_direct.source.identity().account_id
        );
        assert_eq!(
            loaded_direct.witness.identity().env_id,
            loaded_direct.source.identity().env_id
        );
        assert_eq!(
            loaded_direct.witness.identity().app_id,
            loaded_direct.source.identity().app_id
        );
        assert_eq!(
            loaded_direct.trace_carrier,
            direct_item.metadata["user-otel-ctx"].as_str().unwrap()
        );
        assert_direct_lookup_rejects_event_identity_tampering(&pool, &direct_item).await;
        let retried_start =
            retry_start_item(&direct_item, &loaded_direct.source.function().step_id);
        let retried_direct = crate::direct_worker::lookup_source_versioned(&pool, &retried_start)
            .await
            .expect("a retried V4 start retains its authenticated batch event identity");
        assert_eq!(
            retried_direct.witness.as_bytes(),
            persisted_witness_bytes.as_bytes()
        );
        let continuation = continuation_item(&direct_item);
        let continued_direct = crate::direct_worker::lookup_source_versioned(&pool, &continuation)
            .await
            .expect("a V4 continuation retains its authenticated batch event identity");
        assert_eq!(
            continued_direct.witness.as_bytes(),
            persisted_witness_bytes.as_bytes()
        );
        set_v32_run_owner(&pool, &direct_item.identifier.run_id, "legacy").await;

        assert!(source.members.iter().any(|member| matches!(
            member.provenance.as_ref(),
            Some(TerminalProvenanceWire::V1(_))
        )));
        assert!(source.members.iter().any(|member| matches!(
            member.provenance.as_ref(),
            Some(TerminalProvenanceWire::V2(_))
        )));

        assert!(
            ScheduleSource::from_bytes(source_payload.as_bytes()).is_err(),
            "the legacy V4 decoder must not erase the V2 sibling provenance"
        );

        let mut connection = pool.acquire().await.unwrap();
        crate::internal_source::load_source_versioned(&mut connection, &source_payload, 2)
            .await
            .expect("both V1/V2 sibling proofs and the V4 primary binding must replay");
        drop(connection);

        let mut connection = pool.acquire().await.unwrap();
        let ancestry = crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
            &mut connection,
            &source_payload,
            outbox.id,
            2,
        )
        .await
        .expect("the V4 proof checks its public slot plus V1 and full-width V2 members");
        assert_eq!(ancestry.len(), 2);
        assert_eq!(ancestry[0].provenance_version, 2);
        assert_eq!(ancestry[0].generated_index, 256);
        assert_eq!(ancestry[0].member_index, 1);
        assert_eq!(ancestry[1].provenance_version, 1);
        assert_eq!(
            ancestry[1].generated_index,
            u16::from(v1_generated_index as u8)
        );
        assert_eq!(ancestry[1].member_index, 2);
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
                &mut connection,
                &source_payload,
                outbox.id,
                1,
            )
            .await
            .is_err(),
            "the two internal provenance edges exceed a one-edge budget"
        );
        drop(connection);

        let mut changed_members = source.clone();
        changed_members
            .schedule
            .batch
            .as_mut()
            .unwrap()
            .events
            .swap(0, 1);
        changed_members.members.swap(1, 2);
        let changed_members_payload =
            String::from_utf8(changed_members.to_bytes().unwrap()).unwrap();
        replace_v32_child_source_payload(
            &pool,
            &changed_members_payload,
            changed_members.schedule.received_at_ms,
        )
        .await;
        let mut connection = pool.acquire().await.unwrap();
        assert!(
            crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
                &mut connection,
                &changed_members_payload,
                outbox.id,
                2,
            )
            .await
            .is_err(),
            "swapping positional public/V1/V2 members cannot reuse another member's provenance"
        );
        drop(connection);
        replace_v32_child_source_payload(&pool, &source_payload, source.schedule.received_at_ms)
            .await;

        let mut changed_primary = source.clone();
        changed_primary.schedule.internal_event_id =
            Ulid::from_parts(1_700_000_002_000, 705).to_string();
        let changed_payload = String::from_utf8(changed_primary.to_bytes().unwrap()).unwrap();
        replace_v32_child_source_payload(
            &pool,
            &changed_payload,
            changed_primary.schedule.received_at_ms,
        )
        .await;
        let changed_item = direct_item_from_outbox(&pool, outbox.id).await;
        set_v32_run_owner(&pool, &changed_item.identifier.run_id, "direct").await;
        assert!(
            crate::direct_worker::lookup_source_versioned(&pool, &changed_item)
                .await
                .is_err(),
            "a changed V4 primary must fail the physical evidence check"
        );
        let witness_row =
            sqlx::query("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=2")
                .fetch_one(&pool)
                .await
                .unwrap();
        let prepared_payload: String = witness_row.try_get("prepared_payload").unwrap();
        let prepared_sha256: String = witness_row.try_get("prepared_sha256").unwrap();
        let rebound = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
            prepared_payload.as_bytes(),
            &prepared_sha256,
        )
        .expect("the changed source has a freshly rebound prepared witness");
        assert_eq!(rebound.source_digest(), sha256(changed_payload.as_bytes()));
        assert_eq!(rebound.run_id(), changed_primary.schedule.identity.run_id);

        let mut connection = pool.acquire().await.unwrap();
        assert!(
            crate::internal_source::load_source_versioned(&mut connection, &changed_payload, 2)
                .await
                .is_err(),
            "a rebound witness cannot change the primary event bound to the stored function run"
        );
    }

    #[tokio::test]
    async fn v32_reader_rejects_held_member_external_event_id_tampering() {
        let (pool, terminal, batch_id) = seed_v32_held_fixture().await;
        sqlx::query(
            "UPDATE native_batch_items SET event_id='tampered-external-id' WHERE batch_id=?",
        )
        .bind(&batch_id)
        .execute(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        assert!(
            verify_v32_receipt_in(&mut connection, &terminal)
                .await
                .is_err(),
            "V32 replay must compare the held member's stored external ID"
        );
    }

    #[tokio::test]
    async fn v32_reader_rejects_held_v1_provenance_for_a_compact_parent() {
        let (pool, terminal, batch_id) = seed_v32_held_fixture().await;
        let stored: String =
            sqlx::query_scalar("SELECT source_provenance FROM native_batch_items WHERE batch_id=?")
                .bind(&batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut member: Value = serde_json::from_str(&stored).unwrap();
        member["provenance"]["v"] = json!(1);
        let member: InternalBatchMemberVersioned = serde_json::from_value(member).unwrap();
        sqlx::query("UPDATE native_batch_items SET source_provenance=? WHERE batch_id=?")
            .bind(serde_json::to_string(&member).unwrap())
            .bind(&batch_id)
            .execute(&pool)
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        assert!(
            verify_v32_receipt_in(&mut connection, &terminal)
                .await
                .is_err(),
            "compact terminal parents require V2 held provenance"
        );
    }

    #[test]
    fn public_batch_membership_binds_both_event_ids_and_mapped_event_contents() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let mut source: ScheduleSourceV1 =
            serde_json::from_str(fixture["source"]["source_payload"].as_str().unwrap()).unwrap();
        let external_id = Ulid::from_parts(1_700_000_001_000, 88_000).to_string();
        let internal_id = Ulid::from_parts(1_700_000_001_000, 88_001).to_string();
        let data = json!({"order_id":"order-42"});
        let generated = TerminalGeneratedEventView {
            generated_index: 0,
            external_id: external_id.clone(),
            internal_id: internal_id.clone(),
            publication_json: String::new(),
            delivery_event_json: format!(
                "{{\"id\":{},\"name\":\"orders/created\",\"data\":{},\"ts\":1700000001000}}",
                serde_json::to_string(&external_id).unwrap(),
                serde_json::to_string(&data).unwrap(),
            ),
            sql_data_json: serde_json::to_string(&data).unwrap(),
            sql_user_json: "null".into(),
        };
        let expected = generated_schedule_event(&generated).unwrap();
        source.batch = Some(ScheduleBatch {
            id: Ulid::from_parts(1_700_000_001_000, 88_002).to_string(),
            events: vec![ScheduleBatchEvent {
                internal_event_id: internal_id,
                event: expected.clone(),
            }],
        });
        assert!(public_batch_contains_generated(&source, &generated).unwrap());

        let batch_id = source.batch.as_ref().unwrap().id.clone();
        let scheduled = CompactBatchScheduleV2 {
            batch_id: batch_id.clone(),
            scheduled: CompactScheduledRunV2 {
                reservation: None,
                run: CompactRunRefV2 {
                    rowid: 5,
                    run_id: [5; 16],
                    event_id: [6; 16],
                    function_id: "function".into(),
                    function_version: 1,
                    workspace_id: "workspace".into(),
                    row_sha256: "a".repeat(64),
                },
                internal_event_id: [6; 16],
                outbox: CompactOutboxRefV2 {
                    id: 8,
                    account_id: "account".into(),
                    workspace_id: "workspace".into(),
                    dedupe_key: "schedule:child".into(),
                    kind: "schedule_run".into(),
                    payload_sha256: "b".repeat(64),
                },
                source_sha256: "b".repeat(64),
            },
        };
        let decision = |disposition| CompactMatchDecisionV2 {
            generated_index: 0,
            function_id: "function".into(),
            app_id: Some("app".into()),
            function_version: Some(1),
            configuration_sha256: "c".repeat(64),
            matching_trigger_indices: vec![0],
            disposition,
        };
        assert!(
            verify_scheduled_batch_source_kind(
                &VerifiedScheduledSource::Public(source.clone()),
                &decision(CompactMatchDispositionV2::BatchScheduled {
                    scheduled: Box::new(scheduled.clone()),
                }),
                &batch_id,
                true,
            )
            .is_err(),
            "a generated member does not make a public V1 BatchScheduled receipt valid"
        );
        let overflow_decision = decision(CompactMatchDispositionV2::BatchStartedAndHeld {
            held_batch_id: Ulid::from_parts(1_700_000_001_000, 88_003).to_string(),
            scheduled: Some(Box::new(scheduled)),
        });
        assert!(
            verify_scheduled_batch_source_kind(
                &VerifiedScheduledSource::Public(source.clone()),
                &overflow_decision,
                &batch_id,
                false,
            )
            .is_ok()
        );

        source.batch.as_mut().unwrap().events[0].event.data = json!({"order_id":"wrong"});
        assert!(!public_batch_contains_generated(&source, &generated).unwrap());
    }

    async fn assert_registered_versioned_due_batch(mode: RegisteredDueBatchMode) {
        let (pool, terminal, batch_id, now_ms, generated_indices, v1_parent) =
            seed_registered_due_versioned_batch(mode).await;
        set_v32_parent_direct_owner(&pool, &terminal).await;
        if let Some((v1_parent_run_id, _, _)) = &v1_parent {
            sqlx::query(
                "UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=3",
            )
            .bind(v1_parent_run_id)
            .execute(&pool)
            .await
            .unwrap();
        }
        let mut connection = pool.acquire().await.unwrap();
        verify_v32_receipt_in(&mut connection, &terminal)
            .await
            .expect("the registered held-batch evidence should be valid before take");
        drop(connection);

        assert_eq!(
            crate::batch::fire_due_versioned(&pool, now_ms)
                .await
                .expect("a registered versioned batch should schedule"),
            1
        );
        let (batch_rows, member_rows): (i64, i64) = sqlx::query_as(
            "SELECT
                (SELECT count(*) FROM native_batches WHERE batch_id=?),
                (SELECT count(*) FROM native_batch_items WHERE batch_id=?)",
        )
        .bind(&batch_id)
        .bind(&batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((batch_rows, member_rows), (0, 0), "take must be durable");

        let (outbox_id, payload, prepared_payload, prepared_sha256): (i64, String, String, String) =
            sqlx::query_as(
                "SELECT id,payload,prepared_payload,prepared_sha256 FROM native_outbox
                 WHERE kind='schedule_run' AND id > 1 ORDER BY id DESC LIMIT 1",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
        let source = InternalScheduleBatchVersionedV4::from_bytes(
            payload.as_bytes(),
            &sha256(payload.as_bytes()),
        )
        .expect("the retained outbox source should be canonical versioned V4");
        assert_eq!(source.to_bytes().unwrap().as_slice(), payload.as_bytes());
        assert_eq!(source.schedule.function.version, 1);
        assert_eq!(source.schedule.batch.as_ref().unwrap().id, batch_id);
        let expected_member_count = match mode {
            RegisteredDueBatchMode::V2Only => 1,
            RegisteredDueBatchMode::V2PublicV2 => 3,
            RegisteredDueBatchMode::V1V2 => 2,
        };
        let expected_batch_event_count = match mode {
            RegisteredDueBatchMode::V2Only => 0,
            RegisteredDueBatchMode::V2PublicV2 => 2,
            RegisteredDueBatchMode::V1V2 => 1,
        };
        assert_eq!(source.members.len(), expected_member_count);
        assert_eq!(
            source.schedule.batch.as_ref().unwrap().events.len(),
            expected_batch_event_count
        );
        assert!(source.members[0].provenance.is_some());
        if mode == RegisteredDueBatchMode::V2PublicV2 {
            assert!(source.members[1].event_json.is_none());
            assert!(source.members[1].provenance.is_none());
            assert!(source.members[2].provenance.is_some());
        }
        if let Some((v1_parent_run_id, v1_external_id, v1_internal_id)) = &v1_parent {
            let Some(TerminalProvenanceWire::V2(v2_provenance)) =
                source.members[0].provenance.as_ref()
            else {
                panic!("the V2 sibling should be the primary member")
            };
            assert_eq!(
                v2_provenance.parent_run_id,
                crate::intake::ulid_string(&terminal.source().run_id)
            );
            assert_eq!(
                source.schedule.internal_event_id,
                v2_provenance.internal_event_id
            );
            let primary_delivery: Value =
                serde_json::from_str(source.members[0].event_json.as_deref().unwrap()).unwrap();
            assert_eq!(primary_delivery["id"], source.schedule.event.id);
            let Some(TerminalProvenanceWire::V1(v1_provenance)) =
                source.members[1].provenance.as_ref()
            else {
                panic!("the V1 sibling should follow the V2 primary")
            };
            assert_eq!(v1_provenance.parent_run_id, *v1_parent_run_id);
            let sibling_delivery: Value =
                serde_json::from_str(source.members[1].event_json.as_deref().unwrap()).unwrap();
            assert_eq!(sibling_delivery["id"], *v1_external_id);
            let batch_event = &source.schedule.batch.as_ref().unwrap().events[0];
            assert_eq!(batch_event.event.id, *v1_external_id);
            assert_eq!(batch_event.internal_event_id, *v1_internal_id);
            assert_eq!(v1_provenance.external_event_id, *v1_external_id);
            assert_eq!(v1_provenance.internal_event_id, *v1_internal_id);
        }
        assert_eq!(
            source
                .members
                .iter()
                .filter(|member| matches!(member.provenance, Some(TerminalProvenanceWire::V2(_))))
                .count(),
            generated_indices.len()
        );
        let witness =
            PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
                .expect("the exact V4 witness should be retained with the source");
        assert_eq!(witness.source_digest(), sha256(payload.as_bytes()));
        assert_eq!(witness.run_id(), source.schedule.identity.run_id);

        let run: (Vec<u8>, Vec<u8>, Option<Vec<u8>>, i64) = sqlx::query_as(
            "SELECT run_id,event_id,batch_id,function_version FROM function_runs
             WHERE batch_id=?",
        )
        .bind(Ulid::from_string(&batch_id).unwrap().to_bytes().as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            run.0.as_slice(),
            canonical_ulid(&source.schedule.identity.run_id).unwrap()
        );
        assert_eq!(
            run.1.as_slice(),
            canonical_ulid(&source.schedule.internal_event_id).unwrap()
        );
        assert_eq!(
            run.2.as_deref(),
            Some(Ulid::from_string(&batch_id).unwrap().to_bytes().as_slice())
        );
        assert_eq!(run.3, i64::from(source.schedule.function.version));

        sqlx::query("DELETE FROM functions WHERE id=?")
            .bind(&source.schedule.identity.function_id)
            .execute(&pool)
            .await
            .unwrap();
        let current: Option<String> =
            sqlx::query_scalar("SELECT id FROM functions WHERE id=? AND archived_at IS NULL")
                .bind(&source.schedule.identity.function_id)
                .fetch_optional(&pool)
                .await
                .unwrap();
        assert!(
            current.is_none(),
            "the registration fixture should be removed"
        );

        let mut connection = pool.acquire().await.unwrap();
        crate::internal_source::load_source_versioned(&mut connection, &payload, outbox_id)
            .await
            .expect("the retained source should replay its parents after take and deregistration");
        verify_v32_receipt_in(&mut connection, &terminal)
            .await
            .expect("the V2 parent evidence should replay after take and deregistration");
    }

    #[tokio::test]
    async fn inactive_registered_due_v2_batch_persists_source_witness_and_parent() {
        assert_registered_versioned_due_batch(RegisteredDueBatchMode::V2Only).await;
    }

    #[tokio::test]
    async fn inactive_registered_due_mixed_v4_batch_persists_source_witness_and_parent() {
        assert_registered_versioned_due_batch(RegisteredDueBatchMode::V2PublicV2).await;
    }

    #[tokio::test]
    async fn inactive_registered_due_mixed_v1_v2_batch_persists_source_witness_and_parents() {
        assert_registered_versioned_due_batch(RegisteredDueBatchMode::V1V2).await;
    }

    #[tokio::test]
    async fn inactive_registered_due_versioned_batch_rolls_back_take_on_schedule_failure() {
        let (pool, _terminal, batch_id, now_ms, _, _) =
            seed_registered_due_versioned_batch(RegisteredDueBatchMode::V2Only).await;
        sqlx::query(
            "CREATE TRIGGER fail_versioned_batch_run_insert BEFORE INSERT ON function_runs
             BEGIN SELECT RAISE(ABORT, 'fixture schedule failure'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            crate::batch::fire_due_versioned(&pool, now_ms)
                .await
                .is_err(),
            "the failed scheduled-run insert should abort the due batch transaction"
        );
        let (batch_rows, member_rows, child_runs, child_outboxes): (i64, i64, i64, i64) =
            sqlx::query_as(
                "SELECT
                    (SELECT count(*) FROM native_batches WHERE batch_id=?),
                    (SELECT count(*) FROM native_batch_items WHERE batch_id=?),
                    (SELECT count(*) FROM function_runs WHERE batch_id=?),
                    (SELECT count(*) FROM native_outbox WHERE id > 1 AND kind='schedule_run')",
            )
            .bind(&batch_id)
            .bind(&batch_id)
            .bind(Ulid::from_string(&batch_id).unwrap().to_bytes().as_slice())
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            (batch_rows, member_rows, child_runs, child_outboxes),
            (1, 1, 0, 0)
        );
    }

    #[cfg(test)]
    #[path = "compact_ancestry_global_budget.rs"]
    pub(crate) mod compact_ancestry_global_budget_tests;

    #[cfg(test)]
    mod compact_terminal_v2_sql_tests {
        include!("compact_terminal_v2_sql_tests.rs");
    }
}
