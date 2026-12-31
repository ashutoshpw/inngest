//! Private sealed SQL source loader. Storage facts remain DATA until paired
//! with the original retained T1 operation's opaque native proof. No registry
//! lookup, caller data, row presence or deserializable flag supplies authority.
use crate::operation_store::{self, OperationSnapshot, StoreError};
use native_step_state::{
    operation::{self, OperationKind},
    operation_inspect::{OperationInspection, OperationInspector, OperationProof},
    schedule::{PreparedScheduleV1, ScheduleEvent, ScheduleSource},
    terminal::{
        InternalSourceV2, InternalSourceVersionedV2, TerminalBinding, TerminalPayload,
        TerminalPayloadView, TerminalProvenanceWire,
    },
};
use serde::{Deserialize, Serialize};
use sqlx::{QueryBuilder, Row, Sqlite, SqliteConnection, sqlite::SqliteRow};
use std::collections::{BTreeSet, HashMap, HashSet};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunSnapshot {
    pub rowid: i64,
    pub run_id: [u8; 16],
    pub run_started_at: String,
    pub function_id: String,
    pub function_version: i64,
    pub trigger_type: String,
    pub event_id: [u8; 16],
    pub batch_id: Option<[u8; 16]>,
    pub original_run_id: Option<[u8; 16]>,
    pub cron: Option<String>,
    pub workspace_id: String,
    pub original_row_json: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EventSnapshot {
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_index: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_event_json: Option<String>,
}
impl EventSnapshot {
    // Retention proves that this snapshot equals its physical row. Admission
    // must separately bind that row to the authenticated canonical Event.
    pub(crate) async fn matches_event(
        &self,
        connection: &mut SqliteConnection,
        internal_id: &str,
        event: &ScheduleEvent,
    ) -> Result<bool, StoreError> {
        self.matches_event_with_generated_primary_map_user(connection, internal_id, event, false)
            .await
    }

    /// Validates a V4 generated primary after the parent run has already been
    /// bound to its retained batch source and terminal evidence. Go Event.Map
    /// exposes a nil EventUser as `{}`, while CQRS persists that same nil map as
    /// JSON `null`. No other field or JSON encoding gets this compatibility
    /// exception.
    pub(crate) async fn matches_generated_primary_event(
        &self,
        connection: &mut SqliteConnection,
        internal_id: &str,
        event: &ScheduleEvent,
    ) -> Result<bool, StoreError> {
        self.matches_event_with_generated_primary_map_user(connection, internal_id, event, true)
            .await
    }

    async fn matches_event_with_generated_primary_map_user(
        &self,
        connection: &mut SqliteConnection,
        internal_id: &str,
        event: &ScheduleEvent,
        generated_primary: bool,
    ) -> Result<bool, StoreError> {
        let data_matches = stored_event_json_matches(&self.event_data, &event.data)?;
        let user_matches = if generated_primary
            && event
                .user
                .as_object()
                .is_some_and(serde_json::Map::is_empty)
        {
            self.event_user == "null"
        } else {
            stored_event_json_matches(&self.event_user, &event.user)?
        };
        if Some(self.internal_id) != crate::run_status::ulid_bytes(internal_id)
            || self.event_id != event.id
            || self.event_name != event.name
            || self.event_v != event.v
            // Current Go CQRS InsertEvent and Rust intake omit these SQL
            // columns. Tenant/provenance comes from the exact source/links;
            // a first writer must not attach contradictory SQL provenance.
            || self.account_id.is_some()
            || self.workspace_id.is_some()
            || self.source.is_some()
            || self.source_id.is_some()
            || !data_matches
            || !user_matches
        {
            return Ok(false);
        }
        // Reuse retained_source_in's SQLite millisecond comparison, admitting
        // equivalent SQL time spellings without equating the receive clock to
        // Event.ts. In particular, public receive times use CURRENT_TIMESTAMP.
        let (actual, expected): (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', ?), strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0, 'unixepoch')",
        ).bind(&self.event_ts).bind(event.ts).fetch_one(connection).await?;
        Ok(actual.is_some() && actual == expected)
    }
}

/// Accept exact event JSON bytes from either the Go encoder or the previous
/// Rust serde encoder. Only the trusted source side is encoded; parsing and
/// normalizing stored row values could alias adjacent integers above 2^53.
pub(crate) fn stored_event_json_matches(
    stored_json: &str,
    expected: &serde_json::Value,
) -> Result<bool, StoreError> {
    let go_json =
        native_step_state::go_json::go_json(expected).map_err(|_| StoreError::InvalidSource)?;
    let legacy_json = serde_json::to_string(expected).map_err(|_| StoreError::InvalidSource)?;
    Ok(stored_json == go_json || stored_json == legacy_json)
}

#[cfg(test)]
mod tests {
    use super::{
        BatchScheduleReceipt, EventSnapshot, RunSnapshot, ValidatedInternalBatch,
        valid_batch_started_and_held,
    };
    use native_step_state::{
        schedule::{ScheduleBatch, ScheduleBatchEvent, ScheduleEvent, ScheduleSource},
        terminal::{
            InternalBatchMemberV1, InternalScheduleBatchV4, TerminalProvenanceV1, TerminalStatus,
        },
    };
    use serde_json::json;
    use sqlx::sqlite::SqlitePoolOptions;

    fn snapshot(internal_id: [u8; 16], event: &ScheduleEvent, event_data: &str) -> EventSnapshot {
        EventSnapshot {
            rowid: 1,
            internal_id,
            account_id: None,
            workspace_id: None,
            source: None,
            source_id: None,
            received_at: "2027-01-15 08:00:00".into(),
            event_id: event.id.clone(),
            event_name: event.name.clone(),
            event_data: event_data.into(),
            event_user: "{}".into(),
            event_v: None,
            event_ts: "2027-01-15T08:00:00.000Z".into(),
            original_row_json: "{}".into(),
            generated_index: None,
            publication_json: None,
            delivery_event_json: None,
        }
    }

    fn batch_receipt(
        child_id: &str,
        batch_id: &str,
    ) -> (InternalScheduleBatchV4, BatchScheduleReceipt) {
        let binding: serde_json::Value = serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let base: native_step_state::schedule::ScheduleSourceV1 =
            serde_json::from_str(binding["source"]["source_payload"].as_str().unwrap()).unwrap();
        let parent_run_id = base.identity.run_id.clone();
        let mut schedule = base;
        schedule.identity.run_id = child_id.to_owned();
        schedule.received_at_ms = 1_700_000_000_000;
        schedule.scheduled_at_ms = 1_700_000_000_000;

        let external_id = "01HF7YAT000000000000000008";
        let internal_id = "01HF7YAT000000000000000009";
        let trace_id = "11111111111111111111111111111111";
        let defer_span_id = "2222222222222222";
        let root_span_id = "3333333333333333";
        let data = json!({
            "_inngest": {
                "fn_slug": schedule.function.slug.clone(),
                "parent_app_id": schedule.identity.app_id.clone(),
                "parent_defer_span": {
                    "tp": format!("00-{trace_id}-{defer_span_id}-00"),
                    "dstp": format!("00-{trace_id}-{root_span_id}-00"),
                    "dsid": defer_span_id
                },
                "parent_fn_id": schedule.identity.function_id.clone(),
                "parent_fn_slug": schedule.function.slug.clone(),
                "parent_run_id": parent_run_id.clone()
            }
        });
        let event_json = format!(
            "{{\"id\":{},\"name\":\"inngest/deferred.schedule\",\"data\":{},\"ts\":1700000000000}}",
            serde_json::to_string(external_id).unwrap(),
            serde_json::to_string(&data).unwrap(),
        );
        let deferred_event = ScheduleEvent {
            id: external_id.to_owned(),
            name: "inngest/deferred.schedule".into(),
            data,
            ts: 1_700_000_000_000,
            v: None,
            user: json!({}),
            meta: None,
        };
        let provenance = TerminalProvenanceV1 {
            v: 1,
            parent_run_id,
            parent_outbox_id: 1,
            parent_source_sha256: "a".repeat(64),
            parent_schedule_sha256: "b".repeat(64),
            terminal_sha256: "c".repeat(64),
            status: TerminalStatus::Completed,
            generated_index: 0,
            event_rowid: 1,
            external_event_id: external_id.into(),
            internal_event_id: internal_id.into(),
        };
        schedule.batch = Some(ScheduleBatch {
            id: batch_id.into(),
            events: vec![ScheduleBatchEvent {
                internal_event_id: internal_id.into(),
                event: deferred_event,
            }],
        });
        let source = InternalScheduleBatchV4 {
            v: 4,
            schedule,
            members: vec![
                InternalBatchMemberV1::default(),
                InternalBatchMemberV1 {
                    event_json: Some(event_json),
                    provenance: Some(provenance),
                },
            ],
        };
        let payload = ScheduleSource::InternalBatchV4(source.clone())
            .to_bytes()
            .unwrap();
        (
            source,
            receipt_for_source(String::from_utf8(payload).unwrap()),
        )
    }

    fn public_batch_receipt(child_id: &str, batch_id: &str) -> BatchScheduleReceipt {
        let binding: serde_json::Value = serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let mut source: native_step_state::schedule::ScheduleSourceV1 =
            serde_json::from_str(binding["source"]["source_payload"].as_str().unwrap()).unwrap();
        source.identity.run_id = child_id.to_owned();
        source.batch = Some(ScheduleBatch {
            id: batch_id.into(),
            events: vec![ScheduleBatchEvent {
                internal_event_id: "01HF7YAT00000000000000000A".into(),
                event: ScheduleEvent {
                    id: "public-extra-event".into(),
                    name: "svc/batch".into(),
                    data: json!({"extra": true}),
                    ts: 1_700_000_000_000,
                    v: None,
                    user: json!({}),
                    meta: None,
                },
            }],
        });
        receipt_for_source(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    }

    fn receipt_for_source(source_payload: String) -> BatchScheduleReceipt {
        let source = ScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let child = crate::run_status::ulid_bytes(&source.identity().run_id).unwrap();
        let primary_event = crate::run_status::ulid_bytes(source.internal_event_id()).unwrap();
        let batch_id = source.batch_id().unwrap();
        let outbox = super::Outbox {
            id: 21,
            account_id: source.identity().account_id.clone(),
            workspace_id: source.identity().env_id.clone(),
            dedupe_key: format!("schedule:{}", source.identity().run_id),
            kind: "schedule_run".into(),
            payload: source_payload.clone(),
        };
        BatchScheduleReceipt {
            batch_id: batch_id.to_owned(),
            run_association: Box::new(RunSnapshot {
                rowid: 31,
                run_id: child,
                run_started_at: "2023-11-14T22:13:20.000Z".into(),
                function_id: source.identity().function_id.clone(),
                function_version: i64::from(source.function().version),
                trigger_type: "event".into(),
                event_id: primary_event,
                batch_id: Some(crate::run_status::ulid_bytes(batch_id).unwrap()),
                original_run_id: None,
                cron: None,
                workspace_id: source.identity().env_id.clone(),
                original_row_json: "{}".into(),
            }),
            internal_event_id: primary_event,
            outbox,
            source_sha256: super::sha(source_payload.as_bytes()),
            source_payload,
        }
    }

    fn rewrite_receipt_source_run(receipt: &mut BatchScheduleReceipt, run_id: &str) {
        let mut source = ScheduleSource::from_bytes(receipt.source_payload.as_bytes()).unwrap();
        match &mut source {
            ScheduleSource::PublicV1(source) => source.identity.run_id = run_id.to_owned(),
            ScheduleSource::InternalBatchV4(source) => {
                source.schedule.identity.run_id = run_id.to_owned()
            }
            _ => panic!("test receipt must use V1 or V4 source"),
        }
        receipt.source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        receipt.outbox.payload = receipt.source_payload.clone();
        receipt.outbox.dedupe_key = format!("schedule:{run_id}");
        receipt.source_sha256 = super::sha(receipt.source_payload.as_bytes());
    }

    #[test]
    fn validated_internal_batch_requires_the_exact_canonical_payload() {
        let (source, receipt) =
            batch_receipt("01HF7YAT000000000000000003", "01HF7YAT000000000000000004");
        assert!(ValidatedInternalBatch::new(&source, &receipt.source_payload).is_ok());

        let mut mismatched_source = source.clone();
        mismatched_source.schedule.identity.run_id = "01HF7YAT00000000000000000B".into();
        assert!(ValidatedInternalBatch::new(&mismatched_source, &receipt.source_payload).is_err());
    }

    #[test]
    fn started_and_held_binds_current_batch_and_validates_prior_receipt_independently() {
        let (current, _) =
            batch_receipt("01HF7YAT000000000000000003", "01HF7YAT000000000000000004");
        let prior_receipt =
            public_batch_receipt("01HF7YAT000000000000000005", "01HF7YAT000000000000000006");
        let child = crate::run_status::ulid_bytes(&current.schedule.identity.run_id).unwrap();
        let held_batch = current.schedule.batch.as_ref().unwrap().id.as_str();

        assert!(valid_batch_started_and_held(
            held_batch,
            None,
            child,
            &current.schedule.identity,
            Some(&current),
        ));
        assert!(valid_batch_started_and_held(
            held_batch,
            Some(&prior_receipt),
            child,
            &current.schedule.identity,
            Some(&current),
        ));
        assert_ne!(prior_receipt.batch_id, held_batch);

        assert!(!valid_batch_started_and_held(
            prior_receipt.batch_id.as_str(),
            Some(&prior_receipt),
            child,
            &current.schedule.identity,
            Some(&current),
        ));
        let (_, current_receipt) = batch_receipt(&current.schedule.identity.run_id, held_batch);
        assert!(
            !valid_batch_started_and_held(
                held_batch,
                Some(&current_receipt),
                child,
                &current.schedule.identity,
                Some(&current),
            ),
            "the older scheduled receipt cannot masquerade as the held child"
        );
        let mut v1_source_run_mismatch = prior_receipt;
        rewrite_receipt_source_run(&mut v1_source_run_mismatch, "01HF7YAT00000000000000000B");
        assert!(
            !valid_batch_started_and_held(
                held_batch,
                Some(&v1_source_run_mismatch),
                child,
                &current.schedule.identity,
                Some(&current),
            ),
            "V1 source identity.runID must match its run association"
        );
        let (_, prior_v4_receipt) =
            batch_receipt("01HF7YAT00000000000000000C", "01HF7YAT00000000000000000D");
        let mut v4_source_run_mismatch = prior_v4_receipt;
        rewrite_receipt_source_run(&mut v4_source_run_mismatch, "01HF7YAT00000000000000000E");
        assert!(
            !valid_batch_started_and_held(
                held_batch,
                Some(&v4_source_run_mismatch),
                child,
                &current.schedule.identity,
                Some(&current),
            ),
            "V4 source identity.runID must match its run association"
        );
        let mut tampered_prior =
            public_batch_receipt("01HF7YAT000000000000000005", "01HF7YAT000000000000000006");
        tampered_prior.outbox.payload.push(' ');
        assert!(!valid_batch_started_and_held(
            held_batch,
            Some(&tampered_prior),
            child,
            &current.schedule.identity,
            Some(&current),
        ));
    }

    #[tokio::test]
    async fn event_identity_rejects_adjacent_large_integer_tampering() {
        const NOW_MS: i64 = 1_800_000_000_000;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let internal_id = [0x42; 16];
        let event = ScheduleEvent {
            id: "large-number-event".into(),
            name: "app/large-number".into(),
            data: json!({"large": 9_007_199_254_740_992_u64}),
            ts: NOW_MS,
            v: None,
            user: json!({}),
            meta: None,
        };
        let mut connection = pool.acquire().await.unwrap();
        let run_id = crate::intake::ulid_string(&internal_id);
        assert!(
            snapshot(internal_id, &event, r#"{"large":9007199254740992}"#)
                .matches_event(&mut connection, &run_id, &event)
                .await
                .unwrap()
        );
        assert!(
            !snapshot(internal_id, &event, r#"{"large":9007199254740993}"#)
                .matches_event(&mut connection, &run_id, &event)
                .await
                .unwrap(),
            "adjacent integers must not alias through post-decode float rounding"
        );
        let legacy_float_event = ScheduleEvent {
            id: "legacy-float-event".into(),
            name: "app/legacy-float".into(),
            data: json!({"value": 73.0}),
            ts: NOW_MS,
            v: None,
            user: json!({}),
            meta: None,
        };
        assert!(
            snapshot(internal_id, &legacy_float_event, r#"{"value":73.0}"#)
                .matches_event(&mut connection, &run_id, &legacy_float_event)
                .await
                .unwrap(),
            "pre-Go-encoding serde bytes must remain valid"
        );
        assert!(
            snapshot(internal_id, &legacy_float_event, r#"{"value":73}"#)
                .matches_event(&mut connection, &run_id, &legacy_float_event)
                .await
                .unwrap(),
            "current Go-compatible encoding must remain valid"
        );

        let generated_primary = ScheduleEvent {
            id: "generated-primary".into(),
            name: "inngest/deferred.schedule".into(),
            data: json!({"value": 1}),
            ts: NOW_MS,
            v: None,
            user: json!({}),
            meta: None,
        };
        let mut generated_row = snapshot(internal_id, &generated_primary, r#"{"value":1}"#);
        generated_row.event_id = generated_primary.id.clone();
        generated_row.event_name = generated_primary.name.clone();
        generated_row.event_user = "null".into();
        assert!(
            !generated_row
                .matches_event(&mut connection, &run_id, &generated_primary)
                .await
                .unwrap(),
            "ordinary source binding keeps empty object distinct from stored null"
        );
        assert!(
            generated_row
                .matches_generated_primary_event(&mut connection, &run_id, &generated_primary)
                .await
                .unwrap(),
            "only the V4 generated primary may use Go Event.Map's nil-to-empty-map view"
        );

        let public_user_event = ScheduleEvent {
            user: json!({"id": "public-user"}),
            ..generated_primary
        };
        assert!(
            !generated_row
                .matches_generated_primary_event(&mut connection, &run_id, &public_user_event)
                .await
                .unwrap(),
            "generated provenance cannot hide nonempty public user data"
        );
        drop(connection);
        pool.close().await;
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FinishSnapshot {
    pub rowid: i64,
    pub run_id: [u8; 16],
    pub status: String,
    pub completed_step_count: u32,
    pub created_at: String,
    pub output: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reservation {
    pub account_id: String,
    pub workspace_id: String,
    pub function_id: String,
    pub event_id: String,
    pub run_id: [u8; 16],
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Outbox {
    pub id: i64,
    pub account_id: String,
    pub workspace_id: String,
    pub dedupe_key: String,
    pub kind: String,
    pub payload: String,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum MatchDisposition {
    Skipped {
        reason: String,
    },
    Deduplicated {
        reservation: Reservation,
    },
    Scheduled {
        reservation: Reservation,
        run_association: Box<RunSnapshot>,
        internal_event_id: [u8; 16],
        outbox: Outbox,
        source_payload: String,
        source_sha256: String,
    },
    BatchHeld {
        batch_id: String,
    },
    BatchScheduled {
        scheduled: Box<BatchScheduleReceipt>,
    },
    BatchStartedAndHeld {
        held_batch_id: String,
        scheduled: Option<Box<BatchScheduleReceipt>>,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BatchScheduleReceipt {
    pub batch_id: String,
    pub run_association: Box<RunSnapshot>,
    pub internal_event_id: [u8; 16],
    pub outbox: Outbox,
    pub source_payload: String,
    pub source_sha256: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MatchDecision {
    pub generated_index: u8,
    pub function_id: String,
    pub app_id: Option<String>,
    pub function_version: Option<u32>,
    pub configuration_sha256: String,
    pub matching_trigger_indices: Vec<u32>,
    pub disposition: MatchDisposition,
}
/// The task12/native5 full snapshot wire, consumed by the production loader.
/// This is not a second receipt and does not grant native or SQL write authority.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MatchEvidenceV1 {
    pub v: u32,
    pub terminal_sha256: String,
    pub parent_run: RunSnapshot,
    pub parent_event: EventSnapshot,
    pub finish: FinishSnapshot,
    pub generated_events: Vec<EventSnapshot>,
    pub matches: Vec<MatchDecision>,
}

#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
struct RetainedLink {
    kind: String,
    role: String,
    target_rowid: Option<i64>,
    target_id: Option<Vec<u8>>,
}

fn expected_terminal_links(
    terminal: &TerminalPayload,
    evidence: &MatchEvidenceV1,
) -> Result<Vec<RetainedLink>, StoreError> {
    let mut links = Vec::new();
    let mut push =
        |kind: &str, role: String, target_rowid: Option<i64>, target_id: Option<[u8; 16]>| {
            links.push(RetainedLink {
                kind: kind.to_owned(),
                role,
                target_rowid,
                target_id: target_id.map(|id| id.to_vec()),
            });
        };

    let t = terminal.payload();
    let outbox_id = match &t.source.authority {
        operation::SourceAuthority::Schedule { outbox_id } if *outbox_id > 0 => *outbox_id,
        _ => return Err(StoreError::InvalidSource),
    };
    push("source", "parent".to_owned(), Some(outbox_id), None);
    push("status", "parent".to_owned(), None, Some(t.source.run_id));
    push(
        "run",
        "parent".to_owned(),
        Some(evidence.parent_run.rowid),
        Some(evidence.parent_run.run_id),
    );
    push(
        "event",
        "parent".to_owned(),
        Some(evidence.parent_event.rowid),
        Some(evidence.parent_event.internal_id),
    );
    push(
        "finish",
        "finish".to_owned(),
        Some(evidence.finish.rowid),
        Some(evidence.finish.run_id),
    );

    for event in &evidence.generated_events {
        let index = event.generated_index.ok_or(StoreError::InvalidSource)?;
        push(
            "event",
            format!("generated:{index}"),
            Some(event.rowid),
            Some(event.internal_id),
        );
    }
    for decision in &evidence.matches {
        let scheduled = match &decision.disposition {
            MatchDisposition::Scheduled {
                run_association,
                outbox,
                ..
            } => Some((run_association.as_ref(), outbox)),
            MatchDisposition::BatchScheduled { scheduled } => {
                Some((scheduled.run_association.as_ref(), &scheduled.outbox))
            }
            MatchDisposition::BatchStartedAndHeld {
                scheduled: Some(scheduled),
                ..
            } => Some((scheduled.run_association.as_ref(), &scheduled.outbox)),
            _ => None,
        };
        let Some((run_association, outbox)) = scheduled else {
            continue;
        };
        let role = format!(
            "child:{}:{}",
            decision.generated_index, decision.function_id
        );
        push("source", role.clone(), Some(outbox.id), None);
        push("status", role.clone(), None, Some(run_association.run_id));
        push(
            "run",
            role,
            Some(run_association.rowid),
            Some(run_association.run_id),
        );
    }
    links.sort();
    Ok(links)
}

async fn validate_terminal_links(
    c: &mut SqliteConnection,
    receipt_run_id: &[u8; 16],
    terminal: &TerminalPayload,
    evidence: &MatchEvidenceV1,
) -> Result<(), StoreError> {
    let expected = expected_terminal_links(terminal, evidence)?;
    let rows = sqlx::query(
        "SELECT kind, role, target_rowid, target_id,
                typeof(target_rowid) AS target_rowid_type,
                typeof(target_id) AS target_id_type
         FROM native_terminal_links WHERE receipt_run_id = ? ORDER BY kind, role",
    )
    .bind(receipt_run_id.as_slice())
    .fetch_all(&mut *c)
    .await?;
    let mut actual = Vec::with_capacity(rows.len());
    for row in rows {
        let kind: String = row.try_get("kind").map_err(|_| StoreError::InvalidSource)?;
        let role: String = row.try_get("role").map_err(|_| StoreError::InvalidSource)?;
        let target_rowid: Option<i64> = row
            .try_get("target_rowid")
            .map_err(|_| StoreError::InvalidSource)?;
        let target_id: Option<Vec<u8>> = row
            .try_get("target_id")
            .map_err(|_| StoreError::InvalidSource)?;
        let rowid_type: String = row
            .try_get("target_rowid_type")
            .map_err(|_| StoreError::InvalidSource)?;
        let id_type: String = row
            .try_get("target_id_type")
            .map_err(|_| StoreError::InvalidSource)?;
        if rowid_type
            != if target_rowid.is_some() {
                "integer"
            } else {
                "null"
            }
            || id_type != if target_id.is_some() { "blob" } else { "null" }
            || target_id.as_ref().is_some_and(|id| id.len() != 16)
        {
            return Err(StoreError::InvalidSource);
        }
        actual.push(RetainedLink {
            kind,
            role,
            target_rowid,
            target_id,
        });
    }
    if actual != expected {
        return Err(StoreError::InvalidSource);
    }
    Ok(())
}

fn sqlite_type(row: &SqliteRow, column: &str) -> Result<String, StoreError> {
    row.try_get(format!("{column}_type").as_str())
        .map_err(|_| StoreError::InvalidSource)
}

fn required_text(row: &SqliteRow, column: &str) -> Result<String, StoreError> {
    if sqlite_type(row, column)? != "text" {
        return Err(StoreError::InvalidSource);
    }
    row.try_get(column).map_err(|_| StoreError::InvalidSource)
}

fn optional_text(row: &SqliteRow, column: &str) -> Result<Option<String>, StoreError> {
    let value: Option<String> = row.try_get(column).map_err(|_| StoreError::InvalidSource)?;
    if sqlite_type(row, column)? != if value.is_some() { "text" } else { "null" } {
        return Err(StoreError::InvalidSource);
    }
    Ok(value)
}

fn required_id(row: &SqliteRow, column: &str) -> Result<[u8; 16], StoreError> {
    if sqlite_type(row, column)? != "blob" {
        return Err(StoreError::InvalidSource);
    }
    let value: Vec<u8> = row.try_get(column).map_err(|_| StoreError::InvalidSource)?;
    value.try_into().map_err(|_| StoreError::InvalidSource)
}

fn optional_id(row: &SqliteRow, column: &str) -> Result<Option<[u8; 16]>, StoreError> {
    let value: Option<Vec<u8>> = row.try_get(column).map_err(|_| StoreError::InvalidSource)?;
    if sqlite_type(row, column)? != if value.is_some() { "blob" } else { "null" } {
        return Err(StoreError::InvalidSource);
    }
    value
        .map(|bytes| bytes.try_into().map_err(|_| StoreError::InvalidSource))
        .transpose()
}

fn run_snapshot_from_row(row: &SqliteRow) -> Result<RunSnapshot, StoreError> {
    let version_type = sqlite_type(row, "function_version")?;
    if version_type != "integer" {
        return Err(StoreError::InvalidSource);
    }
    let mut snapshot = RunSnapshot {
        rowid: row
            .try_get("rowid")
            .map_err(|_| StoreError::InvalidSource)?,
        run_id: required_id(row, "run_id")?,
        run_started_at: required_text(row, "run_started_at")?,
        function_id: required_text(row, "function_id")?,
        function_version: row
            .try_get("function_version")
            .map_err(|_| StoreError::InvalidSource)?,
        trigger_type: required_text(row, "trigger_type")?,
        event_id: required_id(row, "event_id")?,
        batch_id: optional_id(row, "batch_id")?,
        original_run_id: optional_id(row, "original_run_id")?,
        cron: optional_text(row, "cron")?,
        workspace_id: required_text(row, "workspace_id")?,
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
    Ok(snapshot)
}

fn same_run_snapshot(actual: &RunSnapshot, expected: &RunSnapshot) -> bool {
    actual.rowid == expected.rowid
        && actual.run_id == expected.run_id
        && actual.run_started_at == expected.run_started_at
        && actual.function_id == expected.function_id
        && actual.function_version == expected.function_version
        && actual.trigger_type == expected.trigger_type
        && actual.event_id == expected.event_id
        && actual.batch_id == expected.batch_id
        && actual.original_run_id == expected.original_run_id
        && actual.cron == expected.cron
        && actual.workspace_id == expected.workspace_id
        && actual.original_row_json == expected.original_row_json
}

fn event_snapshot_from_row(row: &SqliteRow) -> Result<EventSnapshot, StoreError> {
    let mut snapshot = EventSnapshot {
        rowid: row
            .try_get("rowid")
            .map_err(|_| StoreError::InvalidSource)?,
        internal_id: required_id(row, "internal_id")?,
        account_id: optional_text(row, "account_id")?,
        workspace_id: optional_text(row, "workspace_id")?,
        source: optional_text(row, "source")?,
        source_id: optional_text(row, "source_id")?,
        received_at: required_text(row, "received_at")?,
        event_id: required_text(row, "event_id")?,
        event_name: required_text(row, "event_name")?,
        event_data: required_text(row, "event_data")?,
        event_user: required_text(row, "event_user")?,
        event_v: optional_text(row, "event_v")?,
        event_ts: required_text(row, "event_ts")?,
        original_row_json: String::new(),
        generated_index: None,
        publication_json: None,
        delivery_event_json: None,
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

fn same_event_snapshot(actual: &EventSnapshot, expected: &EventSnapshot) -> bool {
    actual.rowid == expected.rowid
        && actual.internal_id == expected.internal_id
        && actual.account_id == expected.account_id
        && actual.workspace_id == expected.workspace_id
        && actual.source == expected.source
        && actual.source_id == expected.source_id
        && actual.received_at == expected.received_at
        && actual.event_id == expected.event_id
        && actual.event_name == expected.event_name
        && actual.event_data == expected.event_data
        && actual.event_user == expected.event_user
        && actual.event_v == expected.event_v
        && actual.event_ts == expected.event_ts
        && actual.original_row_json == expected.original_row_json
}

fn finish_snapshot_from_row(row: &SqliteRow) -> Result<FinishSnapshot, StoreError> {
    if sqlite_type(row, "completed_step_count")? != "integer" {
        return Err(StoreError::InvalidSource);
    }
    Ok(FinishSnapshot {
        rowid: row
            .try_get("rowid")
            .map_err(|_| StoreError::InvalidSource)?,
        run_id: required_id(row, "run_id")?,
        status: required_text(row, "status")?,
        completed_step_count: row
            .try_get("completed_step_count")
            .map_err(|_| StoreError::InvalidSource)?,
        created_at: required_text(row, "created_at")?,
        output: required_text(row, "output")?,
    })
}

fn same_finish_snapshot(actual: &FinishSnapshot, expected: &FinishSnapshot) -> bool {
    actual.rowid == expected.rowid
        && actual.run_id == expected.run_id
        && actual.status == expected.status
        && actual.completed_step_count == expected.completed_step_count
        && actual.created_at == expected.created_at
        && actual.output == expected.output
}

async fn validate_terminal_snapshots(
    c: &mut SqliteConnection,
    receipt_run_id: &[u8; 16],
    evidence: &MatchEvidenceV1,
) -> Result<(), StoreError> {
    let skipped_roles: HashSet<String> =
        sqlx::query_scalar("SELECT role FROM native_terminal_skipped WHERE receipt_run_id = ?")
            .bind(receipt_run_id.as_slice())
            .fetch_all(&mut *c)
            .await?
            .into_iter()
            .collect();

    let mut expected_runs = vec![("parent".to_owned(), &evidence.parent_run)];
    for decision in &evidence.matches {
        let run_association = match &decision.disposition {
            MatchDisposition::Scheduled {
                run_association, ..
            } => Some(run_association.as_ref()),
            MatchDisposition::BatchScheduled { scheduled } => {
                Some(scheduled.run_association.as_ref())
            }
            MatchDisposition::BatchStartedAndHeld {
                scheduled: Some(scheduled),
                ..
            } => Some(scheduled.run_association.as_ref()),
            _ => None,
        };
        if let Some(run_association) = run_association {
            expected_runs.push((
                format!(
                    "child:{}:{}",
                    decision.generated_index, decision.function_id
                ),
                run_association,
            ));
        }
    }
    let wanted_rowids: Vec<i64> = expected_runs
        .iter()
        .filter(|(role, _)| !skipped_roles.contains(role))
        .map(|(_, snapshot)| snapshot.rowid)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut actual_runs = HashMap::with_capacity(wanted_rowids.len());
    for chunk in wanted_rowids.chunks(500) {
        let mut query = QueryBuilder::<Sqlite>::new(
            "SELECT rowid, *, typeof(run_id) AS run_id_type,
                    typeof(run_started_at) AS run_started_at_type,
                    typeof(function_id) AS function_id_type,
                    typeof(function_version) AS function_version_type,
                    typeof(trigger_type) AS trigger_type_type,
                    typeof(event_id) AS event_id_type,
                    typeof(batch_id) AS batch_id_type,
                    typeof(original_run_id) AS original_run_id_type,
                    typeof(cron) AS cron_type,
                    typeof(workspace_id) AS workspace_id_type
             FROM function_runs WHERE rowid IN (",
        );
        for (index, rowid) in chunk.iter().enumerate() {
            if index != 0 {
                query.push(", ");
            }
            query.push_bind(*rowid);
        }
        query.push(")");
        for row in query.build().fetch_all(&mut *c).await? {
            let actual = run_snapshot_from_row(&row)?;
            actual_runs.insert(actual.rowid, actual);
        }
    }
    for (role, expected) in expected_runs {
        if skipped_roles.contains(&role) {
            continue;
        }
        let Some(actual) = actual_runs.get(&expected.rowid) else {
            return Err(StoreError::InvalidSource);
        };
        if !same_run_snapshot(actual, expected) {
            return Err(StoreError::InvalidSource);
        }
    }

    let mut expected_events = vec![&evidence.parent_event];
    expected_events.extend(evidence.generated_events.iter());
    for expected in expected_events {
        let row = sqlx::query(
            "SELECT rowid, *, typeof(internal_id) AS internal_id_type,
                    typeof(account_id) AS account_id_type,
                    typeof(workspace_id) AS workspace_id_type,
                    typeof(source) AS source_type,
                    typeof(source_id) AS source_id_type,
                    typeof(received_at) AS received_at_type,
                    typeof(event_id) AS event_id_type,
                    typeof(event_name) AS event_name_type,
                    typeof(event_data) AS event_data_type,
                    typeof(event_user) AS event_user_type,
                    typeof(event_v) AS event_v_type,
                    typeof(event_ts) AS event_ts_type
             FROM events WHERE rowid = ?",
        )
        .bind(expected.rowid)
        .fetch_optional(&mut *c)
        .await?
        .ok_or(StoreError::InvalidSource)?;
        if !same_event_snapshot(&event_snapshot_from_row(&row)?, expected) {
            return Err(StoreError::InvalidSource);
        }
    }

    let row = sqlx::query(
        "SELECT rowid, *, typeof(run_id) AS run_id_type,
                typeof(status) AS status_type,
                typeof(completed_step_count) AS completed_step_count_type,
                typeof(created_at) AS created_at_type,
                typeof(output) AS output_type
         FROM function_finishes WHERE rowid = ?",
    )
    .bind(evidence.finish.rowid)
    .fetch_optional(&mut *c)
    .await?
    .ok_or(StoreError::InvalidSource)?;
    if !same_finish_snapshot(&finish_snapshot_from_row(&row)?, &evidence.finish) {
        return Err(StoreError::InvalidSource);
    }
    Ok(())
}

// Explicit SQL/read profile for the COMPLETE retained decision set. This is
// not an outer-operation escaping guarantee. The future sole T2 writer must
// preflight bounded_bytes() before its atomic receipt/evidence commit; overflow
// leaves the terminal obligation pending/blocked, never truncated or rematched.
pub(crate) const MAX_MATCH_EVIDENCE_BYTES: usize = 4 * 1024 * 1024;
// Field framing plus the required 64-character configuration SHA alone exceed
// 128 bytes per decision. This count ceiling follows from the byte profile;
// it does not add a smaller arbitrary handler-count admission rule.
const MAX_MATCH_DECISIONS: usize = MAX_MATCH_EVIDENCE_BYTES / 128;
impl MatchEvidenceV1 {
    pub(crate) fn bounded_bytes(&self) -> Result<Vec<u8>, StoreError> {
        if self.v != 1
            || self.generated_events.len()
                > native_step_state::terminal::MAX_TERMINAL_GENERATED_EVENTS
            || self.matches.len() > MAX_MATCH_DECISIONS
        {
            return Err(StoreError::UnsupportedSource);
        }
        let mut writer = EvidenceWriter {
            bytes: Vec::new(),
            limit_hit: false,
        };
        if serde_json::to_writer(&mut writer, self).is_err() {
            return Err(if writer.limit_hit {
                StoreError::UnsupportedSource
            } else {
                StoreError::InvalidSource
            });
        }
        Ok(writer.bytes)
    }
    pub(crate) fn from_bounded_bytes(bytes: &[u8]) -> Result<Self, StoreError> {
        if bytes.len() > MAX_MATCH_EVIDENCE_BYTES {
            return Err(StoreError::UnsupportedSource);
        }
        let evidence: Self =
            serde_json::from_slice(bytes).map_err(|_| StoreError::InvalidSource)?;
        evidence.bounded_bytes()?;
        Ok(evidence)
    }
}

// Stop encoding before an oversized constructed decision set can allocate
// an unbounded output buffer. This is one codec, shared by reads and future T2.
struct EvidenceWriter {
    bytes: Vec<u8>,
    limit_hit: bool,
}
impl std::io::Write for EvidenceWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_MATCH_EVIDENCE_BYTES - self.bytes.len() {
            self.limit_hit = true;
            return Err(std::io::Error::other(
                "complete match evidence exceeds SQL/read profile",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct OriginalTerminalProof {
    original: OperationSnapshot,
    terminal_sha256: String,
    finished_at_ms: i64,
}
pub(crate) struct InternalSourceSnapshot {
    originals: Vec<OriginalTerminalProof>,
    #[cfg(test)]
    generated_receipts: Vec<crate::compact_terminal_evidence::GeneratedReceiptProofV2>,
}
// Private, non-deserializable native+SQL attestation. Retained solely inside the
// service trusted-facts owner; it is never an HTTP send or terminal writer permit.
pub(crate) struct TrustedInternalSource(());
impl InternalSourceSnapshot {
    #[cfg(test)]
    pub(crate) fn generated_receipt_proofs(
        &self,
    ) -> &[crate::compact_terminal_evidence::GeneratedReceiptProofV2] {
        &self.generated_receipts
    }

    pub(crate) async fn authenticate(
        &self,
        inspector: &mut OperationInspector,
    ) -> Result<TrustedInternalSource, StoreError> {
        for expected in &self.originals {
            let Ok(OperationInspection::Proven(proof)) = inspector
                .inspect_operation(expected.original.operation())
                .await
            else {
                return Err(StoreError::InvalidProof);
            };
            self.verify_proof(proof, expected)?;
        }
        Ok(TrustedInternalSource(()))
    }
    fn verify_proof(
        &self,
        proof: OperationProof,
        expected: &OriginalTerminalProof,
    ) -> Result<(), StoreError> {
        let original = &expected.original;
        if original.state() != operation_store::OperationState::Proven
            || original.revision() != 1
            || proof.operation() != original.operation()
            || proof.operation().envelope().kind != OperationKind::TerminalIntent
            || proof.result().terminal.as_ref().is_none_or(|t| {
                t.sha256 != expected.terminal_sha256 || t.finished_at_ms != expected.finished_at_ms
            })
        {
            return Err(StoreError::InvalidProof);
        }
        Ok(())
    }
}

pub(crate) async fn load(
    c: &mut SqliteConnection,
    s: &InternalSourceV2,
    payload: &str,
    outbox_id: i64,
) -> Result<InternalSourceSnapshot, StoreError> {
    load_member(c, s, payload, outbox_id, None).await
}

pub(crate) async fn load_source(
    c: &mut SqliteConnection,
    source: &ScheduleSource,
    payload: &str,
    outbox_id: i64,
) -> Result<InternalSourceSnapshot, StoreError> {
    match source {
        ScheduleSource::InternalV2(single) => load(c, single, payload, outbox_id).await,
        ScheduleSource::InternalBatchV4(batch) => load_batch(c, batch, payload, outbox_id).await,
        _ => Err(StoreError::InvalidSource),
    }
}

/// Opt-in, read-only loader for versioned internal source envelopes. It keeps
/// the active legacy loader unchanged while inspecting V2 singles and mixed
/// V1/V2 V4 members. Top-level public V1 and rerun V3 sources remain unsupported
/// here; public V4 members are skipped as in the active batch loader. It never
/// writes, rematches, or consults registrations.
pub(crate) async fn load_source_versioned(
    c: &mut SqliteConnection,
    payload: &str,
    outbox_id: i64,
) -> Result<InternalSourceSnapshot, StoreError> {
    let bad = || StoreError::InvalidSource;
    let versioned = ScheduleSource::from_bytes_versioned(payload.as_bytes()).map_err(|_| bad())?;
    if versioned.to_bytes().map_err(|_| bad())?.as_slice() != payload.as_bytes() {
        return Err(bad());
    }
    let wire: serde_json::Value = serde_json::from_slice(payload.as_bytes()).map_err(|_| bad())?;
    match wire.get("v").and_then(serde_json::Value::as_u64) {
        Some(2) => {
            let source =
                InternalSourceVersionedV2::from_bytes(payload.as_bytes(), &sha(payload.as_bytes()))
                    .map_err(|_| bad())?;
            #[cfg(test)]
            if matches!(
                &source.provenance,
                TerminalProvenanceWire::V2(provenance) if provenance.v == 2
            ) {
                return load_source_versioned_nested_for_test(c, payload, outbox_id).await;
            }
            load_member_versioned(c, &source, payload, outbox_id, None, None).await
        }
        Some(4) => {
            let source = native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
                payload.as_bytes(),
                &sha(payload.as_bytes()),
            )
            .map_err(|_| bad())?;
            load_batch_versioned(c, &source, payload, outbox_id).await
        }
        _ => Err(bad()),
    }
}

#[cfg(test)]
pub(crate) async fn load_source_versioned_nested_for_test(
    c: &mut SqliteConnection,
    payload: &str,
    outbox_id: i64,
) -> Result<InternalSourceSnapshot, StoreError> {
    let verified = Box::pin(verify_compact_parent_ancestry_nested_for_test(
        c,
        payload,
        outbox_id,
        MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2,
        false,
        &[],
    ))
    .await?;
    Ok(verified.snapshot)
}

#[cfg(test)]
pub(crate) async fn load_source_versioned_nested_with_generated_proofs_for_test(
    c: &mut SqliteConnection,
    payload: &str,
    outbox_id: i64,
    cached_proofs: &[crate::compact_terminal_evidence::GeneratedReceiptProofV2],
) -> Result<InternalSourceSnapshot, StoreError> {
    let bad = || StoreError::InvalidSource;
    let version = serde_json::from_slice::<serde_json::Value>(payload.as_bytes())
        .map_err(|_| bad())?
        .get("v")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(bad)?;
    if !matches!(version, 2 | 4) {
        return Err(StoreError::UnsupportedSource);
    }
    let verified = Box::pin(verify_compact_parent_ancestry_nested_for_test(
        c,
        payload,
        outbox_id,
        MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2,
        true,
        cached_proofs,
    ))
    .await?;
    Ok(verified.snapshot)
}

async fn validate_versioned_schedule_outbox(
    c: &mut SqliteConnection,
    identity: &native_step_state::RunIdentity,
    payload: &str,
    outbox_id: i64,
) -> Result<(), StoreError> {
    let bad = || StoreError::InvalidSource;
    let shape = sqlx::query(
        "SELECT typeof(payload) AS payload_type,
                octet_length(payload) AS payload_bytes,
                typeof(prepared_payload) AS witness_type,
                octet_length(prepared_payload) AS witness_bytes,
                typeof(account_id) AS account_type,
                octet_length(account_id) AS account_bytes,
                typeof(workspace_id) AS workspace_type,
                octet_length(workspace_id) AS workspace_bytes,
                typeof(dedupe_key) AS dedupe_type,
                octet_length(dedupe_key) AS dedupe_bytes,
                typeof(kind) AS kind_type,
                octet_length(kind) AS kind_bytes,
                octet_length(prepared_sha256) AS hash_bytes
         FROM native_outbox WHERE id=? LIMIT 2",
    )
    .bind(outbox_id)
    .fetch_all(&mut *c)
    .await?;
    if shape.len() != 1
        || shape[0].try_get::<String, _>("payload_type")? != "text"
        || shape[0].try_get::<i64, _>("payload_bytes")? != payload.len() as i64
        || shape[0].try_get::<String, _>("witness_type")? != "text"
        || !((1..=native_step_state::terminal::MAX_INTERNAL_WITNESS_BYTES as i64)
            .contains(&shape[0].try_get::<i64, _>("witness_bytes")?))
        || shape[0].try_get::<String, _>("account_type")? != "text"
        || shape[0].try_get::<Option<i64>, _>("account_bytes")? != Some(36)
        || shape[0].try_get::<String, _>("workspace_type")? != "text"
        || shape[0].try_get::<Option<i64>, _>("workspace_bytes")? != Some(36)
        || shape[0].try_get::<String, _>("dedupe_type")? != "text"
        || shape[0].try_get::<Option<i64>, _>("dedupe_bytes")? != Some(35)
        || shape[0].try_get::<String, _>("kind_type")? != "text"
        || shape[0].try_get::<Option<i64>, _>("kind_bytes")? != Some(12)
        || shape[0].try_get::<Option<i64>, _>("hash_bytes")? != Some(64)
    {
        return Err(bad());
    }
    let rows = sqlx::query(
        "SELECT account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256
         FROM native_outbox WHERE id=? AND kind='schedule_run' LIMIT 2",
    )
    .bind(outbox_id)
    .fetch_all(&mut *c)
    .await?;
    if rows.len() != 1
        || rows[0].try_get::<String, _>("account_id")? != identity.account_id
        || rows[0].try_get::<String, _>("workspace_id")? != identity.env_id
        || rows[0].try_get::<String, _>("dedupe_key")? != format!("schedule:{}", identity.run_id)
        || rows[0].try_get::<String, _>("payload")? != payload
    {
        return Err(bad());
    }
    let prepared_payload: String = rows[0].try_get("prepared_payload")?;
    let prepared_sha256: String = rows[0].try_get("prepared_sha256")?;
    let witness =
        PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
            .map_err(|_| bad())?;
    let versioned = ScheduleSource::from_bytes_versioned(payload.as_bytes()).map_err(|_| bad())?;
    if versioned.to_bytes().map_err(|_| bad())?.as_slice() != payload.as_bytes()
        || witness.source_digest() != sha(payload.as_bytes())
        || witness.run_id() != identity.run_id
    {
        return Err(bad());
    }
    Ok(())
}

async fn load_member_versioned(
    c: &mut SqliteConnection,
    source: &InternalSourceVersionedV2,
    payload: &str,
    outbox_id: i64,
    batch: Option<&BatchMemberContext<'_>>,
    validated_parent: Option<&ValidatedCompactParentV2>,
) -> Result<InternalSourceSnapshot, StoreError> {
    let bad = || StoreError::InvalidSource;
    let provenance = match &source.provenance {
        TerminalProvenanceWire::V2(provenance) if provenance.v == 2 => provenance,
        _ => return Err(bad()),
    };
    let parent_run = crate::run_status::ulid_bytes(&provenance.parent_run_id).ok_or_else(bad)?;
    let child_run = crate::run_status::ulid_bytes(&source.identity.run_id).ok_or_else(bad)?;
    let child_event = crate::run_status::ulid_bytes(&source.internal_event_id).ok_or_else(bad)?;
    let child_payload_matches = if let Some(batch) = batch {
        batch.identity.run_id == source.identity.run_id
            && batch.identity.function_id == source.identity.function_id
            && batch.identity.account_id == source.identity.account_id
            && batch.identity.env_id == source.identity.env_id
            && batch.identity.app_id == source.identity.app_id
            && batch.function_version == source.function.version
            && batch.member_internal_event_id == source.internal_event_id
            && batch.member_event_json == source.event_json
            && batch.member_parent_run_id == provenance.parent_run_id
            && batch.member_generated_index == provenance.generated_index
            && batch.member_provenance_internal_event_id == provenance.internal_event_id
    } else {
        source.to_bytes().map_err(|_| bad())?.as_slice() == payload.as_bytes()
    };
    if !child_payload_matches {
        return Err(bad());
    }

    validate_versioned_schedule_outbox(c, &source.identity, payload, outbox_id).await?;

    let owned_parent = if validated_parent.is_none() {
        Some(load_compact_parent_v2(c, &source.identity, provenance).await?)
    } else {
        None
    };
    let parent = validated_parent.or(owned_parent.as_ref()).ok_or_else(bad)?;
    if parent.run_id != parent_run {
        return Err(bad());
    }
    crate::compact_terminal_evidence::verify_v32_selected_match_provenance(
        &parent.terminal,
        &parent.receipt,
        provenance.generated_index,
        &source.identity.function_id,
        &source.provenance,
    )?;
    let selected = crate::compact_terminal_evidence::verify_v32_selected_match_in(
        c,
        &parent.terminal,
        &parent.receipt,
        provenance.generated_index,
        &source.identity.function_id,
    )
    .await?;
    let scheduled = match (&batch, &selected.decision.disposition) {
        (
            None,
            crate::compact_terminal_evidence::CompactMatchDispositionV2::Scheduled { scheduled },
        ) => Some(scheduled.as_ref()),
        (
            Some(batch),
            crate::compact_terminal_evidence::CompactMatchDispositionV2::BatchScheduled {
                scheduled,
            },
        ) if scheduled.batch_id == batch.batch_id => Some(&scheduled.scheduled),
        (
            Some(batch),
            crate::compact_terminal_evidence::CompactMatchDispositionV2::BatchHeld { batch_id },
        ) if batch_id == batch.batch_id => None,
        (
            Some(batch),
            crate::compact_terminal_evidence::CompactMatchDispositionV2::BatchStartedAndHeld {
                held_batch_id,
                ..
            },
        ) if held_batch_id == batch.batch_id => None,
        _ => return Err(bad()),
    };
    let scheduled_event = match batch {
        // A batched run is associated with its primary event; provenance still
        // binds the selected generated member below.
        Some(batch) => {
            crate::run_status::ulid_bytes(batch.primary_internal_event_id).ok_or_else(bad)?
        }
        None => child_event,
    };
    if selected.decision.app_id.as_deref() != Some(source.identity.app_id.as_str())
        || selected.decision.function_version != Some(source.function.version)
        || scheduled.is_some_and(|scheduled| {
            scheduled.run.run_id != child_run
                || scheduled.internal_event_id != scheduled_event
                || scheduled.outbox.id != outbox_id
                || scheduled.source_sha256 != sha(payload.as_bytes())
        })
        || selected.generated.generated_index != provenance.generated_index
        || selected.generated.internal_id != source.internal_event_id
        || selected.generated.internal_id != provenance.internal_event_id
        || selected.generated.external_id != provenance.external_event_id
        || selected.generated.delivery_event_json != source.event_json
        || selected.commitment.rowid != provenance.event_rowid
        || selected.commitment.internal_id != child_event
        || selected.commitment.external_id != provenance.external_event_id
    {
        return Err(bad());
    }

    let original = load_original_terminal_proof(
        c,
        &parent.run_id,
        parent.terminal.source(),
        parent.terminal.as_bytes(),
        parent.terminal.digest(),
        parent.terminal.finished_at_ms(),
    )
    .await?;
    #[cfg(test)]
    let generated_receipts = parent
        .receipt
        .generated_proof(parent.run_id)
        .into_iter()
        .collect();
    Ok(InternalSourceSnapshot {
        originals: original.into_iter().collect(),
        #[cfg(test)]
        generated_receipts,
    })
}

async fn load_compact_parent_v2(
    c: &mut SqliteConnection,
    child_identity: &native_step_state::RunIdentity,
    provenance: &native_step_state::terminal::TerminalProvenanceV2,
) -> Result<ValidatedCompactParentV2, StoreError> {
    let loaded = load_compact_parent_v2_inner(c, child_identity, provenance, false).await?;
    let receipt =
        crate::compact_terminal_evidence::validate_v32_compact_receipt_in(c, &loaded.terminal)
            .await?;
    Ok(ValidatedCompactParentV2 {
        run_id: loaded.run_id,
        terminal: loaded.terminal,
        receipt,
    })
}

async fn load_compact_parent_v2_inner(
    c: &mut SqliteConnection,
    child_identity: &native_step_state::RunIdentity,
    provenance: &native_step_state::terminal::TerminalProvenanceV2,
    allow_nested_internal_for_test: bool,
) -> Result<LoadedCompactParentV2, StoreError> {
    let bad = || StoreError::InvalidSource;
    let parent_run = crate::run_status::ulid_bytes(&provenance.parent_run_id).ok_or_else(bad)?;
    let finals = sqlx::query(
        "SELECT f.rowid, typeof(f.payload) AS payload_type,
                octet_length(f.payload) AS payload_bytes,
                a.receipt_rowid, a.legacy_unknown, a.sealed
         FROM native_finalizations f
         LEFT JOIN native_terminal_anchors a ON a.run_id=f.run_id
         WHERE f.run_id=? LIMIT 2",
    )
    .bind(parent_run.as_slice())
    .fetch_all(&mut *c)
    .await?;
    if finals.len() != 1
        || finals[0].try_get::<String, _>("payload_type")? != "text"
        || !((1..=native_step_state::terminal::MAX_TERMINAL_BYTES as i64)
            .contains(&finals[0].try_get::<i64, _>("payload_bytes")?))
        || finals[0].try_get::<Option<i64>, _>("receipt_rowid")?
            != Some(finals[0].try_get::<i64, _>("rowid")?)
        || finals[0].try_get::<Option<i64>, _>("legacy_unknown")? != Some(0)
        || finals[0].try_get::<Option<i64>, _>("sealed")? != Some(1)
    {
        return Err(bad());
    }
    let receipt_rowid: i64 = finals[0].try_get("rowid")?;
    let terminal_bytes: String =
        sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE rowid=? AND run_id=?")
            .bind(receipt_rowid)
            .bind(parent_run.as_slice())
            .fetch_one(&mut *c)
            .await?;
    let terminal_json: serde_json::Value =
        serde_json::from_str(&terminal_bytes).map_err(|_| bad())?;
    let facts: operation::SourceFacts =
        serde_json::from_value(terminal_json.get("source").cloned().ok_or_else(bad)?)
            .map_err(|_| bad())?;
    if facts.run_id != parent_run
        || !matches!(
            &facts.authority,
            operation::SourceAuthority::Schedule { outbox_id }
                if *outbox_id == provenance.parent_outbox_id
        )
        || facts.source_sha256 != sha(facts.source_payload.as_bytes())
        || facts.source_sha256 != provenance.parent_source_sha256
        || facts.schedule_sha256 != provenance.parent_schedule_sha256
    {
        return Err(bad());
    }
    let parent_source =
        ScheduleSource::from_bytes_versioned(facts.source_payload.as_bytes()).map_err(|_| bad())?;
    if parent_source.to_bytes().map_err(|_| bad())?.as_slice() != facts.source_payload.as_bytes() {
        return Err(bad());
    }
    let parent_source_version =
        serde_json::from_slice::<serde_json::Value>(facts.source_payload.as_bytes())
            .map_err(|_| bad())?
            .get("v")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(bad)?;
    if matches!(parent_source_version, 2 | 4) && !allow_nested_internal_for_test {
        // Production keeps one lifecycle level. The bounded cfg(test) walker
        // opts into versioned V2/V4 parents without changing active dispatch.
        return Err(bad());
    }
    if !matches!(parent_source_version, 1 | 2 | 4) {
        return Err(StoreError::UnsupportedSource);
    }
    let parent_witness_limit = if parent_source_version == 1 {
        native_step_state::schedule::MAX_WITNESS_BYTES
    } else {
        native_step_state::terminal::MAX_INTERNAL_WITNESS_BYTES
    };
    if parent_source.identity().run_id != provenance.parent_run_id
        || parent_source.identity().account_id != child_identity.account_id
        || parent_source.identity().env_id != child_identity.env_id
    {
        return Err(bad());
    }

    let parent_outbox = sqlx::query(
        "SELECT
                typeof(payload) AS payload_type,
                octet_length(payload) AS payload_bytes,
                typeof(prepared_payload) AS witness_type,
                octet_length(prepared_payload) AS witness_bytes,
                octet_length(account_id) AS account_bytes,
                octet_length(workspace_id) AS workspace_bytes,
                octet_length(prepared_sha256) AS hash_bytes
         FROM native_outbox WHERE id=? AND kind='schedule_run' LIMIT 2",
    )
    .bind(provenance.parent_outbox_id)
    .fetch_all(&mut *c)
    .await?;
    if parent_outbox.len() != 1
        || parent_outbox[0].try_get::<String, _>("payload_type")? != "text"
        || parent_outbox[0].try_get::<i64, _>("payload_bytes")? != facts.source_payload.len() as i64
        || parent_outbox[0].try_get::<String, _>("witness_type")? != "text"
        || !((1..=parent_witness_limit as i64)
            .contains(&parent_outbox[0].try_get::<i64, _>("witness_bytes")?))
        || parent_outbox[0].try_get::<Option<i64>, _>("account_bytes")? != Some(36)
        || parent_outbox[0].try_get::<Option<i64>, _>("workspace_bytes")? != Some(36)
        || parent_outbox[0].try_get::<Option<i64>, _>("hash_bytes")? != Some(64)
    {
        return Err(bad());
    }
    let parent_outbox = sqlx::query(
        "SELECT account_id,workspace_id,payload,prepared_payload,prepared_sha256
         FROM native_outbox WHERE id=? AND kind='schedule_run' LIMIT 2",
    )
    .bind(provenance.parent_outbox_id)
    .fetch_all(&mut *c)
    .await?;
    if parent_outbox.len() != 1
        || parent_outbox[0].try_get::<String, _>("account_id")? != child_identity.account_id
        || parent_outbox[0].try_get::<String, _>("workspace_id")? != child_identity.env_id
        || parent_outbox[0].try_get::<String, _>("payload")? != facts.source_payload
        || parent_outbox[0].try_get::<String, _>("prepared_sha256")?
            != provenance.parent_schedule_sha256
    {
        return Err(bad());
    }
    let prepared_payload: String = parent_outbox[0].try_get("prepared_payload")?;
    let prepared_sha256: String = parent_outbox[0].try_get("prepared_sha256")?;
    let witness =
        PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
            .map_err(|_| bad())?;
    if witness.source_digest() != sha(facts.source_payload.as_bytes())
        || witness.source_digest() != facts.source_sha256
        || witness.run_id() != parent_source.identity().run_id
    {
        return Err(bad());
    }
    if parent_source_version == 4 {
        let queue_item: native_step_state::queue_item::QueueItem =
            serde_json::from_str(witness.queue_item()).map_err(|_| bad())?;
        if queue_item.data.identifier.event_ids != parent_source.internal_event_ids() {
            return Err(bad());
        }
    }
    let binding =
        TerminalBinding::from_data(facts, witness.metadata().get("id").ok_or_else(bad)?.clone())
            .map_err(|_| bad())?;
    let terminal = TerminalPayloadView::from_bytes(
        terminal_bytes.as_bytes(),
        &provenance.terminal_sha256,
        &binding,
    )
    .map_err(|_| bad())?;
    if terminal.version() != 2
        || terminal.source().run_id != parent_run
        || terminal.source().source_sha256 != provenance.parent_source_sha256
        || terminal.source().schedule_sha256 != provenance.parent_schedule_sha256
        || !matches!(
            &terminal.source().authority,
            operation::SourceAuthority::Schedule { outbox_id }
                if *outbox_id == provenance.parent_outbox_id
        )
        || terminal.status() != provenance.status
    {
        return Err(bad());
    }
    Ok(LoadedCompactParentV2 {
        run_id: parent_run,
        terminal,
    })
}

#[cfg(test)]
const MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2: usize = 8;

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct VerifiedCompactParentEdgeV2 {
    pub child_run_id: String,
    pub parent_run_id: String,
    pub parent_terminal_sha256: String,
    pub parent_status: String,
    pub generated_index: u16,
    pub event_rowid: i64,
    pub external_event_id: String,
    pub internal_event_id: String,
    pub function_id: String,
    pub selected_run_id: [u8; 16],
    pub selected_outbox_id: i64,
    pub provenance_version: u8,
    pub member_index: usize,
}

#[cfg(test)]
#[derive(Clone)]
struct OwnedBatchMemberContextV4 {
    identity: native_step_state::RunIdentity,
    function_version: u32,
    batch_id: String,
    primary_internal_event_id: String,
    member_internal_event_id: String,
    member_event_json: String,
    member_parent_run_id: String,
    member_generated_index: u16,
    member_provenance_internal_event_id: String,
}

#[cfg(test)]
impl OwnedBatchMemberContextV4 {
    fn as_borrowed(&self) -> BatchMemberContext<'_> {
        BatchMemberContext {
            identity: &self.identity,
            function_version: self.function_version,
            batch_id: &self.batch_id,
            primary_internal_event_id: &self.primary_internal_event_id,
            member_internal_event_id: &self.member_internal_event_id,
            member_event_json: &self.member_event_json,
            member_parent_run_id: &self.member_parent_run_id,
            member_generated_index: self.member_generated_index,
            member_provenance_internal_event_id: &self.member_provenance_internal_event_id,
            versioned_source: true,
        }
    }
}

#[cfg(test)]
#[derive(Clone)]
struct CompactAncestryMemberV2 {
    source: InternalSourceVersionedV2,
    legacy_source: Option<InternalSourceV2>,
    batch: Option<OwnedBatchMemberContextV4>,
    member_index: usize,
}

#[cfg(test)]
enum CompactAncestrySourceV2 {
    Single(InternalSourceVersionedV2),
    Batch(native_step_state::terminal::InternalScheduleBatchVersionedV4),
}

#[cfg(test)]
struct CompactAncestryFrameV2 {
    run_id: [u8; 16],
    source: CompactAncestrySourceV2,
    payload: String,
    outbox_id: i64,
    members: Vec<CompactAncestryMemberV2>,
    next_member: usize,
}

#[cfg(test)]
struct VerifiedCompactAncestryV2 {
    edges: Vec<VerifiedCompactParentEdgeV2>,
    snapshot: InternalSourceSnapshot,
}

#[cfg(test)]
fn check_compact_ancestry_edge_budget_v2_for_test(
    edge_count: usize,
    edge_budget: usize,
) -> Result<(), StoreError> {
    if edge_budget == 0
        || edge_budget > MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2
        || edge_count >= edge_budget
    {
        return Err(StoreError::UnsupportedSource);
    }
    Ok(())
}

#[cfg(test)]
fn check_compact_ancestry_parent_step_v2_for_test(
    seen_runs: &mut HashSet<[u8; 16]>,
    parent_run: [u8; 16],
    edge_count: usize,
    edge_budget: usize,
) -> Result<(), StoreError> {
    if edge_budget == 0
        || edge_budget > MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2
        || edge_count >= edge_budget
    {
        return Err(StoreError::UnsupportedSource);
    }
    if !seen_runs.insert(parent_run) {
        return Err(StoreError::InvalidSource);
    }
    Ok(())
}

#[cfg(test)]
fn compact_ancestry_should_expand_v2_for_test(
    active_runs: &HashSet<[u8; 16]>,
    completed_runs: &HashSet<[u8; 16]>,
    parent_run: [u8; 16],
) -> Result<bool, StoreError> {
    if active_runs.contains(&parent_run) {
        return Err(StoreError::InvalidSource);
    }
    Ok(!completed_runs.contains(&parent_run))
}

#[cfg(test)]
fn compact_parent_source_version_v2_for_test(version: u64) -> Result<bool, StoreError> {
    match version {
        1 => Ok(false),
        2 => Ok(true),
        4 => Ok(true),
        _ => Err(StoreError::UnsupportedSource),
    }
}

/// Nested V2 schedules are created by the direct matcher. Keep the starting
/// source bound to its exact direct owner, and reject journal intents that could
/// only belong to the legacy owner path.
#[cfg(test)]
async fn validate_compact_v2_child_owner(
    c: &mut SqliteConnection,
    identity: &native_step_state::RunIdentity,
    outbox_id: i64,
) -> Result<(), StoreError> {
    let bad = || StoreError::InvalidSource;
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT owner FROM native_run_owners WHERE run_id = ? AND outbox_id = ?",
    )
    .bind(&identity.run_id)
    .bind(outbox_id)
    .fetch_optional(&mut *c)
    .await?;
    if owner.as_deref() != Some("direct") {
        return Err(bad());
    }
    let run_id = crate::run_status::ulid_bytes(&identity.run_id).ok_or_else(bad)?;
    let unexpected_intent: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM native_operation_intents WHERE run_id = ?)",
    )
    .bind(run_id.as_slice())
    .fetch_one(&mut *c)
    .await?;
    if unexpected_intent != 0 {
        return Err(bad());
    }
    Ok(())
}

#[cfg(test)]
async fn validate_compact_batch_child_owner_v4_for_test(
    c: &mut SqliteConnection,
    identity: &native_step_state::RunIdentity,
    outbox_id: i64,
) -> Result<(), StoreError> {
    let bad = || StoreError::InvalidSource;
    let run_id = crate::run_status::ulid_bytes(&identity.run_id).ok_or_else(bad)?;
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT owner FROM native_run_owners WHERE run_id = ? AND outbox_id = ?",
    )
    .bind(&identity.run_id)
    .bind(outbox_id)
    .fetch_optional(&mut *c)
    .await?;
    if !matches!(owner.as_deref(), Some("direct" | "legacy")) {
        return Err(bad());
    }
    let terminal_intent_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_operation_intents WHERE run_id = ? AND kind = 'terminal_intent'",
    )
    .bind(run_id.as_slice())
    .fetch_one(&mut *c)
    .await?;
    if terminal_intent_count != 0 {
        return Err(bad());
    }
    Ok(())
}

#[cfg(test)]
fn single_legacy_v1_from_versioned(source: &InternalSourceVersionedV2) -> Option<InternalSourceV2> {
    let TerminalProvenanceWire::V1(provenance) = &source.provenance else {
        return None;
    };
    Some(InternalSourceV2 {
        v: source.v,
        identity: source.identity.clone(),
        internal_event_id: source.internal_event_id.clone(),
        function: source.function.clone(),
        event_json: source.event_json.clone(),
        received_at_ms: source.received_at_ms,
        scheduled_at_ms: source.scheduled_at_ms,
        provenance: provenance.clone(),
    })
}

#[cfg(test)]
fn compact_ancestry_members_for_test(
    source: &CompactAncestrySourceV2,
) -> Result<Vec<CompactAncestryMemberV2>, StoreError> {
    let bad = || StoreError::InvalidSource;
    match source {
        CompactAncestrySourceV2::Single(source) => {
            match &source.provenance {
                TerminalProvenanceWire::V1(provenance) if provenance.v == 1 => {}
                TerminalProvenanceWire::V2(provenance) if provenance.v == 2 => {}
                _ => return Err(bad()),
            }
            Ok(vec![CompactAncestryMemberV2 {
                source: source.clone(),
                legacy_source: single_legacy_v1_from_versioned(source),
                batch: None,
                member_index: 0,
            }])
        }
        CompactAncestrySourceV2::Batch(source) => {
            let schedule = &source.schedule;
            let batch = schedule.batch.as_ref().ok_or_else(bad)?;
            if source.members.len() != batch.events.len().saturating_add(1) {
                return Err(bad());
            }
            let mut members = Vec::new();
            for (index, member) in source.members.iter().enumerate() {
                let member_internal_event_id = if index == 0 {
                    schedule.internal_event_id.as_str()
                } else {
                    batch
                        .events
                        .get(index - 1)
                        .ok_or_else(bad)?
                        .internal_event_id
                        .as_str()
                };
                match (&member.event_json, &member.provenance) {
                    (None, None) => continue,
                    (Some(event_json), Some(provenance)) => {
                        match provenance {
                            TerminalProvenanceWire::V1(provenance) if provenance.v == 1 => {}
                            TerminalProvenanceWire::V2(provenance) if provenance.v == 2 => {}
                            _ => return Err(bad()),
                        }
                        let versioned = InternalSourceVersionedV2 {
                            v: 2,
                            identity: schedule.identity.clone(),
                            internal_event_id: member_internal_event_id.to_owned(),
                            function: schedule.function.clone(),
                            event_json: event_json.clone(),
                            received_at_ms: schedule.received_at_ms,
                            scheduled_at_ms: schedule.scheduled_at_ms,
                            provenance: provenance.clone(),
                        };
                        let provenance_parts = match provenance {
                            TerminalProvenanceWire::V1(provenance) => (
                                provenance.parent_run_id.as_str(),
                                u16::from(provenance.generated_index),
                                provenance.internal_event_id.as_str(),
                            ),
                            TerminalProvenanceWire::V2(provenance) => (
                                provenance.parent_run_id.as_str(),
                                provenance.generated_index,
                                provenance.internal_event_id.as_str(),
                            ),
                        };
                        let batch_context = OwnedBatchMemberContextV4 {
                            identity: schedule.identity.clone(),
                            function_version: schedule.function.version,
                            batch_id: batch.id.clone(),
                            primary_internal_event_id: schedule.internal_event_id.clone(),
                            member_internal_event_id: member_internal_event_id.to_owned(),
                            member_event_json: event_json.clone(),
                            member_parent_run_id: provenance_parts.0.to_owned(),
                            member_generated_index: provenance_parts.1,
                            member_provenance_internal_event_id: provenance_parts.2.to_owned(),
                        };
                        members.push(CompactAncestryMemberV2 {
                            legacy_source: single_legacy_v1_from_versioned(&versioned),
                            source: versioned,
                            batch: Some(batch_context),
                            member_index: index,
                        });
                    }
                    _ => return Err(bad()),
                }
            }
            Ok(members)
        }
    }
}

#[cfg(test)]
async fn validate_versioned_batch_source_outbox_for_test(
    c: &mut SqliteConnection,
    source: &native_step_state::terminal::InternalScheduleBatchVersionedV4,
    payload: &str,
    outbox_id: i64,
) -> Result<(), StoreError> {
    let bad = || StoreError::InvalidSource;
    if source.to_bytes().map_err(|_| bad())?.as_slice() != payload.as_bytes() {
        return Err(bad());
    }
    let schedule = &source.schedule;
    let batch = schedule.batch.as_ref().ok_or_else(bad)?;
    if source.members.len() != batch.events.len().saturating_add(1) {
        return Err(bad());
    }
    validate_versioned_schedule_outbox(c, &schedule.identity, payload, outbox_id).await?;
    let row = sqlx::query(
        "SELECT prepared_payload,prepared_sha256 FROM native_outbox
         WHERE id=? AND kind='schedule_run' LIMIT 2",
    )
    .bind(outbox_id)
    .fetch_all(&mut *c)
    .await?;
    if row.len() != 1 {
        return Err(bad());
    }
    let prepared_payload: String = row[0].try_get("prepared_payload")?;
    let prepared_sha256: String = row[0].try_get("prepared_sha256")?;
    let witness =
        PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
            .map_err(|_| bad())?;
    let queue_item: native_step_state::queue_item::QueueItem =
        serde_json::from_str(witness.queue_item()).map_err(|_| bad())?;
    let mut expected_event_ids = Vec::new();
    for internal_event_id in std::iter::once(schedule.internal_event_id.as_str()).chain(
        batch
            .events
            .iter()
            .map(|event| event.internal_event_id.as_str()),
    ) {
        if !expected_event_ids
            .iter()
            .any(|expected| expected == internal_event_id)
        {
            expected_event_ids.push(internal_event_id.to_owned());
        }
    }
    if queue_item.data.identifier.event_ids != expected_event_ids
        || witness.source_digest() != sha(payload.as_bytes())
        || witness.run_id() != schedule.identity.run_id
    {
        return Err(bad());
    }
    let child_run = crate::run_status::ulid_bytes(&schedule.identity.run_id).ok_or_else(bad)?;
    let primary_event =
        crate::run_status::ulid_bytes(&schedule.internal_event_id).ok_or_else(bad)?;
    let batch_id = crate::run_status::ulid_bytes(&batch.id).ok_or_else(bad)?;
    let runs = sqlx::query(
        "SELECT f.run_id,f.function_id,f.function_version,f.trigger_type,f.event_id,
                f.batch_id,f.workspace_id,n.run_id AS native_run,n.function_id AS native_function,
                n.event_internal_id
         FROM function_runs f JOIN native_run_status n ON n.run_id=f.run_id
         WHERE f.run_id=? LIMIT 2",
    )
    .bind(child_run.as_slice())
    .fetch_all(&mut *c)
    .await?;
    if runs.len() != 1
        || runs[0].try_get::<Vec<u8>, _>("run_id")? != child_run
        || runs[0].try_get::<Vec<u8>, _>("native_run")? != child_run
        || runs[0].try_get::<String, _>("function_id")? != schedule.identity.function_id
        || runs[0].try_get::<String, _>("native_function")? != schedule.identity.function_id
        || runs[0].try_get::<i64, _>("function_version")? != i64::from(schedule.function.version)
        || runs[0].try_get::<String, _>("trigger_type")? != "event"
        || runs[0].try_get::<Vec<u8>, _>("event_id")? != primary_event
        || runs[0].try_get::<Vec<u8>, _>("event_internal_id")? != primary_event
        || runs[0].try_get::<Option<Vec<u8>>, _>("batch_id")? != Some(batch_id.to_vec())
        || runs[0].try_get::<String, _>("workspace_id")? != schedule.identity.env_id
    {
        return Err(bad());
    }
    Ok(())
}

#[cfg(test)]
async fn compact_ancestry_frame_for_test(
    c: &mut SqliteConnection,
    payload: &str,
    outbox_id: i64,
) -> Result<CompactAncestryFrameV2, StoreError> {
    use native_step_state::terminal::InternalSourceVersionedV2;

    let bad = || StoreError::InvalidSource;
    let version = serde_json::from_slice::<serde_json::Value>(payload.as_bytes())
        .map_err(|_| bad())?
        .get("v")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(bad)?;
    let source = match version {
        2 => {
            let source =
                InternalSourceVersionedV2::from_bytes(payload.as_bytes(), &sha(payload.as_bytes()))
                    .map_err(|_| bad())?;
            validate_versioned_schedule_outbox(c, &source.identity, payload, outbox_id).await?;
            CompactAncestrySourceV2::Single(source)
        }
        4 => {
            let source = native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
                payload.as_bytes(),
                &sha(payload.as_bytes()),
            )
            .map_err(|_| bad())?;
            validate_versioned_batch_source_outbox_for_test(c, &source, payload, outbox_id).await?;
            CompactAncestrySourceV2::Batch(source)
        }
        1 => return Err(StoreError::UnsupportedSource),
        _ => return Err(StoreError::UnsupportedSource),
    };
    let run_id = match &source {
        CompactAncestrySourceV2::Single(source) => {
            crate::run_status::ulid_bytes(&source.identity.run_id).ok_or_else(bad)?
        }
        CompactAncestrySourceV2::Batch(source) => {
            crate::run_status::ulid_bytes(&source.schedule.identity.run_id).ok_or_else(bad)?
        }
    };
    Ok(CompactAncestryFrameV2 {
        run_id,
        members: compact_ancestry_members_for_test(&source)?,
        source,
        payload: payload.to_owned(),
        outbox_id,
        next_member: 0,
    })
}

#[cfg(test)]
fn compact_ancestry_source_run_for_test(
    source: &native_step_state::schedule::VersionedScheduleSource,
) -> Result<[u8; 16], StoreError> {
    crate::run_status::ulid_bytes(source.identity().run_id.as_str())
        .ok_or(StoreError::InvalidSource)
}

/// Test-only, iterative lineage verifier. It checks V2 singles and every
/// internal member of V4 batches. Ancestor receipts are cached only after the
/// source node has been completely expanded; a cached receipt still verifies
/// every incoming member edge independently.
#[cfg(test)]
async fn verify_compact_parent_ancestry_nested_for_test(
    c: &mut SqliteConnection,
    child_source_payload: &str,
    child_outbox_id: i64,
    edge_budget: usize,
    require_initial_direct_owner: bool,
    cached_proofs: &[crate::compact_terminal_evidence::GeneratedReceiptProofV2],
) -> Result<VerifiedCompactAncestryV2, StoreError> {
    use crate::compact_terminal_evidence::{
        CompactMatchDispositionV2, verify_v32_selected_match_in,
        verify_v32_selected_match_provenance,
    };
    use native_step_state::schedule::VersionedScheduleSource;

    let bad = || StoreError::InvalidSource;
    if edge_budget == 0 || edge_budget > MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2 {
        return Err(StoreError::UnsupportedSource);
    }
    let initial_source =
        VersionedScheduleSource::from_bytes(child_source_payload.as_bytes()).map_err(|_| bad())?;
    if initial_source.to_bytes().map_err(|_| bad())?.as_slice() != child_source_payload.as_bytes() {
        return Err(bad());
    }
    let initial_run = compact_ancestry_source_run_for_test(&initial_source)?;
    let initial_version =
        serde_json::from_slice::<serde_json::Value>(child_source_payload.as_bytes())
            .map_err(|_| bad())?
            .get("v")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(bad)?;
    if !matches!(initial_version, 2 | 4) {
        return Err(StoreError::UnsupportedSource);
    }
    let root_frame =
        compact_ancestry_frame_for_test(c, child_source_payload, child_outbox_id).await?;
    let mut frames = vec![root_frame];
    let mut active_runs = HashSet::from([initial_run]);
    let mut completed_runs = HashSet::new();
    let mut receipts = HashMap::<[u8; 16], ValidatedCompactParentV2>::new();
    let mut edge_count = 0_usize;
    let mut edges = Vec::new();
    let mut originals = Vec::new();
    let mut generated_receipts = Vec::new();

    if require_initial_direct_owner {
        match &frames[0].source {
            CompactAncestrySourceV2::Single(source) => {
                validate_compact_v2_child_owner(c, &source.identity, child_outbox_id).await?;
            }
            CompactAncestrySourceV2::Batch(source) => {
                validate_compact_batch_child_owner_v4_for_test(
                    c,
                    &source.schedule.identity,
                    child_outbox_id,
                )
                .await?;
            }
        }
    }

    while !frames.is_empty() {
        let frame_done = frames
            .last()
            .is_some_and(|frame| frame.next_member >= frame.members.len());
        if frame_done {
            let frame = frames.pop().ok_or_else(bad)?;
            active_runs.remove(&frame.run_id);
            completed_runs.insert(frame.run_id);
            continue;
        }
        check_compact_ancestry_edge_budget_v2_for_test(edge_count, edge_budget)?;
        edge_count = edge_count
            .checked_add(1)
            .ok_or(StoreError::UnsupportedSource)?;
        let member = {
            let frame = frames.last_mut().ok_or_else(bad)?;
            let member = frame
                .members
                .get(frame.next_member)
                .cloned()
                .ok_or_else(bad)?;
            frame.next_member += 1;
            member
        };
        let (payload, outbox_id, child_run_id) = {
            let frame = frames.last().ok_or_else(bad)?;
            (frame.payload.clone(), frame.outbox_id, frame.run_id)
        };
        let child_identity = member.source.identity.clone();
        let context = member
            .batch
            .as_ref()
            .map(OwnedBatchMemberContextV4::as_borrowed);
        match &member.source.provenance {
            TerminalProvenanceWire::V1(provenance) => {
                let parent_run =
                    crate::run_status::ulid_bytes(&provenance.parent_run_id).ok_or_else(bad)?;
                compact_ancestry_should_expand_v2_for_test(
                    &active_runs,
                    &completed_runs,
                    parent_run,
                )?;
                let source = member.legacy_source.as_ref().ok_or_else(bad)?;
                let loaded = load_member(c, source, &payload, outbox_id, context.as_ref()).await?;
                originals.extend(loaded.originals);
                edges.push(VerifiedCompactParentEdgeV2 {
                    child_run_id: crate::intake::ulid_string(&child_run_id),
                    parent_run_id: provenance.parent_run_id.clone(),
                    parent_terminal_sha256: provenance.terminal_sha256.clone(),
                    parent_status: provenance.status.as_str().to_owned(),
                    generated_index: u16::from(provenance.generated_index),
                    event_rowid: provenance.event_rowid,
                    external_event_id: provenance.external_event_id.clone(),
                    internal_event_id: provenance.internal_event_id.clone(),
                    function_id: child_identity.function_id.clone(),
                    selected_run_id: child_run_id,
                    selected_outbox_id: outbox_id,
                    provenance_version: 1,
                    member_index: member.member_index,
                });
            }
            TerminalProvenanceWire::V2(provenance) => {
                let parent_run =
                    crate::run_status::ulid_bytes(&provenance.parent_run_id).ok_or_else(bad)?;
                let expand_parent = compact_ancestry_should_expand_v2_for_test(
                    &active_runs,
                    &completed_runs,
                    parent_run,
                )?;
                if let std::collections::hash_map::Entry::Vacant(entry) = receipts.entry(parent_run)
                {
                    let loaded = Box::pin(load_compact_parent_v2_inner(
                        c,
                        &child_identity,
                        provenance,
                        true,
                    ))
                    .await?;
                    let cached_proof = cached_proofs
                        .iter()
                        .find(|proof| proof.matches_run(&parent_run));
                    let receipt = crate::compact_terminal_evidence::validate_v32_compact_receipt_nested_with_proof_for_test_in(
                        c,
                        &loaded.terminal,
                        cached_proof,
                    )
                    .await?;
                    let parent = ValidatedCompactParentV2 {
                        run_id: loaded.run_id,
                        terminal: loaded.terminal,
                        receipt,
                    };
                    if parent.run_id != parent_run {
                        return Err(bad());
                    }
                    if let Some(proof) = parent.receipt.generated_proof(parent.run_id) {
                        generated_receipts.push(proof);
                    }
                    entry.insert(parent);
                }
                let (parent, selected) = {
                    let parent = receipts.get(&parent_run).ok_or_else(bad)?;
                    verify_v32_selected_match_provenance(
                        &parent.terminal,
                        &parent.receipt,
                        provenance.generated_index,
                        &child_identity.function_id,
                        &member.source.provenance,
                    )?;
                    let selected = verify_v32_selected_match_in(
                        c,
                        &parent.terminal,
                        &parent.receipt,
                        provenance.generated_index,
                        &child_identity.function_id,
                    )
                    .await?;
                    (parent, selected)
                };
                let loaded = load_member_versioned(
                    c,
                    &member.source,
                    &payload,
                    outbox_id,
                    context.as_ref(),
                    Some(parent),
                )
                .await?;
                originals.extend(loaded.originals);
                let selected_schedule = match &selected.decision.disposition {
                    CompactMatchDispositionV2::Scheduled { scheduled } => Some(scheduled.as_ref()),
                    CompactMatchDispositionV2::BatchScheduled { scheduled } => context
                        .as_ref()
                        .filter(|context| context.batch_id == scheduled.batch_id)
                        .map(|_| &scheduled.scheduled),
                    CompactMatchDispositionV2::BatchHeld { batch_id }
                        if context
                            .as_ref()
                            .is_some_and(|context| context.batch_id == *batch_id) =>
                    {
                        None
                    }
                    CompactMatchDispositionV2::BatchStartedAndHeld { held_batch_id, .. }
                        if context
                            .as_ref()
                            .is_some_and(|context| context.batch_id == *held_batch_id) =>
                    {
                        None
                    }
                    _ => return Err(bad()),
                };
                if selected.generated.generated_index != provenance.generated_index
                    || selected.commitment.generated_index != provenance.generated_index
                    || selected.generated.internal_id != member.source.internal_event_id
                    || selected.generated.external_id != provenance.external_event_id
                    || selected.generated.delivery_event_json != member.source.event_json
                    || selected.commitment.rowid != provenance.event_rowid
                    || selected.commitment.internal_id
                        != crate::run_status::ulid_bytes(&member.source.internal_event_id)
                            .ok_or_else(bad)?
                    || selected.commitment.external_id != provenance.external_event_id
                {
                    return Err(bad());
                }
                let selected_run_id =
                    selected_schedule.map_or(child_run_id, |scheduled| scheduled.run.run_id);
                let selected_outbox_id =
                    selected_schedule.map_or(outbox_id, |scheduled| scheduled.outbox.id);
                let edge = VerifiedCompactParentEdgeV2 {
                    child_run_id: crate::intake::ulid_string(&child_run_id),
                    parent_run_id: provenance.parent_run_id.clone(),
                    parent_terminal_sha256: provenance.terminal_sha256.clone(),
                    parent_status: provenance.status.as_str().to_owned(),
                    generated_index: provenance.generated_index,
                    event_rowid: provenance.event_rowid,
                    external_event_id: provenance.external_event_id.clone(),
                    internal_event_id: provenance.internal_event_id.clone(),
                    function_id: child_identity.function_id.clone(),
                    selected_run_id,
                    selected_outbox_id,
                    provenance_version: 2,
                    member_index: member.member_index,
                };
                edges.push(edge);

                if expand_parent {
                    let parent_payload = parent.terminal.source().source_payload.clone();
                    let parent_version =
                        serde_json::from_slice::<serde_json::Value>(parent_payload.as_bytes())
                            .map_err(|_| bad())?
                            .get("v")
                            .and_then(serde_json::Value::as_u64)
                            .ok_or_else(bad)?;
                    if compact_parent_source_version_v2_for_test(parent_version)? {
                        let parent_source =
                            VersionedScheduleSource::from_bytes(parent_payload.as_bytes())
                                .map_err(|_| bad())?;
                        if parent_source.to_bytes().map_err(|_| bad())?.as_slice()
                            != parent_payload.as_bytes()
                            || compact_ancestry_source_run_for_test(&parent_source)? != parent_run
                        {
                            return Err(bad());
                        }
                        let parent_outbox_id = match &parent.terminal.source().authority {
                            operation::SourceAuthority::Schedule { outbox_id }
                                if *outbox_id > 0 =>
                            {
                                *outbox_id
                            }
                            _ => return Err(bad()),
                        };
                        let frame =
                            compact_ancestry_frame_for_test(c, &parent_payload, parent_outbox_id)
                                .await?;
                        active_runs.insert(parent_run);
                        frames.push(frame);
                    } else {
                        completed_runs.insert(parent_run);
                    }
                }
            }
        }
    }
    Ok(VerifiedCompactAncestryV2 {
        edges,
        snapshot: InternalSourceSnapshot {
            originals,
            generated_receipts,
        },
    })
}

#[cfg(test)]
pub(crate) async fn verify_compact_parent_ancestry_v2_for_test(
    c: &mut SqliteConnection,
    child_source_payload: &str,
    child_outbox_id: i64,
    edge_budget: usize,
) -> Result<Vec<VerifiedCompactParentEdgeV2>, StoreError> {
    let verified = Box::pin(verify_compact_parent_ancestry_nested_for_test(
        c,
        child_source_payload,
        child_outbox_id,
        edge_budget,
        true,
        &[],
    ))
    .await?;
    Ok(verified.edges)
}

#[cfg(test)]
pub(crate) async fn verify_compact_parent_ancestry_v4_for_test(
    c: &mut SqliteConnection,
    child_source_payload: &str,
    child_outbox_id: i64,
    edge_budget: usize,
) -> Result<Vec<VerifiedCompactParentEdgeV2>, StoreError> {
    let version = serde_json::from_slice::<serde_json::Value>(child_source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?
        .get("v")
        .and_then(serde_json::Value::as_u64)
        .ok_or(StoreError::InvalidSource)?;
    if version != 4 {
        return Err(StoreError::UnsupportedSource);
    }
    let verified = Box::pin(verify_compact_parent_ancestry_nested_for_test(
        c,
        child_source_payload,
        child_outbox_id,
        edge_budget,
        true,
        &[],
    ))
    .await?;
    Ok(verified.edges)
}

pub(crate) async fn load_batch(
    c: &mut SqliteConnection,
    source: &native_step_state::terminal::InternalScheduleBatchV4,
    payload: &str,
    outbox_id: i64,
) -> Result<InternalSourceSnapshot, StoreError> {
    let bad = || StoreError::InvalidSource;
    let _validated_batch = ValidatedInternalBatch::new(source, payload)?;
    let batch = source.schedule.batch.as_ref().ok_or_else(bad)?;
    let child_id =
        crate::run_status::ulid_bytes(&source.schedule.identity.run_id).ok_or_else(bad)?;
    let child_outbox = sqlx::query(
        "SELECT account_id,workspace_id,dedupe_key,kind,payload
         FROM native_outbox WHERE id=?",
    )
    .bind(outbox_id)
    .fetch_optional(&mut *c)
    .await?
    .ok_or_else(bad)?;
    if child_outbox.try_get::<String, _>("account_id")? != source.schedule.identity.account_id
        || child_outbox.try_get::<String, _>("workspace_id")? != source.schedule.identity.env_id
        || child_outbox.try_get::<String, _>("dedupe_key")?
            != format!("schedule:{}", source.schedule.identity.run_id)
        || child_outbox.try_get::<String, _>("kind")? != "schedule_run"
        || child_outbox.try_get::<String, _>("payload")? != payload
    {
        return Err(bad());
    }
    let child_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM function_runs WHERE run_id=? AND event_id=? AND batch_id=?",
    )
    .bind(child_id.as_slice())
    .bind(
        crate::run_status::ulid_bytes(&source.schedule.internal_event_id)
            .ok_or_else(bad)?
            .to_vec(),
    )
    .bind(
        crate::run_status::ulid_bytes(&batch.id)
            .ok_or_else(bad)?
            .to_vec(),
    )
    .fetch_one(&mut *c)
    .await?;
    if child_rows != 1 {
        return Err(bad());
    }
    let mut ids = Vec::with_capacity(source.members.len());
    ids.push(source.schedule.internal_event_id.as_str());
    ids.extend(
        batch
            .events
            .iter()
            .map(|event| event.internal_event_id.as_str()),
    );
    if ids.len() != source.members.len()
        || source
            .members
            .iter()
            .all(|member| member.provenance.is_none())
    {
        return Err(bad());
    }
    let mut originals = Vec::new();
    for (internal_event_id, member) in ids.into_iter().zip(&source.members) {
        let (Some(event_json), Some(provenance)) = (&member.event_json, &member.provenance) else {
            if member.event_json.is_some() || member.provenance.is_some() {
                return Err(bad());
            }
            continue;
        };
        let single = InternalSourceV2 {
            v: 2,
            identity: source.schedule.identity.clone(),
            internal_event_id: internal_event_id.to_owned(),
            function: source.schedule.function.clone(),
            event_json: event_json.clone(),
            received_at_ms: source.schedule.received_at_ms,
            scheduled_at_ms: source.schedule.scheduled_at_ms,
            provenance: provenance.clone(),
        };
        let batch_context = BatchMemberContext {
            identity: &source.schedule.identity,
            function_version: source.schedule.function.version,
            batch_id: &batch.id,
            primary_internal_event_id: &source.schedule.internal_event_id,
            member_internal_event_id: internal_event_id,
            member_event_json: event_json,
            member_parent_run_id: &provenance.parent_run_id,
            member_generated_index: u16::from(provenance.generated_index),
            member_provenance_internal_event_id: &provenance.internal_event_id,
            versioned_source: false,
        };
        let loaded = load_member(c, &single, payload, outbox_id, Some(&batch_context)).await?;
        originals.extend(loaded.originals);
    }
    Ok(InternalSourceSnapshot {
        originals,
        #[cfg(test)]
        generated_receipts: Vec::new(),
    })
}

async fn load_batch_versioned(
    c: &mut SqliteConnection,
    source: &native_step_state::terminal::InternalScheduleBatchVersionedV4,
    payload: &str,
    outbox_id: i64,
) -> Result<InternalSourceSnapshot, StoreError> {
    let bad = || StoreError::InvalidSource;
    if source.to_bytes().map_err(|_| bad())?.as_slice() != payload.as_bytes() {
        return Err(bad());
    }
    let batch = source.schedule.batch.as_ref().ok_or_else(bad)?;
    let child_id =
        crate::run_status::ulid_bytes(&source.schedule.identity.run_id).ok_or_else(bad)?;
    let primary_event =
        crate::run_status::ulid_bytes(&source.schedule.internal_event_id).ok_or_else(bad)?;
    let batch_id = crate::run_status::ulid_bytes(&batch.id).ok_or_else(bad)?;
    validate_versioned_schedule_outbox(c, &source.schedule.identity, payload, outbox_id).await?;
    let child_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM function_runs WHERE run_id=? AND event_id=? AND batch_id=?",
    )
    .bind(child_id.as_slice())
    .bind(primary_event.as_slice())
    .bind(batch_id.as_slice())
    .fetch_one(&mut *c)
    .await?;
    if child_rows != 1 {
        return Err(bad());
    }

    let mut originals = Vec::new();
    let mut compact_parents = HashMap::<[u8; 16], ValidatedCompactParentV2>::new();
    for (index, member) in source.members.iter().enumerate() {
        let member_internal_event_id = if index == 0 {
            source.schedule.internal_event_id.as_str()
        } else {
            batch
                .events
                .get(index - 1)
                .ok_or_else(bad)?
                .internal_event_id
                .as_str()
        };
        let (Some(event_json), Some(provenance)) = (&member.event_json, &member.provenance) else {
            if member.event_json.is_some() || member.provenance.is_some() {
                return Err(bad());
            }
            continue;
        };
        let (parent_run_id, generated_index, provenance_internal_event_id) = match provenance {
            TerminalProvenanceWire::V1(provenance) => (
                provenance.parent_run_id.as_str(),
                u16::from(provenance.generated_index),
                provenance.internal_event_id.as_str(),
            ),
            TerminalProvenanceWire::V2(provenance) => (
                provenance.parent_run_id.as_str(),
                provenance.generated_index,
                provenance.internal_event_id.as_str(),
            ),
        };
        let context = BatchMemberContext {
            identity: &source.schedule.identity,
            function_version: source.schedule.function.version,
            batch_id: &batch.id,
            primary_internal_event_id: &source.schedule.internal_event_id,
            member_internal_event_id,
            member_event_json: event_json,
            member_parent_run_id: parent_run_id,
            member_generated_index: generated_index,
            member_provenance_internal_event_id: provenance_internal_event_id,
            versioned_source: true,
        };
        let loaded = match provenance {
            TerminalProvenanceWire::V1(provenance) => {
                let single = InternalSourceV2 {
                    v: 2,
                    identity: source.schedule.identity.clone(),
                    internal_event_id: member_internal_event_id.to_owned(),
                    function: source.schedule.function.clone(),
                    event_json: event_json.clone(),
                    received_at_ms: source.schedule.received_at_ms,
                    scheduled_at_ms: source.schedule.scheduled_at_ms,
                    provenance: provenance.clone(),
                };
                load_member(c, &single, payload, outbox_id, Some(&context)).await?
            }
            TerminalProvenanceWire::V2(provenance) => {
                let single = InternalSourceVersionedV2 {
                    v: 2,
                    identity: source.schedule.identity.clone(),
                    internal_event_id: member_internal_event_id.to_owned(),
                    function: source.schedule.function.clone(),
                    event_json: event_json.clone(),
                    received_at_ms: source.schedule.received_at_ms,
                    scheduled_at_ms: source.schedule.scheduled_at_ms,
                    provenance: TerminalProvenanceWire::V2(provenance.clone()),
                };
                let parent_id =
                    crate::run_status::ulid_bytes(&provenance.parent_run_id).ok_or_else(bad)?;
                if let std::collections::hash_map::Entry::Vacant(entry) =
                    compact_parents.entry(parent_id)
                {
                    let validated =
                        load_compact_parent_v2(c, &source.schedule.identity, provenance).await?;
                    entry.insert(validated);
                }
                let parent = compact_parents.get(&parent_id).ok_or_else(bad)?;
                load_member_versioned(c, &single, payload, outbox_id, Some(&context), Some(parent))
                    .await?
            }
        };
        originals.extend(loaded.originals);
    }
    Ok(InternalSourceSnapshot {
        originals,
        #[cfg(test)]
        generated_receipts: Vec::new(),
    })
}

/// A legacy V4 envelope whose parsed value re-encodes to its exact payload.
struct ValidatedInternalBatch;

/// A member already bound to its exact canonical single or V4 source payload.
/// Keep only the identity needed by the legacy V1 parent verifier.
#[derive(Clone, Copy)]
struct BatchMemberContext<'a> {
    identity: &'a native_step_state::RunIdentity,
    function_version: u32,
    batch_id: &'a str,
    primary_internal_event_id: &'a str,
    member_internal_event_id: &'a str,
    member_event_json: &'a str,
    member_parent_run_id: &'a str,
    member_generated_index: u16,
    member_provenance_internal_event_id: &'a str,
    /// Versioned V4 parsing is opt-in. The active legacy loader keeps its
    /// existing receipt decoder and admission behavior.
    versioned_source: bool,
}

struct LoadedCompactParentV2 {
    run_id: [u8; 16],
    terminal: TerminalPayloadView,
}

struct ValidatedCompactParentV2 {
    run_id: [u8; 16],
    terminal: TerminalPayloadView,
    receipt: crate::compact_terminal_evidence::ValidatedCompactReceipt,
}

impl ValidatedInternalBatch {
    fn new(
        source: &native_step_state::terminal::InternalScheduleBatchV4,
        payload: &str,
    ) -> Result<Self, StoreError> {
        let canonical = ScheduleSource::InternalBatchV4(source.clone())
            .to_bytes()
            .map_err(|_| StoreError::InvalidSource)?;
        if source.v != 4 || canonical.as_slice() != payload.as_bytes() {
            return Err(StoreError::InvalidSource);
        }
        Ok(Self)
    }
}

fn valid_batch_schedule_receipt(
    receipt: &BatchScheduleReceipt,
    child: [u8; 16],
    identity: &native_step_state::RunIdentity,
    payload: &str,
    outbox_id: i64,
    batch: Option<&BatchMemberContext<'_>>,
) -> bool {
    let Some(batch) = batch else {
        return false;
    };
    let Some(primary_event) = crate::run_status::ulid_bytes(batch.primary_internal_event_id) else {
        return false;
    };
    let source_matches = if batch.versioned_source {
        let Some(scheduled) = validated_versioned_batch_schedule_receipt_source(receipt) else {
            return false;
        };
        scheduled.schedule.identity.run_id == identity.run_id
            && scheduled.schedule.identity.function_id == identity.function_id
            && scheduled.schedule.identity.account_id == identity.account_id
            && scheduled.schedule.identity.env_id == identity.env_id
            && scheduled.schedule.identity.app_id == identity.app_id
            && scheduled.schedule.function.version == batch.function_version
            && scheduled.schedule.internal_event_id == batch.primary_internal_event_id
            && scheduled
                .schedule
                .batch
                .as_ref()
                .is_some_and(|scheduled_batch| scheduled_batch.id == batch.batch_id)
    } else {
        let Some(scheduled) = validated_batch_schedule_receipt_source(receipt) else {
            return false;
        };
        scheduled.identity().run_id == identity.run_id
            && scheduled.identity().function_id == identity.function_id
            && scheduled.identity().account_id == identity.account_id
            && scheduled.identity().env_id == identity.env_id
            && scheduled.identity().app_id == identity.app_id
            && scheduled.batch_id() == Some(batch.batch_id)
    };
    source_matches
        && receipt.batch_id == batch.batch_id
        && receipt.run_association.run_id == child
        && receipt.run_association.event_id == primary_event
        && receipt.run_association.function_id == identity.function_id
        && receipt.run_association.function_version == i64::from(batch.function_version)
        && receipt.run_association.workspace_id == identity.env_id
        && receipt.run_association.trigger_type == "event"
        && receipt.internal_event_id == primary_event
        && receipt.source_payload == payload
        && receipt.source_sha256 == sha(payload.as_bytes())
        && receipt.outbox.id == outbox_id
        && receipt.outbox.payload == payload
        && receipt.outbox.account_id == identity.account_id
        && receipt.outbox.workspace_id == identity.env_id
        && receipt.outbox.kind == "schedule_run"
        && receipt.outbox.dedupe_key == format!("schedule:{}", identity.run_id)
}

/// A `BatchStartedAndHeld` receipt refers to the older batch that overflowed,
/// while `held_batch_id` identifies the new batch that contains this child.
/// Validate the receipt against its own source and keep it disjoint from the
/// current child; it must never be treated as this child's schedule receipt.
fn valid_prior_batch_schedule_receipt(
    receipt: &BatchScheduleReceipt,
    current_child: [u8; 16],
    current_identity: &native_step_state::RunIdentity,
    held_batch_id: &str,
    versioned_source: bool,
) -> bool {
    let versioned = if versioned_source {
        validated_versioned_batch_schedule_receipt_source(receipt)
    } else {
        None
    };
    if let Some(scheduled) = versioned {
        let Some(scheduled_batch_id) = scheduled
            .schedule
            .batch
            .as_ref()
            .map(|batch| batch.id.as_str())
        else {
            return false;
        };
        receipt.batch_id != held_batch_id
            && scheduled_batch_id != held_batch_id
            && receipt.run_association.run_id != current_child
            && scheduled.schedule.identity.run_id != current_identity.run_id
            && scheduled.schedule.identity.function_id == current_identity.function_id
            && scheduled.schedule.identity.account_id == current_identity.account_id
            && scheduled.schedule.identity.env_id == current_identity.env_id
            && scheduled.schedule.identity.app_id == current_identity.app_id
    } else {
        let Some(scheduled) = validated_batch_schedule_receipt_source(receipt) else {
            return false;
        };
        let Some(scheduled_batch_id) = scheduled.batch_id() else {
            return false;
        };
        receipt.batch_id != held_batch_id
            && scheduled_batch_id != held_batch_id
            && receipt.run_association.run_id != current_child
            && scheduled.identity().run_id != current_identity.run_id
            && scheduled.identity().function_id == current_identity.function_id
            && scheduled.identity().account_id == current_identity.account_id
            && scheduled.identity().env_id == current_identity.env_id
            && scheduled.identity().app_id == current_identity.app_id
    }
}

#[cfg(test)]
fn valid_batch_started_and_held(
    held_batch_id: &str,
    scheduled: Option<&BatchScheduleReceipt>,
    current_child: [u8; 16],
    current_identity: &native_step_state::RunIdentity,
    current_batch: Option<&native_step_state::terminal::InternalScheduleBatchV4>,
) -> bool {
    let Some(current_batch_id) = current_batch
        .and_then(|source| source.schedule.batch.as_ref())
        .map(|batch| batch.id.as_str())
    else {
        return false;
    };
    valid_batch_started_and_held_for_id(
        held_batch_id,
        scheduled,
        current_child,
        current_identity,
        Some(current_batch_id),
        false,
    )
}

fn valid_batch_started_and_held_for_id(
    held_batch_id: &str,
    scheduled: Option<&BatchScheduleReceipt>,
    current_child: [u8; 16],
    current_identity: &native_step_state::RunIdentity,
    current_batch_id: Option<&str>,
    versioned_source: bool,
) -> bool {
    let Some(current_batch_id) = current_batch_id else {
        return false;
    };
    current_batch_id == held_batch_id
        && scheduled.is_none_or(|receipt| {
            valid_prior_batch_schedule_receipt(
                receipt,
                current_child,
                current_identity,
                held_batch_id,
                versioned_source,
            )
        })
}

/// A versioned V4 sibling may carry V1 proof while another member uses V2.
/// Its retained batch receipt is still one canonical V4 source, but the
/// legacy decoder intentionally rejects the mixed inner provenance. Only the
/// inactive versioned path uses this validator.
fn validated_versioned_batch_schedule_receipt_source(
    receipt: &BatchScheduleReceipt,
) -> Option<native_step_state::terminal::InternalScheduleBatchVersionedV4> {
    let source = native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
        receipt.source_payload.as_bytes(),
        &sha(receipt.source_payload.as_bytes()),
    )
    .ok()?;
    let canonical = source.to_bytes().ok()?;
    if canonical.as_slice() != receipt.source_payload.as_bytes() {
        return None;
    }
    let identity = &source.schedule.identity;
    let batch = source.schedule.batch.as_ref()?;
    let child = crate::run_status::ulid_bytes(&identity.run_id)?;
    let primary_event = crate::run_status::ulid_bytes(&source.schedule.internal_event_id)?;
    let batch_id = crate::run_status::ulid_bytes(&batch.id)?;
    (receipt.batch_id == batch.id
        && receipt.run_association.rowid > 0
        && receipt.run_association.run_id == child
        && receipt.run_association.event_id == primary_event
        && receipt.run_association.batch_id == Some(batch_id)
        && receipt.run_association.function_id == identity.function_id
        && receipt.run_association.function_version == i64::from(source.schedule.function.version)
        && receipt.run_association.workspace_id == identity.env_id
        && receipt.run_association.trigger_type == "event"
        && receipt.run_association.original_run_id.is_none()
        && receipt.run_association.cron.is_none()
        && receipt.internal_event_id == primary_event
        && receipt.source_sha256 == sha(receipt.source_payload.as_bytes())
        && receipt.outbox.id > 0
        && receipt.outbox.payload == receipt.source_payload
        && receipt.outbox.account_id == identity.account_id
        && receipt.outbox.workspace_id == identity.env_id
        && receipt.outbox.kind == "schedule_run"
        && receipt.outbox.dedupe_key == format!("schedule:{}", identity.run_id))
    .then_some(source)
}

/// Returns a parsed receipt source only when every source, run association,
/// event, and outbox field in the retained receipt agrees with that source.
fn validated_batch_schedule_receipt_source(
    receipt: &BatchScheduleReceipt,
) -> Option<ScheduleSource> {
    let source = ScheduleSource::from_bytes(receipt.source_payload.as_bytes()).ok()?;
    if source.to_bytes().ok()?.as_slice() != receipt.source_payload.as_bytes() {
        return None;
    }
    let identity = source.identity();
    let batch_id = source.batch_id()?;
    let child = crate::run_status::ulid_bytes(&identity.run_id)?;
    let primary_event = crate::run_status::ulid_bytes(source.internal_event_id())?;

    (receipt.batch_id == batch_id
        && receipt.run_association.rowid > 0
        && receipt.run_association.run_id == child
        && receipt.run_association.event_id == primary_event
        && receipt.run_association.batch_id == Some(crate::run_status::ulid_bytes(batch_id)?)
        && receipt.run_association.function_id == identity.function_id
        && receipt.run_association.function_version == i64::from(source.function().version)
        && receipt.run_association.workspace_id == identity.env_id
        && receipt.run_association.trigger_type == "event"
        && receipt.run_association.original_run_id.is_none()
        && receipt.run_association.cron.is_none()
        && receipt.internal_event_id == primary_event
        && receipt.source_sha256 == sha(receipt.source_payload.as_bytes())
        && receipt.outbox.id > 0
        && receipt.outbox.payload == receipt.source_payload
        && receipt.outbox.account_id == identity.account_id
        && receipt.outbox.workspace_id == identity.env_id
        && receipt.outbox.kind == "schedule_run"
        && receipt.outbox.dedupe_key == format!("schedule:{}", identity.run_id))
    .then_some(source)
}

/// Revalidates either public-v1 or internal-v4 batch receipts against their
/// durable outbox, run association, and run-status rows. Public batches have
/// no internal provenance members, so they need the same retained identity
/// checks without going through `load_batch`.
pub(crate) async fn validate_batch_schedule_receipt_in(
    c: &mut SqliteConnection,
    receipt: &BatchScheduleReceipt,
) -> Result<(), StoreError> {
    let bad = || StoreError::InvalidSource;
    let source = validated_batch_schedule_receipt_source(receipt).ok_or_else(bad)?;
    let identity = source.identity();
    let run_id = crate::run_status::ulid_bytes(&identity.run_id).ok_or_else(bad)?;
    let event_id = crate::run_status::ulid_bytes(source.internal_event_id()).ok_or_else(bad)?;
    let batch_id =
        crate::run_status::ulid_bytes(source.batch_id().ok_or_else(bad)?).ok_or_else(bad)?;

    let outbox = sqlx::query(
        "SELECT account_id,workspace_id,dedupe_key,kind,payload
         FROM native_outbox WHERE id=?",
    )
    .bind(receipt.outbox.id)
    .fetch_optional(&mut *c)
    .await?
    .ok_or_else(bad)?;
    if outbox.try_get::<String, _>("account_id")? != receipt.outbox.account_id
        || outbox.try_get::<String, _>("workspace_id")? != receipt.outbox.workspace_id
        || outbox.try_get::<String, _>("dedupe_key")? != receipt.outbox.dedupe_key
        || outbox.try_get::<String, _>("kind")? != receipt.outbox.kind
        || outbox.try_get::<String, _>("payload")? != receipt.outbox.payload
    {
        return Err(bad());
    }

    let rows = sqlx::query(
        "SELECT rowid,run_id,run_started_at,function_id,function_version,trigger_type,
                event_id,batch_id,original_run_id,cron,workspace_id
         FROM function_runs WHERE run_id=? LIMIT 2",
    )
    .bind(run_id.as_slice())
    .fetch_all(&mut *c)
    .await?;
    if rows.len() != 1 {
        return Err(bad());
    }
    let row = &rows[0];
    let actual_run: Vec<u8> = row.try_get("run_id")?;
    let actual_event: Vec<u8> = row.try_get("event_id")?;
    let actual_batch: Option<Vec<u8>> = row.try_get("batch_id")?;
    let actual_original: Option<Vec<u8>> = row.try_get("original_run_id")?;
    let actual = RunSnapshot {
        rowid: row.try_get("rowid")?,
        run_id: actual_run.try_into().map_err(|_| bad())?,
        run_started_at: row.try_get("run_started_at")?,
        function_id: row.try_get("function_id")?,
        function_version: row.try_get("function_version")?,
        trigger_type: row.try_get("trigger_type")?,
        event_id: actual_event.try_into().map_err(|_| bad())?,
        batch_id: actual_batch
            .map(|value| value.try_into().map_err(|_| bad()))
            .transpose()?,
        original_run_id: actual_original
            .map(|value| value.try_into().map_err(|_| bad()))
            .transpose()?,
        cron: row.try_get("cron")?,
        workspace_id: row.try_get("workspace_id")?,
        original_row_json: String::new(),
    };
    let actual = RunSnapshot {
        original_row_json: serde_json::json!([
            actual.run_id,
            actual.run_started_at,
            actual.function_id,
            actual.function_version,
            actual.trigger_type,
            actual.event_id,
            actual.batch_id,
            actual.original_run_id,
            actual.cron,
            actual.workspace_id
        ])
        .to_string(),
        ..actual
    };
    if serde_json::to_vec(&actual).map_err(|_| bad())?
        != serde_json::to_vec(&*receipt.run_association).map_err(|_| bad())?
        || actual.run_id != run_id
        || actual.event_id != event_id
        || actual.batch_id != Some(batch_id)
        || actual.function_id != identity.function_id
        || actual.function_version != i64::from(source.function().version)
        || actual.trigger_type != "event"
        || actual.workspace_id != identity.env_id
    {
        return Err(bad());
    }

    let status_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_run_status
         WHERE run_id=? AND function_id=? AND event_internal_id=?",
    )
    .bind(run_id.as_slice())
    .bind(&identity.function_id)
    .bind(event_id.as_slice())
    .fetch_one(&mut *c)
    .await?;
    if status_count != 1 {
        return Err(bad());
    }

    match source {
        ScheduleSource::InternalBatchV4(batch) => {
            load_batch(c, &batch, &receipt.source_payload, receipt.outbox.id).await?;
        }
        ScheduleSource::PublicV1(_) => {}
        _ => return Err(bad()),
    }
    Ok(())
}

async fn load_member(
    c: &mut SqliteConnection,
    s: &InternalSourceV2,
    payload: &str,
    outbox_id: i64,
    batch: Option<&BatchMemberContext<'_>>,
) -> Result<InternalSourceSnapshot, StoreError> {
    let bad = || StoreError::InvalidSource;
    let p = &s.provenance;
    let parent = crate::run_status::ulid_bytes(&p.parent_run_id).ok_or_else(bad)?;
    let child = crate::run_status::ulid_bytes(&s.identity.run_id).ok_or_else(bad)?;
    let event = crate::run_status::ulid_bytes(&s.internal_event_id).ok_or_else(bad)?;
    let shape=sqlx::query("SELECT typeof(f.payload) AS payload_type, octet_length(f.payload) AS payload_bytes, typeof(f.match_evidence) AS evidence_type, octet_length(f.match_evidence) AS evidence_bytes FROM native_finalizations f JOIN native_terminal_anchors a ON a.run_id IS f.run_id AND a.receipt_rowid=f.rowid WHERE f.run_id=? AND a.sealed=1 AND a.legacy_unknown=0")
        .bind(parent.as_slice()).fetch_optional(&mut *c).await?.ok_or_else(bad)?;
    if shape.try_get::<String, _>("payload_type")? != "text"
        || shape.try_get::<String, _>("evidence_type")? != "text"
        || !(1..=native_step_state::terminal::MAX_TERMINAL_BYTES as i64)
            .contains(&shape.try_get::<i64, _>("payload_bytes")?)
        || !(1..=MAX_MATCH_EVIDENCE_BYTES as i64)
            .contains(&shape.try_get::<i64, _>("evidence_bytes")?)
    {
        return Err(StoreError::UnsupportedSource);
    }
    // The prior byte probe bounds SQLite JSON work as well as later Rust
    // allocations. octet_length uses linked SQLite's column-length metadata;
    // length(TEXT) would count Unicode codepoints and admit oversized UTF-8.
    let cardinality: (Option<i64>,Option<i64>)=sqlx::query_as("SELECT CASE WHEN json_valid(match_evidence) THEN json_array_length(match_evidence,'$.matches') END, CASE WHEN json_valid(match_evidence) THEN json_array_length(match_evidence,'$.generated_events') END FROM native_finalizations WHERE run_id=?")
        .bind(parent.as_slice()).fetch_one(&mut *c).await?;
    if !cardinality
        .0
        .is_some_and(|n| (1..=MAX_MATCH_DECISIONS as i64).contains(&n))
        || !cardinality.1.is_some_and(|n| {
            (1..=native_step_state::terminal::MAX_TERMINAL_GENERATED_EVENTS as i64).contains(&n)
        })
    {
        return Err(StoreError::UnsupportedSource);
    }
    // Keep the receipt selection indexed by its parent run. The two global
    // invalidity views expand every retained receipt before an outer run_id
    // predicate, so equivalent per-run link and snapshot checks run below on
    // this bounded row and its indexed physical dependencies.
    let row=sqlx::query("SELECT f.payload, f.match_evidence FROM native_finalizations f JOIN native_terminal_anchors a ON a.run_id IS f.run_id AND a.receipt_rowid=f.rowid WHERE f.run_id=? AND a.sealed=1 AND a.legacy_unknown=0")
        .bind(parent.as_slice()).fetch_optional(&mut *c).await?.ok_or_else(bad)?;
    let missing_inventory:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.receipt_run_id=? AND ((l.target_rowid IS NOT NULL AND NOT (l.kind='run' AND EXISTS(SELECT 1 FROM native_terminal_skipped d WHERE d.receipt_run_id=l.receipt_run_id AND d.role=l.role AND d.run_rowid=l.target_rowid)) AND NOT EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind=l.kind AND i.target_rowid=l.target_rowid)) OR (l.kind='status' AND NOT EXISTS(SELECT 1 FROM native_run_status n JOIN native_terminal_inventory i ON i.kind='status' AND i.target_rowid=n.rowid WHERE n.run_id IS l.target_id))))")
        .bind(parent.as_slice()).fetch_one(&mut *c).await?;
    let event_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events WHERE internal_id=? AND typeof(internal_id)='blob'",
    )
    .bind(event.as_slice())
    .fetch_one(&mut *c)
    .await?;
    if missing_inventory != 0 || event_count != 1 {
        return Err(bad());
    }
    let raw: String = row.try_get("payload")?;
    let evidence = MatchEvidenceV1::from_bounded_bytes(
        row.try_get::<String, _>("match_evidence")?.as_bytes(),
    )?;
    let value: serde_json::Value = serde_json::from_str(&raw).map_err(|_| bad())?;
    let facts = serde_json::from_value(value["source"].clone()).map_err(|_| bad())?;
    let parent_source = ScheduleSource::from_bytes(
        value["source"]["source_payload"]
            .as_str()
            .ok_or_else(bad)?
            .as_bytes(),
    )
    .map_err(|_| bad())?;
    // Recursion suppression means a lifecycle source cannot be the parent of
    // another generated lifecycle child. The codec independently enforces it.
    let parent_witness_limit = if parent_source.is_internal() {
        native_step_state::terminal::MAX_INTERNAL_WITNESS_BYTES
    } else {
        native_step_state::schedule::MAX_WITNESS_BYTES
    };
    let parent_shape=sqlx::query("SELECT typeof(payload) AS source_type, octet_length(payload) AS source_bytes, typeof(prepared_payload) AS witness_type, octet_length(prepared_payload) AS witness_bytes, octet_length(account_id) AS account_bytes, octet_length(workspace_id) AS workspace_bytes, octet_length(prepared_sha256) AS hash_bytes FROM native_outbox WHERE id=? AND kind='schedule_run'")
        .bind(p.parent_outbox_id).fetch_optional(&mut *c).await?.ok_or_else(bad)?;
    let expected_parent_source = value["source"]["source_payload"]
        .as_str()
        .ok_or_else(bad)?
        .len();
    if parent_shape.try_get::<String, _>("source_type")? != "text"
        || parent_shape.try_get::<i64, _>("source_bytes")? != expected_parent_source as i64
        || parent_shape.try_get::<String, _>("witness_type")? != "text"
        || parent_shape.try_get::<Option<i64>, _>("account_bytes")? != Some(36)
        || parent_shape.try_get::<Option<i64>, _>("workspace_bytes")? != Some(36)
        || parent_shape.try_get::<Option<i64>, _>("hash_bytes")? != Some(64)
        || !parent_shape
            .try_get::<Option<i64>, _>("witness_bytes")?
            .is_some_and(|n| (1..=parent_witness_limit as i64).contains(&n))
    {
        return Err(StoreError::UnsupportedSource);
    }
    let parent_row=sqlx::query("SELECT payload, prepared_payload, prepared_sha256, account_id, workspace_id FROM native_outbox WHERE id=? AND kind='schedule_run'")
        .bind(p.parent_outbox_id).fetch_optional(&mut *c).await?.ok_or_else(bad)?;
    if parent_row.try_get::<String, _>("payload")?
        != value["source"]["source_payload"].as_str().ok_or_else(bad)?
        || parent_row.try_get::<String, _>("prepared_sha256")? != p.parent_schedule_sha256
        || parent_row.try_get::<String, _>("account_id")? != s.identity.account_id
        || parent_row.try_get::<String, _>("workspace_id")? != s.identity.env_id
        || parent_source.identity().run_id != p.parent_run_id
        || parent_source.identity().account_id != s.identity.account_id
        || parent_source.identity().env_id != s.identity.env_id
    {
        return Err(bad());
    }
    let witness = PreparedScheduleV1::from_bytes(
        parent_row
            .try_get::<String, _>("prepared_payload")?
            .as_bytes(),
        &p.parent_schedule_sha256,
    )
    .map_err(|_| bad())?;
    let binding =
        TerminalBinding::from_data(facts, witness.metadata().get("id").ok_or_else(bad)?.clone())
            .map_err(|_| bad())?;
    let terminal = TerminalPayload::from_bytes(raw.as_bytes(), &p.terminal_sha256, &binding)
        .map_err(|_| bad())?;
    validate_terminal_links(c, &parent, &terminal, &evidence).await?;
    validate_terminal_snapshots(c, &parent, &evidence).await?;
    let t = terminal.payload();
    let generated = t
        .all_generated_events()
        .nth(usize::from(p.generated_index))
        .ok_or_else(bad)?;
    let child_payload_matches = if let Some(batch) = batch {
        batch.identity.run_id == s.identity.run_id
            && batch.identity.function_id == s.identity.function_id
            && batch.identity.account_id == s.identity.account_id
            && batch.identity.env_id == s.identity.env_id
            && batch.identity.app_id == s.identity.app_id
            && batch.function_version == s.function.version
            && batch.member_internal_event_id == s.internal_event_id
            && batch.member_event_json == s.event_json
            && batch.member_parent_run_id == s.provenance.parent_run_id
            && batch.member_generated_index == u16::from(s.provenance.generated_index)
            && batch.member_provenance_internal_event_id == s.provenance.internal_event_id
    } else {
        sha(payload.as_bytes()) == sha(&s.to_bytes().map_err(|_| bad())?)
    };
    if !child_payload_matches
        || t.source.run_id != parent
        || t.source.source_sha256 != p.parent_source_sha256
        || t.source.schedule_sha256 != p.parent_schedule_sha256
        || t.source.authority
            != (operation::SourceAuthority::Schedule {
                outbox_id: p.parent_outbox_id,
            })
        || t.status != p.status
        || generated.delivery_event_json != s.event_json
        || generated.internal_id != s.internal_event_id
        || generated.external_id != p.external_event_id
        || evidence.v != 1
        || evidence.terminal_sha256 != terminal.digest()
        || evidence.parent_run.run_id != parent
        || evidence.parent_run.function_id != parent_source.identity().function_id
        || evidence.parent_run.function_version != i64::from(parent_source.function().version)
        || evidence.parent_run.workspace_id != parent_source.identity().env_id
        || evidence.parent_event.internal_id != evidence.parent_run.event_id
        || evidence.finish.run_id != parent
        || evidence.generated_events.len() != t.all_generated_events().count()
        || !evidence.matches.windows(2).all(|w| {
            (w[0].generated_index, &w[0].function_id) < (w[1].generated_index, &w[1].function_id)
        })
    {
        return Err(bad());
    }
    let parent_event = parent_source.event().map_err(|_| bad())?;
    if !evidence
        .parent_event
        .matches_event(c, parent_source.internal_event_id(), &parent_event)
        .await?
    {
        return Err(bad());
    }
    let g = evidence
        .generated_events
        .get(usize::from(p.generated_index))
        .ok_or_else(bad)?;
    if g.rowid != p.event_rowid
        || g.internal_id != event
        || g.generated_index != Some(p.generated_index)
        || g.publication_json.as_deref() != Some(generated.publication_json.as_str())
        || g.delivery_event_json.as_deref() != Some(s.event_json.as_str())
        || g.event_id != generated.external_id
        || g.event_data != generated.sql_data_json
        || g.event_user != generated.sql_user_json
    {
        return Err(bad());
    }
    // event() retains the variant's SQL user semantics: public defaults are
    // objects; generated InternalV2 receiver user remains null, not Event.Map's
    // matching-path default. Exact delivery/source bytes were checked above.
    let delivery_event = ScheduleSource::InternalV2(s.clone())
        .event()
        .map_err(|_| bad())?;
    if !g
        .matches_event(c, &generated.internal_id, &delivery_event)
        .await?
    {
        return Err(bad());
    }
    let matching = evidence
        .matches
        .iter()
        .find(|m| m.generated_index == p.generated_index && m.function_id == s.identity.function_id)
        .ok_or_else(bad)?;
    if matching.app_id.as_deref() != Some(s.identity.app_id.as_str())
        || matching.function_version != Some(s.function.version)
        || matching.configuration_sha256.len() != 64
        || !matching
            .configuration_sha256
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        || matching.matching_trigger_indices.is_empty()
        || !matching
            .matching_trigger_indices
            .windows(2)
            .all(|w| w[0] < w[1])
    {
        return Err(bad());
    }
    let batch_id = batch.map(|batch| batch.batch_id);
    match &matching.disposition {
        MatchDisposition::Scheduled {
            reservation,
            run_association,
            internal_event_id,
            outbox,
            source_payload,
            source_sha256,
        } if batch.is_none() => {
            if run_association.run_id != child
                || run_association.event_id != event
                || run_association.function_id != s.identity.function_id
                || run_association.function_version != i64::from(s.function.version)
                || run_association.workspace_id != s.identity.env_id
                || run_association.trigger_type != "event"
                || *internal_event_id != event
                || source_payload != payload
                || source_sha256 != &sha(payload.as_bytes())
                || outbox.id != outbox_id
                || outbox.payload != payload
                || outbox.account_id != s.identity.account_id
                || outbox.workspace_id != s.identity.env_id
                || outbox.kind != "schedule_run"
                || outbox.dedupe_key != format!("schedule:{}", s.identity.run_id)
                || reservation.account_id != s.identity.account_id
                || reservation.workspace_id != s.identity.env_id
                || reservation.function_id != s.identity.function_id
                || reservation.event_id != g.event_id
                || reservation.run_id != child
                || reservation.created_at_ms < 1
                || reservation.expires_at_ms <= reservation.created_at_ms
            {
                return Err(bad());
            }
        }
        MatchDisposition::BatchHeld { batch_id: held }
            if batch.is_some() && Some(held.as_str()) == batch_id => {}
        MatchDisposition::BatchScheduled { scheduled }
            if batch.is_some()
                && Some(scheduled.batch_id.as_str()) == batch_id
                && valid_batch_schedule_receipt(
                    scheduled,
                    child,
                    &s.identity,
                    payload,
                    outbox_id,
                    batch,
                ) => {}
        MatchDisposition::BatchStartedAndHeld {
            held_batch_id,
            scheduled,
        } if batch.is_some()
            && Some(held_batch_id.as_str()) == batch_id
            && valid_batch_started_and_held_for_id(
                held_batch_id,
                scheduled.as_deref(),
                child,
                &s.identity,
                batch_id,
                batch.is_some_and(|batch| batch.versioned_source),
            ) => {}
        _ => return Err(bad()),
    }
    // Registry bytes are intentionally not reread: first T2's immutable match
    // evidence and exact selected source pin configuration/version/HTTP facts.
    let run_count: i64 = sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE run_id=?")
        .bind(child.as_slice())
        .fetch_one(&mut *c)
        .await?;
    if run_count != 1 {
        let role = format!("child:{}:{}", p.generated_index, s.identity.function_id);
        let skipped:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_terminal_skipped d JOIN native_terminal_links l ON l.receipt_run_id=d.receipt_run_id AND l.role=d.role AND l.kind='run' AND l.target_rowid=d.run_rowid JOIN native_run_status n ON n.run_id IS l.target_id JOIN native_outbox o ON o.id=? WHERE d.receipt_run_id=? AND d.role=? AND l.target_id IS ? AND n.status='skipped' AND o.outcome='skipped' AND o.completed_at IS NOT NULL AND o.prepared_payload IS NOT NULL AND o.prepared_sha256 IS NOT NULL AND NOT EXISTS(SELECT 1 FROM function_finishes WHERE run_id=l.target_id) AND NOT EXISTS(SELECT 1 FROM native_terminal_links parent WHERE parent.kind='run' AND parent.role='parent' AND parent.target_id IS l.target_id))")
            .bind(outbox_id).bind(parent.as_slice()).bind(role).bind(child.as_slice()).fetch_one(&mut *c).await?;
        if run_count != 0 || skipped != 1 {
            return Err(bad());
        }
    }
    let original = load_original_terminal_proof(
        c,
        &parent,
        &t.source,
        raw.as_bytes(),
        terminal.digest(),
        t.finished_at_ms,
    )
    .await?;
    Ok(InternalSourceSnapshot {
        originals: original.into_iter().collect(),
        #[cfg(test)]
        generated_receipts: Vec::new(),
    })
}

fn sha(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

async fn load_original_terminal_proof(
    c: &mut SqliteConnection,
    parent_run: &[u8; 16],
    source: &operation::SourceFacts,
    terminal_payload: &[u8],
    terminal_sha256: &str,
    finished_at_ms: i64,
) -> Result<Option<OriginalTerminalProof>, StoreError> {
    let bad = || StoreError::InvalidSource;
    let outbox_id = match &source.authority {
        operation::SourceAuthority::Schedule { outbox_id } if *outbox_id > 0 => *outbox_id,
        _ => return Err(bad()),
    };
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT owner FROM native_run_owners WHERE run_id = ? AND outbox_id = ?",
    )
    .bind(crate::intake::ulid_string(parent_run))
    .bind(outbox_id)
    .fetch_optional(&mut *c)
    .await?;
    let original = match owner.as_deref() {
        Some("direct") => {
            // Direct terminal projection carries its owner and sealed receipt
            // as authority, so it must not also claim a journal intent.
            let unexpected_intent: i64 = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM native_operation_intents WHERE run_id = ?)",
            )
            .bind(parent_run.as_slice())
            .fetch_one(&mut *c)
            .await?;
            if unexpected_intent != 0 {
                return Err(bad());
            }
            None
        }
        Some("legacy") => {
            let ids: Vec<String> = sqlx::query_scalar(
                "SELECT operation_id FROM native_operation_intents
                 WHERE run_id = ? AND kind = 'terminal_intent'
                 ORDER BY operation_id LIMIT 2",
            )
            .bind(parent_run.as_slice())
            .fetch_all(&mut *c)
            .await?;
            if ids.len() != 1 {
                return Err(bad());
            }
            let original = operation_store::load_snapshot(c, &ids[0])
                .await?
                .ok_or_else(bad)?;
            let envelope = original.operation().envelope();
            let mutation: serde_json::Value =
                serde_json::from_str(&envelope.semantic.mutation).map_err(|_| bad())?;
            if original.state() != operation_store::OperationState::Proven
                || original.revision() != 1
                || envelope.kind != OperationKind::TerminalIntent
                || envelope.source != *source
                || mutation["terminal"]["payload"].as_str()
                    != std::str::from_utf8(terminal_payload).ok()
                || mutation["terminal"]["sha256"].as_str() != Some(terminal_sha256)
            {
                return Err(bad());
            }
            Some(original)
        }
        _ => return Err(bad()),
    };
    Ok(original.map(|original| OriginalTerminalProof {
        original,
        terminal_sha256: terminal_sha256.to_owned(),
        finished_at_ms,
    }))
}

#[cfg(test)]
pub(crate) async fn verify_original_terminal_proof_v2_in(
    c: &mut SqliteConnection,
    terminal: &native_step_state::terminal::TerminalPayloadView,
) -> Result<(), StoreError> {
    let source = terminal.source();
    let proof = load_original_terminal_proof(
        c,
        &source.run_id,
        source,
        terminal.as_bytes(),
        terminal.digest(),
        terminal.finished_at_ms(),
    )
    .await?
    .ok_or(StoreError::InvalidSource)?;
    let mutation: serde_json::Value =
        serde_json::from_str(&proof.original.operation().envelope().semantic.mutation)
            .map_err(|_| StoreError::InvalidSource)?;
    if proof.terminal_sha256 != terminal.digest()
        || proof.finished_at_ms != terminal.finished_at_ms()
        || mutation["terminal"]["finished_at_ms"].as_i64() != Some(terminal.finished_at_ms())
    {
        return Err(StoreError::InvalidSource);
    }
    Ok(())
}

// TerminalPayload has already checked the exact Go receiver Event wire. Its
// unset outer user is omitted in delivery JSON and is SQL null, never the
// public intake object's default. This adapter performs no serialization.
pub(crate) fn terminal_event(raw: &str) -> Result<ScheduleEvent, StoreError> {
    let mut value: serde_json::Value =
        serde_json::from_str(raw).map_err(|_| StoreError::InvalidSource)?;
    let object = value.as_object_mut().ok_or(StoreError::InvalidSource)?;
    if object.contains_key("user") {
        return Err(StoreError::InvalidSource);
    }
    object.insert("user".into(), serde_json::Value::Null);
    serde_json::from_value(value).map_err(|_| StoreError::InvalidSource)
}

#[cfg(test)]
mod compact_ancestry_tests {
    use super::{
        MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2, StoreError,
        check_compact_ancestry_edge_budget_v2_for_test,
        check_compact_ancestry_parent_step_v2_for_test, compact_ancestry_should_expand_v2_for_test,
        compact_parent_source_version_v2_for_test,
    };
    use std::collections::HashSet;

    #[test]
    fn nested_compact_ancestry_bounds_cycles_and_supported_branches() {
        let mut seen_runs = HashSet::from([[1_u8; 16]]);
        assert!(
            check_compact_ancestry_parent_step_v2_for_test(&mut seen_runs, [2_u8; 16], 0, 1,)
                .is_ok()
        );
        assert!(matches!(
            check_compact_ancestry_parent_step_v2_for_test(&mut seen_runs, [1_u8; 16], 1, 2,),
            Err(StoreError::InvalidSource)
        ));
        assert!(matches!(
            check_compact_ancestry_parent_step_v2_for_test(&mut seen_runs, [3_u8; 16], 1, 1,),
            Err(StoreError::UnsupportedSource)
        ));
        assert!(matches!(
            check_compact_ancestry_parent_step_v2_for_test(
                &mut seen_runs,
                [3_u8; 16],
                0,
                MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2 + 1,
            ),
            Err(StoreError::UnsupportedSource)
        ));
        for edge_count in 0..MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2 {
            assert!(
                check_compact_ancestry_edge_budget_v2_for_test(
                    edge_count,
                    MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2,
                )
                .is_ok()
            );
        }
        assert!(matches!(
            check_compact_ancestry_edge_budget_v2_for_test(
                MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2,
                MAX_COMPACT_PARENT_ANCESTRY_DEPTH_V2,
            ),
            Err(StoreError::UnsupportedSource)
        ));
        assert!(matches!(
            compact_parent_source_version_v2_for_test(1),
            Ok(false)
        ));
        assert!(matches!(
            compact_parent_source_version_v2_for_test(2),
            Ok(true)
        ));
        assert!(matches!(
            compact_parent_source_version_v2_for_test(3),
            Err(StoreError::UnsupportedSource)
        ));
        assert!(matches!(
            compact_parent_source_version_v2_for_test(4),
            Ok(true)
        ));
        let active = HashSet::from([[9_u8; 16]]);
        assert!(matches!(
            compact_ancestry_should_expand_v2_for_test(&active, &HashSet::new(), [9_u8; 16]),
            Err(StoreError::InvalidSource)
        ));
        assert!(
            !compact_ancestry_should_expand_v2_for_test(
                &active,
                &HashSet::from([[8_u8; 16]]),
                [8_u8; 16],
            )
            .unwrap()
        );
        assert!(
            compact_ancestry_should_expand_v2_for_test(
                &active,
                &HashSet::from([[8_u8; 16]]),
                [7_u8; 16],
            )
            .unwrap()
        );
    }
}
