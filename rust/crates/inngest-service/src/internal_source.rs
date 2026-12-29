//! Private sealed SQL source loader. Storage facts remain DATA until paired
//! with the original retained T1 operation's opaque native proof. No registry
//! lookup, caller data, row presence or deserializable flag supplies authority.
use crate::operation_store::{self, OperationSnapshot, StoreError};
use native_step_state::{
    operation::{self, OperationKind},
    operation_inspect::{OperationInspection, OperationInspector, OperationProof},
    schedule::{PreparedScheduleV1, ScheduleEvent, ScheduleSource},
    terminal::{InternalSourceV2, TerminalBinding, TerminalPayload},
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
        let data_matches = stored_event_json_matches(&self.event_data, &event.data)?;
        let user_matches = stored_event_json_matches(&self.event_user, &event.user)?;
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
    use super::EventSnapshot;
    use native_step_state::schedule::ScheduleEvent;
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
        let MatchDisposition::Scheduled {
            run_association,
            outbox,
            ..
        } = &decision.disposition
        else {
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
        if let MatchDisposition::Scheduled {
            run_association, ..
        } = &decision.disposition
        {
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

pub(crate) struct InternalSourceSnapshot {
    original: Option<OperationSnapshot>,
    terminal_sha256: String,
    finished_at_ms: i64,
}
// Private, non-deserializable native+SQL attestation. Retained solely inside the
// service trusted-facts owner; it is never an HTTP send or terminal writer permit.
pub(crate) struct TrustedInternalSource(());
impl InternalSourceSnapshot {
    pub(crate) async fn authenticate(
        &self,
        inspector: &mut OperationInspector,
    ) -> Result<TrustedInternalSource, StoreError> {
        let Some(original) = self.original.as_ref() else {
            return Err(StoreError::InvalidProof);
        };
        let Ok(OperationInspection::Proven(proof)) =
            inspector.inspect_operation(original.operation()).await
        else {
            return Err(StoreError::InvalidProof);
        };
        self.verify_proof(proof)
    }
    fn verify_proof(&self, proof: OperationProof) -> Result<TrustedInternalSource, StoreError> {
        let Some(original) = self.original.as_ref() else {
            return Err(StoreError::InvalidProof);
        };
        if original.state() != operation_store::OperationState::Proven
            || original.revision() != 1
            || proof.operation() != original.operation()
            || proof.operation().envelope().kind != OperationKind::TerminalIntent
            || proof.result().terminal.as_ref().is_none_or(|t| {
                t.sha256 != self.terminal_sha256 || t.finished_at_ms != self.finished_at_ms
            })
        {
            return Err(StoreError::InvalidProof);
        }
        Ok(TrustedInternalSource(()))
    }
}

pub(crate) async fn load(
    c: &mut SqliteConnection,
    s: &InternalSourceV2,
    payload: &str,
    outbox_id: i64,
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
    let parent_witness_limit = if parent_source.internal().is_some() {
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
    if sha(payload.as_bytes()) != sha(&s.to_bytes().map_err(|_| bad())?)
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
    let MatchDisposition::Scheduled {
        reservation,
        run_association,
        internal_event_id,
        outbox,
        source_payload,
        source_sha256,
    } = &matching.disposition
    else {
        return Err(bad());
    };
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
        || run_association.run_id != child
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
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT owner FROM native_run_owners WHERE run_id = ? AND outbox_id = ?",
    )
    .bind(&p.parent_run_id)
    .bind(p.parent_outbox_id)
    .fetch_optional(&mut *c)
    .await?;
    let original = match owner.as_deref() {
        Some("direct") => {
            // Direct terminal projection is authorized by the queue-slot
            // receipt before this immutable SQL projection is written. Its
            // sealed terminal evidence, generated-event snapshots, source
            // links, and exact owner/outbox binding above replace the legacy
            // terminal_intent journal proof; a direct parent must not also
            // carry a journal authority.
            let unexpected_intent: i64 = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM native_operation_intents WHERE run_id = ?)",
            )
            .bind(parent.as_slice())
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
            .bind(parent.as_slice())
            .fetch_all(&mut *c)
            .await?;
            if ids.len() != 1 {
                return Err(bad());
            }
            let original = operation_store::load_snapshot(c, &ids[0])
                .await?
                .ok_or_else(bad)?;
            let e = original.operation().envelope();
            let mutation: serde_json::Value =
                serde_json::from_str(&e.semantic.mutation).map_err(|_| bad())?;
            if original.state() != operation_store::OperationState::Proven
                || original.revision() != 1
                || e.kind != OperationKind::TerminalIntent
                || e.source != t.source
                || mutation["terminal"]["payload"].as_str() != Some(raw.as_str())
                || mutation["terminal"]["sha256"].as_str() != Some(terminal.digest())
            {
                return Err(bad());
            }
            Some(original)
        }
        _ => return Err(bad()),
    };
    Ok(InternalSourceSnapshot {
        original,
        terminal_sha256: terminal.digest().into(),
        finished_at_ms: t.finished_at_ms,
    })
}

fn sha(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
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
