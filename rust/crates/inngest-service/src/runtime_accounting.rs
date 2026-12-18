//! Inactive, conditional storage DATA. There is deliberately no State/transport
//! integration or public construction path. SQL/witness validity is not native
//! proof: a future integration owner must supply actual sealed provenance here.
#![allow(dead_code)] // This whole private foundation awaits that integration.

use native_step_state::operation::{SourceAuthority, StoredOperation};

use serde::{Deserialize, Serialize};

use sha2::{Digest, Sha256};

use sqlx::{Connection, Row, SqliteConnection, SqlitePool};

use std::{
    future::Future,
    time::{Duration, Instant},
};

use uuid::Uuid;

const MAX_MS: i64 = 9_007_199_254_740_991;

const MAX_DATA: usize = 1_048_576;

const MAX_DESCRIPTOR: usize = 4_194_304;

const SQL_BUDGET: Duration = Duration::from_secs(2);

type Result<T> = std::result::Result<T, String>;

fn sql(_: sqlx::Error) -> String {
    "runtime accounting SQL failure; no acknowledgement".into()
}

fn invalid() -> String {
    "invalid runtime accounting storage; offline repair required".into()
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn valid_sha(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn valid_uuid(s: &str) -> bool {
    Uuid::parse_str(s).is_ok_and(|u| u.hyphenated().to_string() == s)
}

fn time(n: i64) -> bool {
    (1..=MAX_MS).contains(&n)
}

fn bounded_text(s: &str) -> bool {
    !s.is_empty() && s.len() <= 4096 && !s.contains('\0')
}

async fn bounded<T>(f: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(SQL_BUDGET, f)
        .await
        .map_err(|_| "runtime accounting SQL deadline; outcome unconfirmed".to_owned())?
}

fn encode<T: Serialize>(value: &T, limit: usize) -> Result<Vec<u8>> {
    // Inputs are private, bounded records. A capped writer avoids escape amplification.
    struct Capped {
        bytes: Vec<u8>,
        limit: usize,
    }

    impl std::io::Write for Capped {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            if b.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other("accounting DATA too large"));
            }

            self.bytes.extend_from_slice(b);

            Ok(b.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut writer = Capped {
        bytes: Vec::new(),
        limit,
    };

    serde_json::to_writer(&mut writer, value).map_err(|_| invalid())?;

    Ok(writer.bytes)
}

fn decode<T: for<'de> Deserialize<'de> + Serialize>(bytes: &[u8], limit: usize) -> Result<T> {
    if bytes.is_empty() || bytes.len() > limit {
        return Err(invalid());
    }

    let value = serde_json::from_slice(bytes).map_err(|_| invalid())?;

    if encode(&value, limit)? != bytes {
        return Err(invalid());
    }

    Ok(value)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Claim,
    MarkStarted,
    Renew,
    Dispose,
    RecoverOriginal,
    CCleanup,
    HttpExchange,
}

impl Action {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::MarkStarted => "mark_started",
            Self::Renew => "renew",
            Self::Dispose => "dispose",
            Self::RecoverOriginal => "recover_original",
            Self::CCleanup => "c_cleanup",
            Self::HttpExchange => "http_exchange",
        }
    }
}

#[derive(Debug)]
struct ScheduleData {
    run: [u8; 16],
    anchor: Option<String>,
    lane: String,
    cause: String,
    action: Action,
    scheduled_at_ms: i64,
    due_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DescriptorV1 {
    v: u8,
    run_id: [u8; 16],
    source_outbox_id: i64,
    schedule_sha256: String,
    anchor_operation_id: Option<String>,
    source_sha256: String,
    binding: DescriptorBinding,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "lane", rename_all = "snake_case", deny_unknown_fields)]
enum DescriptorBinding {
    NativeEffect {
        operation_id: String,
        operation_sha256: String,
        kind: String,
    },
    SdkHttp {
        request_id: String,
        job_id: String,
        item_id: String,
        generation: i64,
        attempt: i64,
        max_attempts: i64,
        request_version: i64,
        request_body_sha256: String,
        owner_observation_sha256: String,
    },
}

impl DescriptorV1 {
    fn lane(&self) -> &'static str {
        match self.binding {
            DescriptorBinding::NativeEffect { .. } => "native_effect",
            DescriptorBinding::SdkHttp { .. } => "sdk_http",
        }
    }

    fn operation_id(&self) -> Option<&str> {
        match &self.binding {
            DescriptorBinding::NativeEffect { operation_id, .. } => Some(operation_id),
            _ => None,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.v != 1
            || self.source_outbox_id <= 0
            || !valid_sha(&self.schedule_sha256)
            || !valid_sha(&self.source_sha256)
            || self
                .anchor_operation_id
                .as_ref()
                .is_some_and(|s| !bounded_text(s))
        {
            return Err(invalid());
        }

        match &self.binding {
            DescriptorBinding::NativeEffect {
                operation_id,
                operation_sha256,
                kind,
            } => {
                if !bounded_text(operation_id)
                    || operation_id.len() > 128
                    || !valid_sha(operation_sha256)
                    || !matches!(
                        kind.as_str(),
                        "claim"
                            | "renew"
                            | "scavenge"
                            | "mark_started"
                            | "continue"
                            | "retry"
                            | "terminal_intent"
                            | "finalize_cleanup"
                    )
                {
                    return Err(invalid());
                }
            }

            DescriptorBinding::SdkHttp {
                request_id,
                job_id,
                item_id,
                generation,
                attempt,
                max_attempts,
                request_version,
                request_body_sha256,
                owner_observation_sha256,
            } => {
                if [request_id, job_id, item_id]
                    .iter()
                    .any(|s| !bounded_text(s))
                    || *generation < 0
                    || *generation > MAX_MS
                    || *attempt < 0
                    || *max_attempts < 1
                    || *max_attempts > MAX_MS
                    || attempt >= max_attempts
                    || !(-1..=i64::from(i32::MAX)).contains(request_version)
                    || !valid_sha(request_body_sha256)
                    || !valid_sha(owner_observation_sha256)
                    || self.anchor_operation_id.is_none()
                {
                    return Err(invalid());
                }
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservationV2 {
    v: u8,
    lane: String,
    send_id: String,
    descriptor_sha256: String,
    phase: String,
    outcome: String,
    transport_code: Option<String>,
    error_context: Option<String>,
    socket_positive_calls: Option<i64>,
    socket_positive_bytes: Option<i64>,
    socket_first_positive_at_ms: Option<i64>,
    response_status: Option<i64>,
    response_version: Option<i64>,
    no_retry: Option<bool>,
    raw_retry_after: Option<String>,
    retry_at_ms: Option<i64>,
    body_profile: Option<String>,
    body_sha256: Option<String>,
    native_observation: Option<String>,
    submission_state: Option<String>,
    socket_activity_state: Option<String>,
    http_transmission_state: Option<String>,
    response_state: Option<String>,
    io_completion_state: Option<String>,
    http_attribution_profile: Option<String>,
    http_attribution_evidence: Option<Vec<u8>>,
}

impl ObservationV2 {
    fn validate(&self, body: Option<&[u8]>) -> Result<()> {
        if self.v != 2
            || !valid_uuid(&self.send_id)
            || !valid_sha(&self.descriptor_sha256)
            || !matches!(
                self.phase.as_str(),
                "request_build"
                    | "url_admission"
                    | "resolve"
                    | "client_build"
                    | "before_send"
                    | "request_in_flight"
                    | "headers_received"
                    | "read_body"
                    | "stream_envelope"
                    | "complete"
                    | "native"
                    | "restart"
            )
            || !matches!(
                self.outcome.as_str(),
                "response"
                    | "transport_error"
                    | "local_cancel"
                    | "owner_stop"
                    | "unknown_after_restart"
                    | "native_result"
            )
            || [
                &self.transport_code,
                &self.error_context,
                &self.raw_retry_after,
                &self.native_observation,
            ]
            .iter()
            .any(|s| s.as_ref().is_some_and(|s| s.len() > 4096))
            || body.is_some_and(|b| b.len() > MAX_DATA)
            || body.map(digest) != self.body_sha256
            || self.retry_at_ms.is_some_and(|n| !time(n))
        {
            return Err(invalid());
        }

        let fields = [
            &self.submission_state,
            &self.socket_activity_state,
            &self.http_transmission_state,
            &self.response_state,
            &self.io_completion_state,
        ];

        if self.lane == "native_effect" {
            if fields.iter().any(|v| v.is_some())
                || self.http_attribution_profile.is_some()
                || self.http_attribution_evidence.is_some()
                || body.is_some()
                || self.body_profile.is_some()
                || self.response_status.is_some()
                || self.response_version.is_some()
                || self.no_retry.is_some()
                || self.raw_retry_after.is_some()
                || self.retry_at_ms.is_some()
                || self.socket_positive_calls.is_some()
                || self.socket_positive_bytes.is_some()
                || self.socket_first_positive_at_ms.is_some()
                || self.phase != "native"
                || self.outcome != "native_result"
            {
                return Err(invalid());
            }

            return Ok(());
        }

        // The admitted HTTP attribution profile set is EMPTY. Even a valid
        // response or named SQL profile cannot establish physical transmission.
        if self.lane != "sdk_http"
            || self.native_observation.is_some()
            || self.http_transmission_state.as_deref() != Some("unknown")
            || self.http_attribution_profile.is_some()
            || self.http_attribution_evidence.is_some()
            || !matches!(
                self.submission_state.as_deref(),
                Some("submitted" | "not_submitted" | "unknown")
            )
            || !matches!(
                self.socket_activity_state.as_deref(),
                Some("some" | "none" | "unknown")
            )
            || !matches!(
                self.response_state.as_deref(),
                Some("none" | "headers" | "complete" | "unknown")
            )
            || !matches!(
                self.io_completion_state.as_deref(),
                Some("complete" | "unconfirmed")
            )
        {
            return Err(invalid());
        }

        if self.io_completion_state.as_deref() != Some("complete")
            && (self.submission_state.as_deref() == Some("not_submitted")
                || self.socket_activity_state.as_deref() == Some("none")
                || self.response_state.as_deref() == Some("none"))
        {
            return Err(invalid());
        }

        let calls = self.socket_positive_calls;

        let bytes = self.socket_positive_bytes;

        let first = self.socket_first_positive_at_ms;

        if match (calls, bytes, first) {
            (None, None, None) => false,
            (Some(c), Some(b), Some(t)) => {
                c <= 0
                    || b < c
                    || b > MAX_MS
                    || !time(t)
                    || self.socket_activity_state.as_deref() != Some("some")
            }

            _ => true,
        } {
            return Err(invalid());
        }

        let response = matches!(self.response_state.as_deref(), Some("headers" | "complete"));

        if self
            .response_status
            .is_some_and(|s| !(100..=599).contains(&s))
            || response != self.response_status.is_some()
            || (body.is_some() && self.response_state.as_deref() != Some("complete"))
            || body.is_some() != self.body_profile.is_some()
            || self
                .body_profile
                .as_ref()
                .is_some_and(|s| !matches!(s.as_str(), "normalized_response" | "unparsed_protocol"))
        {
            return Err(invalid());
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SettlementV1 {
    v: u8,
    kind: String,
    reason: String,
    operation_ids: Vec<String>,
    send_ids: Vec<String>,
}

impl SettlementV1 {
    fn validate(&self) -> Result<()> {
        if self.v != 1
            || !matches!(
                self.kind.as_str(),
                "complete"
                    | "wait_original"
                    | "fresh_no_effects"
                    | "owner_expired"
                    | "lost_authority"
                    | "blocked"
            )
            || !bounded_text(&self.reason)
            || self.operation_ids.len() > 3
            || self.send_ids.len() > 3
            || self.operation_ids.iter().any(|s| !bounded_text(s))
            || self.send_ids.iter().any(|s| !valid_uuid(s))
        {
            return Err(invalid());
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WindowData {
    window_id: String,
    series_id: String,
    ordinal: i64,
    episode_key: String,
    previous_window_id: Option<String>,
    run_id: [u8; 16],
    run_status_rowid: i64,
    function_run_rowid: i64,
    event_rowid: i64,
    source_outbox_id: i64,
    schedule_sha256: String,
    anchor_operation_id: Option<String>,
    lane: String,
    cause: String,
    scheduled_at_ms: i64,
    due_at_ms: i64,
    state: String,
    revision: i64,
    claim_token: Option<String>,
    claimed_at_ms: Option<i64>,
    claim_until_ms: Option<i64>,
    settled_at_ms: Option<i64>,
    settlement: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SendData {
    send_id: String,
    window_id: String,
    slot: i64,
    lane: String,
    operation_id: Option<String>,
    descriptor: Vec<u8>,
    descriptor_sha256: String,
    authorized_at_ms: i64,
    revision: i64,
    observation: Option<Vec<u8>>,
    observation_sha256: Option<String>,
    response_body: Option<Vec<u8>>,
    submission_state: Option<String>,
    socket_activity_state: Option<String>,
    http_transmission_state: Option<String>,
    response_state: Option<String>,
    io_completion_state: Option<String>,
    http_attribution_profile: Option<String>,
    http_attribution_evidence: Option<Vec<u8>>,
}

// No Clone, serde or constructor. This attests only this caller's acknowledged
// storage mutation, and must never be reinterpreted as a native/HTTP permit.
#[derive(Debug)]
struct StorageAck<T> {
    row: T,
}

#[derive(Debug)]
enum Write<T> {
    Inserted(StorageAck<T>),
    Existing(T),
    Lost,
}

struct Store {
    pool: SqlitePool,
}

async fn preflight(c: &mut SqliteConnection, table: &str, id: &str) -> Result<()> {
    let statement = match table {
        "window" => {
            "SELECT typeof(settlement),length(settlement) FROM native_runtime_windows WHERE window_id=?"
        }

        "send" => {
            "SELECT typeof(descriptor),length(descriptor),typeof(observation),length(observation),typeof(response_body),length(response_body),typeof(http_attribution_evidence),length(http_attribution_evidence) FROM native_send_claims WHERE send_id=?"
        }

        _ => return Err(invalid()),
    };

    if let Some(row) = sqlx::query(statement)
        .bind(id)
        .fetch_optional(c)
        .await
        .map_err(sql)?
    {
        for index in (0..row.len()).step_by(2) {
            let kind: String = row.try_get(index).map_err(sql)?;

            let len: Option<i64> = row.try_get(index + 1).map_err(sql)?;

            let max = if table == "send" && index == 0 {
                MAX_DESCRIPTOR
            } else {
                MAX_DATA
            } as i64;

            if (kind != "null" && kind != "blob") || len.is_some_and(|n| n < 0 || n > max) {
                return Err(invalid());
            }
        }
    }

    Ok(())
}

async fn window(c: &mut SqliteConnection, id: &str) -> Result<Option<WindowData>> {
    preflight(c, "window", id).await?;

    let Some(r) = sqlx::query("SELECT * FROM native_runtime_windows WHERE window_id=?")
        .bind(id)
        .fetch_optional(c)
        .await
        .map_err(sql)?
    else {
        return Ok(None);
    };

    macro_rules! get {
        ($n:ident) => {
            r.try_get(stringify!($n)).map_err(sql)?
        };
    }

    let run: Vec<u8> = r.try_get("run_id").map_err(sql)?;

    Ok(Some(WindowData {
        window_id: get!(window_id),
        series_id: get!(series_id),
        ordinal: get!(ordinal),
        episode_key: get!(episode_key),
        previous_window_id: get!(previous_window_id),
        run_id: run.try_into().map_err(|_| invalid())?,
        run_status_rowid: get!(run_status_rowid),
        function_run_rowid: get!(function_run_rowid),
        event_rowid: get!(event_rowid),
        source_outbox_id: get!(source_outbox_id),
        schedule_sha256: get!(schedule_sha256),
        anchor_operation_id: get!(anchor_operation_id),
        lane: get!(lane),
        cause: get!(cause),
        scheduled_at_ms: get!(scheduled_at_ms),
        due_at_ms: get!(due_at_ms),
        state: get!(state),
        revision: get!(revision),
        claim_token: get!(claim_token),
        claimed_at_ms: get!(claimed_at_ms),
        claim_until_ms: get!(claim_until_ms),
        settled_at_ms: get!(settled_at_ms),
        settlement: get!(settlement),
    }))
}

async fn send(c: &mut SqliteConnection, id: &str) -> Result<Option<SendData>> {
    preflight(c, "send", id).await?;

    let Some(r) = sqlx::query("SELECT * FROM native_send_claims WHERE send_id=?")
        .bind(id)
        .fetch_optional(c)
        .await
        .map_err(sql)?
    else {
        return Ok(None);
    };

    macro_rules! get {
        ($n:ident) => {
            r.try_get(stringify!($n)).map_err(sql)?
        };
    }

    Ok(Some(SendData {
        send_id: get!(send_id),
        window_id: get!(window_id),
        slot: get!(slot),
        lane: get!(lane),
        operation_id: get!(operation_id),
        descriptor: get!(descriptor),
        descriptor_sha256: get!(descriptor_sha256),
        authorized_at_ms: get!(authorized_at_ms),
        revision: get!(revision),
        observation: get!(observation),
        observation_sha256: get!(observation_sha256),
        response_body: get!(response_body),
        submission_state: get!(submission_state),
        socket_activity_state: get!(socket_activity_state),
        http_transmission_state: get!(http_transmission_state),
        response_state: get!(response_state),
        io_completion_state: get!(io_completion_state),
        http_attribution_profile: get!(http_attribution_profile),
        http_attribution_evidence: get!(http_attribution_evidence),
    }))
}

async fn source(
    c: &mut SqliteConnection,
    run: [u8; 16],
) -> Result<crate::operation_store::RetainedSource> {
    // Cap raw lengths before the shared loader parses any retained JSON.
    let locator = format!("schedule:{}", crate::intake::ulid_string(&run));

    let shape:Option<(String,i64,String,Option<i64>)>=sqlx::query_as("SELECT typeof(payload),length(CAST(payload AS BLOB)),typeof(prepared_payload),length(CAST(prepared_payload AS BLOB)) FROM native_outbox WHERE dedupe_key=?").bind(locator).fetch_optional(&mut *c).await.map_err(sql)?;

    if !shape.is_some_and(|(p, n, w, m)| {
        p == "text"
            && (1..=MAX_DESCRIPTOR as i64).contains(&n)
            && w == "text"
            && m.is_some_and(|n| (1..=MAX_DESCRIPTOR as i64).contains(&n))
    }) {
        return Err(invalid());
    }

    let oversized:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM events e JOIN native_run_status n ON n.event_internal_id=e.internal_id WHERE n.run_id=? AND (length(CAST(e.event_data AS BLOB))>? OR length(CAST(e.event_user AS BLOB))>?))").bind(run.as_slice()).bind(MAX_DESCRIPTOR as i64).bind(MAX_DESCRIPTOR as i64).fetch_one(&mut *c).await.map_err(sql)?;

    if oversized != 0 {
        return Err(invalid());
    }

    crate::operation_store::retained_source_in(c, run)
        .await
        .map_err(|_| invalid())
}

async fn associations(c: &mut SqliteConnection, run: [u8; 16]) -> Result<(i64, i64, i64)> {
    let rows:Vec<(i64,i64,i64)>=sqlx::query_as("SELECT n.rowid,f.rowid,e.rowid FROM native_run_status n JOIN function_runs f ON f.run_id=n.run_id AND f.function_id=n.function_id AND f.event_id=n.event_internal_id JOIN events e ON e.internal_id=n.event_internal_id WHERE n.run_id=? LIMIT 2").bind(run.as_slice()).fetch_all(c).await.map_err(sql)?;

    if rows.len() != 1 {
        return Err(invalid());
    }

    Ok(rows[0])
}

async fn check_window(c: &mut SqliteConnection, w: &WindowData) -> Result<()> {
    if !valid_uuid(&w.window_id)
        || !valid_uuid(&w.series_id)
        || !valid_sha(&w.episode_key)
        || !valid_sha(&w.schedule_sha256)
        || !(0..=2_147_483_647).contains(&w.ordinal)
        || !time(w.scheduled_at_ms)
        || !time(w.due_at_ms)
        || w.due_at_ms < w.scheduled_at_ms
        || !matches!(w.lane.as_str(), "coordination" | "sdk_http")
        || !matches!(
            w.cause.as_str(),
            "initial" | "transport" | "sql" | "native" | "enqueue" | "inspect" | "lease_recovery"
        )
    {
        return Err(invalid());
    }

    let retained = source(c, w.run_id).await?;

    let id = match retained.facts.authority {
        SourceAuthority::Schedule { outbox_id } => outbox_id,
        _ => return Err(invalid()),
    };

    if id != w.source_outbox_id
        || retained.facts.schedule_sha256 != w.schedule_sha256
        || retained.outcome.as_deref() != Some("applied")
        || associations(c, w.run_id).await?
            != (w.run_status_rowid, w.function_run_rowid, w.event_rowid)
    {
        return Err(invalid());
    }

    if let Some(anchor) = &w.anchor_operation_id {
        let op = crate::operation_store::load_snapshot(c, anchor)
            .await
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;

        let facts = &op.operation().envelope().source;

        native_step_state::queue::PreparedQueueOperation::from_bytes(
            op.operation().as_bytes(),
            op.operation().sha256(),
        )
        .map_err(|_| invalid())?;

        if facts != &retained.facts {
            return Err(invalid());
        }
    } else if w.lane == "sdk_http" {
        return Err(invalid());
    }

    if w.ordinal == 0 {
        if w.previous_window_id.is_some() {
            return Err(invalid());
        }
    } else {
        let p = window(c, w.previous_window_id.as_deref().ok_or_else(invalid)?)
            .await?
            .ok_or_else(invalid)?;

        if p.state != "settled"
            || p.ordinal.checked_add(1) != Some(w.ordinal)
            || p.series_id != w.series_id
            || p.episode_key != w.episode_key
            || p.run_id != w.run_id
            || p.source_outbox_id != w.source_outbox_id
            || p.schedule_sha256 != w.schedule_sha256
            || p.lane != w.lane
            || p.anchor_operation_id != w.anchor_operation_id
            || !(1..=30000).contains(&(w.due_at_ms - w.scheduled_at_ms))
        {
            return Err(invalid());
        }
    }

    match w.state.as_str() {
        "scheduled" => {
            if w.revision != 0
                || w.claim_token.is_some()
                || w.claimed_at_ms.is_some()
                || w.claim_until_ms.is_some()
                || w.settled_at_ms.is_some()
                || w.settlement.is_some()
            {
                return Err(invalid());
            }
        }

        "claimed" | "settled" | "halted" => {
            let at = w.claimed_at_ms.ok_or_else(invalid)?;

            if !time(at)
                || at < w.due_at_ms
                || at.checked_add(30000) != w.claim_until_ms
                || w.claim_until_ms.is_none_or(|t| !time(t))
                || w.claim_token.as_ref().is_none_or(|s| !valid_uuid(s))
            {
                return Err(invalid());
            }

            if w.state == "claimed" {
                if w.revision != 1 || w.settlement.is_some() || w.settled_at_ms.is_some() {
                    return Err(invalid());
                }
            } else {
                if w.revision != 2 || w.settled_at_ms.is_none_or(|s| !time(s) || s < at) {
                    return Err(invalid());
                }

                let settlement: SettlementV1 =
                    decode(w.settlement.as_deref().ok_or_else(invalid)?, MAX_DATA)?;

                settlement.validate()?;

                if (w.state == "halted") != (settlement.kind == "blocked") {
                    return Err(invalid());
                }

                validate_settlement_links(c, w, &settlement).await?;
            }
        }

        _ => return Err(invalid()),
    }

    Ok(())
}

async fn validate_settlement_links(
    c: &mut SqliteConnection,
    w: &WindowData,
    s: &SettlementV1,
) -> Result<()> {
    for id in &s.operation_ids {
        let ok:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_operation_intents WHERE operation_id=? AND run_id=? AND source_outbox_id=? AND schedule_sha256=?)").bind(id).bind(w.run_id.as_slice()).bind(w.source_outbox_id).bind(&w.schedule_sha256).fetch_one(&mut *c).await.map_err(sql)?;

        if ok != 1 {
            return Err(invalid());
        }
    }

    for id in &s.send_ids {
        let ok: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_send_claims WHERE send_id=? AND window_id=?)",
        )
        .bind(id)
        .bind(&w.window_id)
        .fetch_one(&mut *c)
        .await
        .map_err(sql)?;

        if ok != 1 {
            return Err(invalid());
        }
    }

    Ok(())
}

async fn check_send(c: &mut SqliteConnection, s: &SendData) -> Result<()> {
    if !valid_uuid(&s.send_id)
        || !time(s.authorized_at_ms)
        || digest(&s.descriptor) != s.descriptor_sha256
    {
        return Err(invalid());
    }

    let d: DescriptorV1 = decode(&s.descriptor, MAX_DESCRIPTOR)?;

    d.validate()?;

    let w = window(c, &s.window_id).await?.ok_or_else(invalid)?;

    check_window(c, &w).await?;

    let retained = source(c, w.run_id).await?;
    if let DescriptorBinding::SdkHttp { max_attempts, .. } = &d.binding
        && *max_attempts != i64::from(retained.source.function().retries) + 1
    {
        return Err(invalid());
    }
    let facts = retained.facts;

    if d.run_id != w.run_id
        || d.source_outbox_id != w.source_outbox_id
        || d.schedule_sha256 != w.schedule_sha256
        || d.anchor_operation_id != w.anchor_operation_id
        || d.source_sha256 != facts.source_sha256
        || d.lane() != s.lane
        || d.operation_id() != s.operation_id.as_deref()
        || s.slot < 1
        || s.slot > if s.lane == "sdk_http" { 1 } else { 3 }
        || s.authorized_at_ms < w.claimed_at_ms.ok_or_else(invalid)?
        || s.authorized_at_ms >= w.claim_until_ms.ok_or_else(invalid)?
        || w.lane
            != if s.lane == "sdk_http" {
                "sdk_http"
            } else {
                "coordination"
            }
    {
        return Err(invalid());
    }

    if let DescriptorBinding::NativeEffect {
        operation_id,
        operation_sha256,
        kind,
    } = &d.binding
    {
        let op = crate::operation_store::load_snapshot(c, operation_id)
            .await
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;

        native_step_state::queue::PreparedQueueOperation::from_bytes(
            op.operation().as_bytes(),
            op.operation().sha256(),
        )
        .map_err(|_| invalid())?;

        let actual_kind =
            serde_json::to_value(op.operation().envelope().kind).map_err(|_| invalid())?;

        if op.operation().sha256() != operation_sha256
            || actual_kind.as_str() != Some(kind)
            || op.operation().envelope().source != facts
        {
            return Err(invalid());
        }
    }

    match s.revision {
        0 => {
            if s.observation.is_some()
                || s.observation_sha256.is_some()
                || s.response_body.is_some()
                || [
                    &s.submission_state,
                    &s.socket_activity_state,
                    &s.http_transmission_state,
                    &s.response_state,
                    &s.io_completion_state,
                    &s.http_attribution_profile,
                ]
                .iter()
                .any(|v| v.is_some())
                || s.http_attribution_evidence.is_some()
            {
                return Err(invalid());
            }
        }

        1 => {
            let raw = s.observation.as_deref().ok_or_else(invalid)?;

            if Some(digest(raw)) != s.observation_sha256 {
                return Err(invalid());
            }

            let report: ObservationV2 = decode(raw, MAX_DATA)?;

            report.validate(s.response_body.as_deref())?;

            if report.send_id != s.send_id
                || report.descriptor_sha256 != s.descriptor_sha256
                || report.lane != s.lane
                || report.submission_state != s.submission_state
                || report.socket_activity_state != s.socket_activity_state
                || report.http_transmission_state != s.http_transmission_state
                || report.response_state != s.response_state
                || report.io_completion_state != s.io_completion_state
                || report.http_attribution_profile != s.http_attribution_profile
                || report.http_attribution_evidence != s.http_attribution_evidence
            {
                return Err(invalid());
            }
        }

        _ => return Err(invalid()),
    }

    Ok(())
}

// Storage integrity intentionally does not require a running lifecycle, absence
// of incident gates, or absence of opaque historical native/C rows.
pub(crate) async fn validate_storage(c: &mut SqliteConnection) -> Result<()> {
    let deadline = Instant::now() + SQL_BUDGET;
    c.lock_handle()
        .await
        .map_err(sql)?
        .set_progress_handler(1000, move || Instant::now() < deadline);
    let result = bounded(validate_storage_inner(c)).await;
    c.lock_handle()
        .await
        .map_err(sql)?
        .remove_progress_handler();
    result
}
async fn validate_storage_inner(c: &mut SqliteConnection) -> Result<()> {
    let mut after = None::<String>;

    loop {
        let id: Option<String> = if let Some(key) = &after {
            sqlx::query_scalar("SELECT window_id FROM native_runtime_windows WHERE window_id>? ORDER BY window_id LIMIT 1").bind(key).fetch_optional(&mut *c).await.map_err(sql)?
        } else {
            sqlx::query_scalar(
                "SELECT window_id FROM native_runtime_windows ORDER BY window_id LIMIT 1",
            )
            .fetch_optional(&mut *c)
            .await
            .map_err(sql)?
        };

        let Some(id) = id else { break };

        let w = window(c, &id).await?.ok_or_else(invalid)?;

        check_window(c, &w).await?;

        after = Some(id);
    }

    after = None;

    loop {
        let id: Option<String> = if let Some(key) = &after {
            sqlx::query_scalar(
                "SELECT send_id FROM native_send_claims WHERE send_id>? ORDER BY send_id LIMIT 1",
            )
            .bind(key)
            .fetch_optional(&mut *c)
            .await
            .map_err(sql)?
        } else {
            sqlx::query_scalar("SELECT send_id FROM native_send_claims ORDER BY send_id LIMIT 1")
                .fetch_optional(&mut *c)
                .await
                .map_err(sql)?
        };

        let Some(id) = id else { break };

        let s = send(c, &id).await?.ok_or_else(invalid)?;

        check_send(c, &s).await?;

        after = Some(id);
    }

    let invalid:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_send_claims s WHERE s.slot<>(SELECT count(*) FROM native_send_claims p WHERE p.window_id=s.window_id AND p.slot<=s.slot))").fetch_one(c).await.map_err(sql)?;

    if invalid != 0 {
        return Err(self::invalid());
    }

    Ok(())
}

async fn execution_gate(
    c: &mut SqliteConnection,
    run: [u8; 16],
    anchor: Option<&str>,
    http: bool,
) -> Result<()> {
    let blocked:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown<>0 OR sealed<>1)
      OR EXISTS(SELECT 1 FROM native_runtime_windows WHERE state='halted')
      OR EXISTS(SELECT 1 FROM native_recovery_blocks) OR EXISTS(SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)
      OR EXISTS(SELECT 1 FROM native_run_status WHERE blocked_reason IS NOT NULL)").fetch_one(&mut *c).await.map_err(sql)?;

    if blocked != 0 {
        return Err("runtime accounting execution blocked by retained obligations".into());
    }

    let active:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_run_status n WHERE n.run_id=? AND n.status IN ('queued','running') AND (?=0 OR n.status='running') AND n.blocked_reason IS NULL AND NOT EXISTS(SELECT 1 FROM function_finishes f WHERE f.run_id=n.run_id) AND NOT EXISTS(SELECT 1 FROM native_finalizations f WHERE f.run_id=n.run_id))").bind(run.as_slice()).bind(i64::from(http)).fetch_one(&mut *c).await.map_err(sql)?;

    if active != 1 {
        return Err(invalid());
    }

    // IDs first, maximum33. Never fetch an unbounded payload inventory.
    let ids:Vec<String>=sqlx::query_scalar("SELECT operation_id FROM native_operation_intents WHERE state NOT IN ('proven','no_effects','superseded') OR evidence IS NULL OR typeof(evidence)<>'blob' OR length(evidence) NOT BETWEEN 1 AND 4194304 OR recovery_halt IS NOT NULL OR revision<>1 ORDER BY operation_id LIMIT 33").fetch_all(&mut *c).await.map_err(sql)?;

    if ids.len() > 1 {
        return Err(invalid());
    }

    for id in ids {
        let snap = crate::operation_store::load_snapshot(c, &id)
            .await
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;

        native_step_state::queue::PreparedQueueOperation::from_bytes(
            snap.operation().as_bytes(),
            snap.operation().sha256(),
        )
        .map_err(|_| invalid())?;

        if snap.state() != crate::operation_store::OperationState::Pending
            || Some(id.as_str()) != anchor
            || http
        {
            return Err(invalid());
        }
    }

    Ok(())
}

fn episode(lane: &str, run: &[u8; 16], source_sha: &str, anchor: &str, action: &Action) -> String {
    let mut h = Sha256::new();

    for bytes in [
        b"runtime-episode-v1".as_slice(),
        lane.as_bytes(),
        run.as_slice(),
        source_sha.as_bytes(),
        anchor.as_bytes(),
        action.as_str().as_bytes(),
    ] {
        h.update((bytes.len() as u64).to_be_bytes());

        h.update(bytes);
    }

    format!("{:x}", h.finalize())
}

impl Store {
    async fn connection(&self) -> Result<sqlx::pool::PoolConnection<sqlx::Sqlite>> {
        let mut c = self.pool.acquire().await.map_err(sql)?;

        // A cancelled/unconfirmed transaction must not return a worker with an
        // expired progress handler or unacknowledged COMMIT to another caller.
        c.close_on_drop();

        sqlx::query("PRAGMA busy_timeout=2000")
            .execute(&mut *c)
            .await
            .map_err(sql)?;

        let deadline = Instant::now() + SQL_BUDGET;

        c.lock_handle()
            .await
            .map_err(sql)?
            .set_progress_handler(1000, move || Instant::now() < deadline);

        Ok(c)
    }

    async fn begin<'a>(
        &self,
        c: &'a mut SqliteConnection,
    ) -> Result<sqlx::Transaction<'a, sqlx::Sqlite>> {
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.map_err(sql)?;

        crate::migrations::validate_schema(
            &mut tx,
            5,
            Some(crate::migrations::latest_native_version()),
        )
        .await?;

        Ok(tx)
    }

    async fn schedule(&self, input: &ScheduleData) -> Result<Write<WindowData>> {
        let operation = async {
            let mut c = self.connection().await?;

            let mut tx = self.begin(&mut c).await?;

            execution_gate(
                &mut tx,
                input.run,
                input.anchor.as_deref(),
                input.lane == "sdk_http",
            )
            .await?;

            let retained = source(&mut tx, input.run).await?;

            if retained.outcome.as_deref() != Some("applied") {
                return Err(invalid());
            }

            let ep = episode(
                &input.lane,
                &input.run,
                &retained.facts.source_sha256,
                input
                    .anchor
                    .as_deref()
                    .unwrap_or(&retained.facts.schedule_sha256),
                &input.action,
            );

            let old: Option<String> = sqlx::query_scalar(
                "SELECT window_id FROM native_runtime_windows WHERE episode_key=? AND ordinal=0",
            )
            .bind(&ep)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql)?;

            if let Some(id) = old {
                let row = window(&mut tx, &id).await?.ok_or_else(invalid)?;

                check_window(&mut tx, &row).await?;

                tx.commit().await.map_err(sql)?;

                return Ok(Write::Existing(row));
            }

            let (n, f, e) = associations(&mut tx, input.run).await?;

            let SourceAuthority::Schedule { outbox_id } = retained.facts.authority else {
                return Err(invalid());
            };

            let w = WindowData {
                window_id: Uuid::new_v4().to_string(),
                series_id: Uuid::new_v4().to_string(),
                ordinal: 0,
                episode_key: ep,
                previous_window_id: None,
                run_id: input.run,
                run_status_rowid: n,
                function_run_rowid: f,
                event_rowid: e,
                source_outbox_id: outbox_id,
                schedule_sha256: retained.facts.schedule_sha256,
                anchor_operation_id: input.anchor.clone(),
                lane: input.lane.clone(),
                cause: input.cause.clone(),
                scheduled_at_ms: input.scheduled_at_ms,
                due_at_ms: input.due_at_ms,
                state: "scheduled".into(),
                revision: 0,
                claim_token: None,
                claimed_at_ms: None,
                claim_until_ms: None,
                settled_at_ms: None,
                settlement: None,
            };

            insert_window(&mut tx, &w).await?;

            exact_window(&mut tx, &w).await?;

            tx.commit().await.map_err(sql)?;

            Ok(Write::Inserted(StorageAck { row: w }))
        };
        bounded(operation).await
    }

    async fn claim(&self, id: &str, now: i64) -> Result<Write<WindowData>> {
        let operation = async {
            let mut c = self.connection().await?;
            let mut tx = self.begin(&mut c).await?;

            let mut w = window(&mut tx, id).await?.ok_or_else(invalid)?;
            check_window(&mut tx, &w).await?;

            execution_gate(
                &mut tx,
                w.run_id,
                w.anchor_operation_id.as_deref(),
                w.lane == "sdk_http",
            )
            .await?;

            if w.state != "scheduled" || now < w.due_at_ms {
                return Ok(Write::Lost);
            }

            let until = now
                .checked_add(30000)
                .filter(|n| time(*n))
                .ok_or_else(invalid)?;
            let token = Uuid::new_v4().to_string();

            let n=sqlx::query("UPDATE native_runtime_windows SET state='claimed',revision=1,claim_token=?,claimed_at_ms=?,claim_until_ms=? WHERE window_id=? AND state='scheduled' AND revision=0 AND due_at_ms<=?").bind(&token).bind(now).bind(until).bind(id).bind(now).execute(&mut *tx).await.map_err(sql)?.rows_affected();

            if n != 1 {
                return Err(invalid());
            }
            w.state = "claimed".into();
            w.revision = 1;
            w.claim_token = Some(token);
            w.claimed_at_ms = Some(now);
            w.claim_until_ms = Some(until);

            exact_window(&mut tx, &w).await?;
            tx.commit().await.map_err(sql)?;
            Ok(Write::Inserted(StorageAck { row: w }))
        };
        bounded(operation).await
    }

    async fn authorize_http(
        &self,
        claim: &StorageAck<WindowData>,
        d: &DescriptorV1,
        now: i64,
    ) -> Result<Write<SendData>> {
        self.authorize(claim, d, None, now).await
    }

    async fn arm_native(
        &self,
        claim: &StorageAck<WindowData>,
        op: &StoredOperation,
        d: &DescriptorV1,
        now: i64,
    ) -> Result<Write<SendData>> {
        self.authorize(claim, d, Some(op), now).await
    }

    async fn authorize(
        &self,
        claim: &StorageAck<WindowData>,
        d: &DescriptorV1,
        op: Option<&StoredOperation>,
        now: i64,
    ) -> Result<Write<SendData>> {
        let operation = async {
            d.validate()?;
            let mut c = self.connection().await?;
            let mut tx = self.begin(&mut c).await?;

            let w = &claim.row;
            exact_window(&mut tx, w).await?;

            if w.state != "claimed"
                || now < w.claimed_at_ms.ok_or_else(invalid)?
                || now >= w.claim_until_ms.ok_or_else(invalid)?
            {
                return Err(invalid());
            }

            let raw = encode(d, MAX_DESCRIPTOR)?;

            let existing: Option<String> = if let Some(op) = op {
                native_step_state::queue::PreparedQueueOperation::from_bytes(
                    op.as_bytes(),
                    op.sha256(),
                )
                .map_err(|_| invalid())?;

                let envelope = op.envelope();

                if d.operation_id() != Some(&envelope.operation_id)
                    || w.lane != "coordination"
                    || envelope.source.run_id != w.run_id
                    || envelope.source.schedule_sha256 != w.schedule_sha256
                    || now >= envelope.send_deadline_ms
                {
                    return Err(invalid());
                }

                sqlx::query_scalar("SELECT send_id FROM native_send_claims WHERE operation_id=?")
                    .bind(&envelope.operation_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(sql)?
            } else {
                if d.lane() != "sdk_http" || w.lane != "sdk_http" {
                    return Err(invalid());
                }

                sqlx::query_scalar(
                    "SELECT send_id FROM native_send_claims WHERE window_id=? AND slot=1",
                )
                .bind(&w.window_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(sql)?
            };

            if let Some(id) = existing {
                let s = send(&mut tx, &id).await?.ok_or_else(invalid)?;
                check_send(&mut tx, &s).await?;

                if s.window_id != w.window_id || s.descriptor != raw {
                    return Err(invalid());
                }

                tx.commit().await.map_err(sql)?;
                return Ok(Write::Existing(s));
            }

            execution_gate(
                &mut tx,
                w.run_id,
                w.anchor_operation_id.as_deref(),
                w.lane == "sdk_http",
            )
            .await?;

            if let Some(op) = op {
                // Existing original journals can never mint a fresh slot/ACK.
                let exists: i64 = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM native_operation_intents WHERE operation_id=?)",
                )
                .bind(&op.envelope().operation_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(sql)?;

                if exists != 0 {
                    return Err(invalid());
                }

                let e = op.envelope();
                let kind = serde_json::to_value(e.kind).map_err(|_| invalid())?;

                let SourceAuthority::Schedule { outbox_id } = e.source.authority else {
                    return Err(invalid());
                };

                let n=sqlx::query("INSERT INTO native_operation_intents(operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES(?,?,?,'schedule',?,?,?,?,?,?)")
                    .bind(&e.operation_id).bind(kind.as_str().ok_or_else(invalid)?).bind(e.source.run_id.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&e.source.schedule_sha256).bind(op.as_bytes()).bind(op.sha256()).bind(e.send_deadline_ms).execute(&mut *tx).await.map_err(sql)?.rows_affected();

                if n != 1 {
                    return Err(invalid());
                }

                let snapshot = crate::operation_store::load_snapshot(&mut tx, &e.operation_id)
                    .await
                    .map_err(|_| invalid())?
                    .ok_or_else(invalid)?;

                if snapshot.operation() != op
                    || snapshot.revision() != 0
                    || snapshot.state() != crate::operation_store::OperationState::Pending
                {
                    return Err(invalid());
                }
            }

            let slot: i64 = sqlx::query_scalar(
                "SELECT coalesce(max(slot),0)+1 FROM native_send_claims WHERE window_id=?",
            )
            .bind(&w.window_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(sql)?;

            let s = SendData {
                send_id: Uuid::new_v4().to_string(),
                window_id: w.window_id.clone(),
                slot,
                lane: d.lane().into(),
                operation_id: d.operation_id().map(str::to_owned),
                descriptor_sha256: digest(&raw),
                descriptor: raw,
                authorized_at_ms: now,
                revision: 0,
                observation: None,
                observation_sha256: None,
                response_body: None,
                submission_state: None,
                socket_activity_state: None,
                http_transmission_state: None,
                response_state: None,
                io_completion_state: None,
                http_attribution_profile: None,
                http_attribution_evidence: None,
            };

            let n=sqlx::query("INSERT INTO native_send_claims(send_id,window_id,slot,lane,operation_id,descriptor,descriptor_sha256,authorized_at_ms,revision) VALUES(?,?,?,?,?,?,?,?,0)").bind(&s.send_id).bind(&s.window_id).bind(s.slot).bind(&s.lane).bind(&s.operation_id).bind(&s.descriptor).bind(&s.descriptor_sha256).bind(now).execute(&mut *tx).await.map_err(sql)?.rows_affected();

            if n != 1 {
                return Err(invalid());
            }
            exact_send(&mut tx, &s).await?;

            exact_window(&mut tx, w).await?;

            execution_gate(
                &mut tx,
                w.run_id,
                op.map(|o| o.envelope().operation_id.as_str())
                    .or(w.anchor_operation_id.as_deref()),
                w.lane == "sdk_http",
            )
            .await?;

            if let Some(op) = op {
                let actual =
                    crate::operation_store::load_snapshot(&mut tx, &op.envelope().operation_id)
                        .await
                        .map_err(|_| invalid())?
                        .ok_or_else(invalid)?;

                if actual.operation() != op
                    || actual.revision() != 0
                    || actual.state() != crate::operation_store::OperationState::Pending
                {
                    return Err(invalid());
                }
            }

            tx.commit().await.map_err(sql)?;
            Ok(Write::Inserted(StorageAck { row: s }))
        };
        bounded(operation).await
    }

    async fn observe(
        &self,
        id: &str,
        report: &ObservationV2,
        body: Option<&[u8]>,
    ) -> Result<Write<SendData>> {
        let operation = async {
            report.validate(body)?;
            let raw = encode(report, MAX_DATA)?;
            let mut c = self.connection().await?;
            let mut tx = self.begin(&mut c).await?;

            let mut s = send(&mut tx, id).await?.ok_or_else(invalid)?;
            check_send(&mut tx, &s).await?;

            if s.send_id != report.send_id
                || s.descriptor_sha256 != report.descriptor_sha256
                || s.lane != report.lane
            {
                return Err(invalid());
            }

            if s.revision == 1 {
                if s.observation.as_deref() != Some(raw.as_slice())
                    || s.response_body.as_deref() != body
                {
                    return Err(invalid());
                }

                tx.commit().await.map_err(sql)?;
                return Ok(Write::Existing(s));
            }

            s.revision = 1;
            s.observation_sha256 = Some(digest(&raw));
            s.observation = Some(raw);
            s.response_body = body.map(<[u8]>::to_vec);

            s.submission_state = report.submission_state.clone();
            s.socket_activity_state = report.socket_activity_state.clone();
            s.http_transmission_state = report.http_transmission_state.clone();
            s.response_state = report.response_state.clone();
            s.io_completion_state = report.io_completion_state.clone();
            s.http_attribution_profile = report.http_attribution_profile.clone();
            s.http_attribution_evidence = report.http_attribution_evidence.clone();

            let n=sqlx::query("UPDATE native_send_claims SET revision=1,observation=?,observation_sha256=?,response_body=?,submission_state=?,socket_activity_state=?,http_transmission_state=?,response_state=?,io_completion_state=?,http_attribution_profile=?,http_attribution_evidence=? WHERE send_id=? AND revision=0 AND descriptor_sha256=?")
                .bind(&s.observation).bind(&s.observation_sha256).bind(&s.response_body).bind(&s.submission_state).bind(&s.socket_activity_state).bind(&s.http_transmission_state).bind(&s.response_state).bind(&s.io_completion_state).bind(&s.http_attribution_profile).bind(&s.http_attribution_evidence).bind(id).bind(&s.descriptor_sha256).execute(&mut *tx).await.map_err(sql)?.rows_affected();

            if n != 1 {
                return Err(invalid());
            }
            exact_send(&mut tx, &s).await?;
            tx.commit().await.map_err(sql)?;
            Ok(Write::Inserted(StorageAck { row: s }))
        };
        bounded(operation).await
    }

    async fn settle(
        &self,
        claim: &StorageAck<WindowData>,
        settlement: &SettlementV1,
        now: i64,
        next: Option<&ScheduleData>,
    ) -> Result<Write<WindowData>> {
        self.settle_snapshot(&claim.row, settlement, now, next)
            .await
    }
    // A cold snapshot is DATA, never a reconstructed claim/send capability.
    // This conditional storage CAS only closes an obligation; a future private
    // integration owner must first classify it using actual sealed provenance.
    async fn settle_snapshot(
        &self,
        original: &WindowData,
        settlement: &SettlementV1,
        now: i64,
        next: Option<&ScheduleData>,
    ) -> Result<Write<WindowData>> {
        let operation = async {
            settlement.validate()?;
            let raw = encode(settlement, MAX_DATA)?;
            let mut c = self.connection().await?;
            let mut tx = self.begin(&mut c).await?;

            let mut w = original.clone();
            exact_window(&mut tx, &w).await?;

            if w.state != "claimed" || !time(now) || now < w.claimed_at_ms.ok_or_else(invalid)? {
                return Err(invalid());
            }

            validate_settlement_links(&mut tx, &w, settlement).await?;

            w.state = if settlement.kind == "blocked" {
                "halted"
            } else {
                "settled"
            }
            .into();
            w.revision = 2;
            w.settled_at_ms = Some(now);
            w.settlement = Some(raw);

            let n=sqlx::query("UPDATE native_runtime_windows SET state=?,revision=2,settled_at_ms=?,settlement=? WHERE window_id=? AND state='claimed' AND revision=1 AND claim_token=?").bind(&w.state).bind(now).bind(&w.settlement).bind(&w.window_id).bind(&w.claim_token).execute(&mut *tx).await.map_err(sql)?.rows_affected();

            if n != 1 {
                return Err(invalid());
            }
            exact_window(&mut tx, &w).await?;

            if let Some(input) = next {
                if w.state != "settled"
                    || input.run != w.run_id
                    || input.anchor != w.anchor_operation_id
                    || input.lane != w.lane
                    || input.scheduled_at_ms < now
                    || !(1..=30000).contains(&(input.due_at_ms - input.scheduled_at_ms))
                {
                    return Err(invalid());
                }

                let retained = source(&mut tx, input.run).await?;

                if episode(
                    &input.lane,
                    &input.run,
                    &retained.facts.source_sha256,
                    input
                        .anchor
                        .as_deref()
                        .unwrap_or(&retained.facts.schedule_sha256),
                    &input.action,
                ) != w.episode_key
                {
                    return Err(invalid());
                }

                execution_gate(
                    &mut tx,
                    input.run,
                    input.anchor.as_deref(),
                    input.lane == "sdk_http",
                )
                .await?;

                let mut successor = w.clone();
                successor.window_id = Uuid::new_v4().to_string();
                successor.ordinal = w.ordinal.checked_add(1).ok_or_else(invalid)?;
                successor.previous_window_id = Some(w.window_id.clone());
                successor.cause = input.cause.clone();
                successor.scheduled_at_ms = input.scheduled_at_ms;
                successor.due_at_ms = input.due_at_ms;
                successor.state = "scheduled".into();
                successor.revision = 0;
                successor.claim_token = None;
                successor.claimed_at_ms = None;
                successor.claim_until_ms = None;
                successor.settled_at_ms = None;
                successor.settlement = None;

                insert_window(&mut tx, &successor).await?;
                exact_window(&mut tx, &successor).await?;
            }

            if w.state == "halted" {
                let prior: Option<String> = sqlx::query_scalar(
                    "SELECT blocked_reason FROM native_run_status WHERE run_id=?",
                )
                .bind(w.run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .map_err(sql)?;

                let n=sqlx::query("UPDATE native_run_status SET blocked_reason=? WHERE run_id=? AND blocked_reason IS NULL").bind(&settlement.reason).bind(w.run_id.as_slice()).execute(&mut *tx).await.map_err(sql)?.rows_affected();

                if n != u64::from(prior.is_none()) {
                    return Err(invalid());
                }

                let reason: Option<String> = sqlx::query_scalar(
                    "SELECT blocked_reason FROM native_run_status WHERE run_id=?",
                )
                .bind(w.run_id.as_slice())
                .fetch_one(&mut *tx)
                .await
                .map_err(sql)?;

                if reason != Some(prior.unwrap_or_else(|| settlement.reason.clone())) {
                    return Err(invalid());
                }
            }

            tx.commit().await.map_err(sql)?;
            Ok(Write::Inserted(StorageAck { row: w }))
        };
        bounded(operation).await
    }

    async fn inventory(&self, now: i64) -> Result<Vec<WindowData>> {
        let operation = async {
            if !time(now) {
                return Err(invalid());
            }
            let mut c = self.connection().await?;
            let mut tx = c.begin().await.map_err(sql)?;

            let ids:Vec<String>=sqlx::query_scalar("SELECT window_id FROM native_runtime_windows WHERE state='scheduled' AND due_at_ms<=? UNION ALL SELECT window_id FROM native_runtime_windows WHERE state='claimed' AND claim_until_ms<=? LIMIT 33").bind(now).bind(now).fetch_all(&mut *tx).await.map_err(sql)?;

            if ids.len() > 32 {
                return Err("runtime accounting inventory overflow; deferred".into());
            }

            let mut rows = Vec::new();
            for id in ids {
                let w = window(&mut tx, &id).await?.ok_or_else(invalid)?;
                check_window(&mut tx, &w).await?;
                rows.push(w);
            }

            tx.commit().await.map_err(sql)?;
            Ok(rows)
        };
        bounded(operation).await
    }
}

async fn insert_window(c: &mut SqliteConnection, w: &WindowData) -> Result<()> {
    let n=sqlx::query("INSERT INTO native_runtime_windows(window_id,series_id,ordinal,episode_key,previous_window_id,run_id,run_status_rowid,function_run_rowid,event_rowid,source_outbox_id,schedule_sha256,anchor_operation_id,lane,cause,scheduled_at_ms,due_at_ms,state,revision) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'scheduled',0)").bind(&w.window_id).bind(&w.series_id).bind(w.ordinal).bind(&w.episode_key).bind(&w.previous_window_id).bind(w.run_id.as_slice()).bind(w.run_status_rowid).bind(w.function_run_rowid).bind(w.event_rowid).bind(w.source_outbox_id).bind(&w.schedule_sha256).bind(&w.anchor_operation_id).bind(&w.lane).bind(&w.cause).bind(w.scheduled_at_ms).bind(w.due_at_ms).execute(c).await.map_err(sql)?.rows_affected();

    if n != 1 {
        return Err(invalid());
    }

    Ok(())
}

async fn exact_window(c: &mut SqliteConnection, w: &WindowData) -> Result<()> {
    if window(c, &w.window_id).await?.as_ref() != Some(w) {
        return Err(invalid());
    }

    check_window(c, w).await
}

async fn exact_send(c: &mut SqliteConnection, s: &SendData) -> Result<()> {
    if send(c, &s.send_id).await?.as_ref() != Some(s) {
        return Err(invalid());
    }

    check_send(c, s).await
}

#[cfg(test)]
mod tests {

    use super::*;

    use native_step_state::{
        RunIdentity,
        operation::{OperationKind, SemanticFacts, SourceFacts, StorageEnvelopeV1},
        schedule::{ScheduleEvent, ScheduleFunction, ScheduleSourceV1},
    };

    use serde_json::json;

    use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};

    use std::{collections::BTreeMap, path::Path};

    use tempfile::TempDir;

    const NOW: i64 = 1_800_000_000_000;

    const RUN: [u8; 16] = [1; 16];

    const EVENT: [u8; 16] = [2; 16];

    async fn open(path: &Path, fk: bool, recursive: bool) -> SqlitePool {
        SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .foreign_keys(fk)
                    .pragma("recursive_triggers", if recursive { "ON" } else { "OFF" })
                    .journal_mode(SqliteJournalMode::Wal)
                    .busy_timeout(Duration::from_secs(1)),
            )
            .await
            .unwrap()
    }

    async fn database(fk: bool, recursive: bool) -> (TempDir, Store) {
        let d = tempfile::tempdir().unwrap();

        let pool = open(&d.path().join("accounting.sqlite"), fk, recursive).await;

        crate::migrations::migrate(&pool).await.unwrap();

        (d, Store { pool })
    }

    async fn exec(pool: &SqlitePool, sql: &str) {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(pool)
            .await
            .unwrap();
    }

    // Synthetic canonical storage DATA. This deliberately creates no native
    // store, authenticated owner, socket, receipt or service-send permission.
    async fn fixture(store: &Store) -> StoredOperation {
        let source = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: crate::intake::ulid_string(&RUN),
                function_id: "00000000-0000-0000-0000-000000000001".into(),
                account_id: "00000000-0000-4000-a000-000000000000".into(),
                env_id: "00000000-0000-4000-b000-000000000000".into(),
                app_id: "00000000-0000-4000-c000-000000000000".into(),
            },
            internal_event_id: crate::intake::ulid_string(&EVENT),
            function: ScheduleFunction {
                version: 1,
                name: "function".into(),
                slug: "test/function".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://127.0.0.1:9999/step".into(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "external".into(),
                name: "test/accounting".into(),
                data: json!({}),
                ts: NOW,
                v: None,
                user: json!({}),
            },
            received_at_ms: NOW,
            scheduled_at_ms: NOW,
            batch: None,
        };

        let payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();

        let p = native_step_state::schedule::prepare(&source, NOW).unwrap();

        sqlx::query("INSERT INTO events(rowid,internal_id,source,event_id,event_name,event_ts) VALUES(-7,?,X'00FF0061','external','test/accounting','2027-01-15 08:00:00')").bind(EVENT.as_slice()).execute(&store.pool).await.unwrap();

        sqlx::query("INSERT INTO function_runs(rowid,run_id,function_id,function_version,event_id,workspace_id,cron) VALUES(0,?,?,1,?,?,?)").bind(RUN.as_slice()).bind(&source.identity.function_id).bind(EVENT.as_slice()).bind(&source.identity.env_id).bind("before\0after").execute(&store.pool).await.unwrap();

        sqlx::query("INSERT INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(-3,?,?,?,'queued')").bind(RUN.as_slice()).bind(&source.identity.function_id).bind(EVENT.as_slice()).execute(&store.pool).await.unwrap();

        let id=sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256,outcome,completed_at) VALUES(?,?,?,'schedule_run',?,?,?,'applied','raw completion')").bind(&source.identity.account_id).bind(&source.identity.env_id).bind(format!("schedule:{}",source.identity.run_id)).bind(&payload).bind(std::str::from_utf8(p.as_bytes()).unwrap()).bind(p.digest()).execute(&store.pool).await.unwrap().last_insert_rowid();

        let run = &source.identity.run_id;

        let function = &source.identity.function_id;

        let account = &source.identity.account_id;

        let item = p.item_id();

        let raw = p.queue_item();

        StoredOperation::new(StorageEnvelopeV1{
storage_version:1,operation_id:Uuid::new_v4().to_string(),kind:OperationKind::Claim,source:SourceFacts{
authority:SourceAuthority::Schedule{
outbox_id:id}
,run_id:RUN,source_sha256:digest(payload.as_bytes()),source_payload:payload,schedule_sha256:p.digest().into()}
,send_deadline_ms:NOW+30000,prestate:json!([1,false,false,false,raw,false,false,false,false,false,false]).to_string(),semantic:SemanticFacts{
expected_owner:None,owner_expiry_ms:None,predecessor_lineage:json!({
"schedule_witness":std::str::from_utf8(p.as_bytes()).unwrap()}
).to_string(),explicit_keys:vec![format!("{{estate:{run}}}:native:run:{run}"),"{queue}:queue:item".into(),"{queue}:partition:item".into(),format!("{{queue}}:queue:sorted:{function}"),"{queue}:concurrency:sorted".into(),format!("{{queue}}:scavenger:{function}:sorted"),"{queue}:partition:sorted".into(),"{queue}:accounts:sorted".into(),format!("{{queue}}:accounts:{account}:partition:sorted"),format!("{{queue}}:idx:run:{run}"),format!("{{queue}}:queue:status:{function}:start"),format!("{{queue}}:queue:item:peek:{item}"),format!("{{estate:{run}}}:metadata:{run}")],mutation:json!({
"expected":{
"phase":"scheduled","cur":item,"epoch":0,"tok":"","exp":0,"lease":""}
,"raw":raw,"item_id":item,"item_kind":"start","next_token":Uuid::new_v4().to_string(),"entropy":"0123456789ABCDEF"}
).to_string(),saved_output:None,prepared_successor:None}
}
).unwrap()
    }

    fn schedule_input() -> ScheduleData {
        ScheduleData {
            run: RUN,
            anchor: None,
            lane: "coordination".into(),
            cause: "initial".into(),
            action: Action::Claim,
            scheduled_at_ms: NOW,
            due_at_ms: NOW,
        }
    }

    fn ack<T: std::fmt::Debug>(w: Write<T>) -> StorageAck<T> {
        match w {
            Write::Inserted(a) => a,
            other => panic!("fresh storage insert required: {other:?}"),
        }
    }

    async fn scheduled(s: &Store) -> StorageAck<WindowData> {
        ack(s.schedule(&schedule_input()).await.unwrap())
    }

    async fn claimed(s: &Store) -> StorageAck<WindowData> {
        let w = scheduled(s).await;

        ack(s.claim(&w.row.window_id, NOW).await.unwrap())
    }

    fn descriptor(op: &StoredOperation, anchor: Option<String>, http: bool) -> DescriptorV1 {
        let e = op.envelope();

        DescriptorV1 {
            v: 1,
            run_id: RUN,
            source_outbox_id: 1,
            schedule_sha256: e.source.schedule_sha256.clone(),
            anchor_operation_id: anchor,
            source_sha256: e.source.source_sha256.clone(),
            binding: if http {
                DescriptorBinding::SdkHttp {
                    request_id: "request".into(),
                    job_id: "job".into(),
                    item_id: "item".into(),
                    generation: 1,
                    attempt: 0,
                    max_attempts: 1,
                    request_version: -1,
                    request_body_sha256: digest(b"request"),
                    owner_observation_sha256: digest(b"synthetic storage DATA only"),
                }
            } else {
                DescriptorBinding::NativeEffect {
                    operation_id: e.operation_id.clone(),
                    operation_sha256: op.sha256().into(),
                    kind: "claim".into(),
                }
            },
        }
    }

    fn report(s: &SendData) -> ObservationV2 {
        let http = s.lane == "sdk_http";

        ObservationV2 {
            v: 2,
            lane: s.lane.clone(),
            send_id: s.send_id.clone(),
            descriptor_sha256: s.descriptor_sha256.clone(),
            phase: if http { "restart" } else { "native" }.into(),
            outcome: if http {
                "unknown_after_restart"
            } else {
                "native_result"
            }
            .into(),
            transport_code: None,
            error_context: None,
            socket_positive_calls: None,
            socket_positive_bytes: None,
            socket_first_positive_at_ms: None,
            response_status: None,
            response_version: None,
            no_retry: None,
            raw_retry_after: None,
            retry_at_ms: None,
            body_profile: None,
            body_sha256: None,
            native_observation: (!http).then(|| "SQL DATA, not native proof".into()),
            submission_state: http.then(|| "unknown".into()),
            socket_activity_state: http.then(|| "unknown".into()),
            http_transmission_state: http.then(|| "unknown".into()),
            response_state: http.then(|| "unknown".into()),
            io_completion_state: http.then(|| "unconfirmed".into()),
            http_attribution_profile: None,
            http_attribution_evidence: None,
        }
    }

    fn settlement(kind: &str) -> SettlementV1 {
        SettlementV1 {
            v: 1,
            kind: kind.into(),
            reason: "storage DATA only".into(),
            operation_ids: vec![],
            send_ids: vec![],
        }
    }

    // Independent raw SQLite value snapshot: type + complete bytes, including
    // NUL suffixes, BLOBs and physical rowids. No JSON normalization or .quote().
    async fn snapshot(pool: &SqlitePool, exclude_new: bool) -> BTreeMap<String, Vec<Vec<String>>> {
        let tables:Vec<(String,String)>=sqlx::query_as("SELECT name,sql FROM sqlite_master WHERE type='table' AND name<>'native_schema_version' ORDER BY name").fetch_all(pool).await.unwrap();

        let mut answer = BTreeMap::new();

        for (name, ddl) in tables {
            if exclude_new
                && matches!(
                    name.as_str(),
                    "native_runtime_windows"
                        | "native_send_claims"
                        | "native_pauses"
                        | "native_gcra"
                        | "native_cron_schedules"
                        | "native_run_timeouts"
                        | "native_singletons"
                        | "native_debounces"
                        | "native_debounce_pointers"
                        | "native_batches"
                        | "native_batch_items"
                )
            {
                continue;
            }

            let columns: Vec<String> = sqlx::query_scalar(
                "SELECT name FROM pragma_table_xinfo(?) WHERE hidden=0 ORDER BY cid",
            )
            .bind(&name)
            .fetch_all(pool)
            .await
            .unwrap();

            let mut projection = vec![];

            if !ddl.to_ascii_uppercase().contains("WITHOUT ROWID") {
                projection.push("typeof(rowid)||':'||hex(CAST(rowid AS BLOB))".into());
            }

            projection.extend(
                columns
                    .iter()
                    .map(|c| format!("typeof(\"{c}\")||':'||hex(CAST(\"{c}\" AS BLOB))")),
            );

            let query = format!("SELECT {} FROM \"{name}\"", projection.join(","));

            let rows = sqlx::query(sqlx::AssertSqlSafe(query))
                .fetch_all(pool)
                .await
                .unwrap();

            let mut rows: Vec<Vec<String>> = rows
                .iter()
                .map(|r| (0..r.len()).map(|i| r.get(i)).collect())
                .collect();

            rows.sort();

            answer.insert(name, rows);
        }

        answer
    }

    async fn refuse(pool: &SqlitePool, statement: &str) {
        let before = snapshot(pool, false).await;

        assert!(
            sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
                .execute(pool)
                .await
                .is_err(),
            "retention accepted: {statement}"
        );

        assert_eq!(
            snapshot(pool, false).await,
            before,
            "all rows/victims must roll back: {statement}"
        );
    }

    #[tokio::test]
    async fn storage_window_native_http_cas_and_no_new_ack_on_existing() {
        let (_dir, s) = database(false, false).await;

        let op = fixture(&s).await;

        let w = scheduled(&s).await;

        assert!(matches!(
            s.schedule(&schedule_input()).await.unwrap(),
            Write::Existing(_)
        ));

        assert!(matches!(
            s.claim(&w.row.window_id, NOW - 1).await.unwrap(),
            Write::Lost
        ));

        let claim = ack(s.claim(&w.row.window_id, NOW).await.unwrap());

        assert!(matches!(
            s.claim(&w.row.window_id, NOW).await.unwrap(),
            Write::Lost
        ));

        let sd = descriptor(&op, None, false);

        let sent = ack(s.arm_native(&claim, &op, &sd, NOW).await.unwrap());

        assert!(matches!(
            s.arm_native(&claim, &op, &sd, NOW).await.unwrap(),
            Write::Existing(_)
        ));

        assert_eq!(sent.row.slot, 1);

        let observed = report(&sent.row);

        let seen = ack(s.observe(&sent.row.send_id, &observed, None).await.unwrap());

        assert_eq!(seen.row.revision, 1);

        assert!(matches!(
            s.observe(&sent.row.send_id, &observed, None).await.unwrap(),
            Write::Existing(_)
        ));

        let mut conflict = observed.clone();

        conflict.native_observation = Some("different".into());

        assert!(s.observe(&sent.row.send_id, &conflict, None).await.is_err());

        // Synthetic journal progress only, explicitly not an authenticated receipt.
        sqlx::query("UPDATE native_operation_intents SET state='proven',revision=1,evidence=? WHERE operation_id=?").bind(b"storage-only attestation".as_slice()).bind(&op.envelope().operation_id).execute(&s.pool).await.unwrap();

        exec(
            &s.pool,
            "UPDATE native_run_status SET status='running',updated_at='later' WHERE rowid=-3",
        )
        .await;

        let mut http = schedule_input();

        http.anchor = Some(op.envelope().operation_id.clone());

        http.lane = "sdk_http".into();

        http.action = Action::HttpExchange;

        let h = ack(s.schedule(&http).await.unwrap());

        let hc = ack(s.claim(&h.row.window_id, NOW).await.unwrap());

        let mut hd = descriptor(&op, http.anchor.clone(), true);
        let mut wrong_budget = hd.clone();
        if let DescriptorBinding::SdkHttp { max_attempts, .. } = &mut wrong_budget.binding {
            *max_attempts = 2;
        }
        let before = snapshot(&s.pool, false).await;
        assert!(s.authorize_http(&hc, &wrong_budget, NOW).await.is_err());
        assert_eq!(snapshot(&s.pool, false).await, before);
        // Native codecs admit request versions through signed32 MAX. Storage
        // must retain that DATA range without inventing a narrower wire profile.
        if let DescriptorBinding::SdkHttp {
            request_version, ..
        } = &mut hd.binding
        {
            *request_version = i64::from(i32::MAX);
        }
        let hs = ack(s.authorize_http(&hc, &hd, NOW).await.unwrap());

        assert!(matches!(
            s.authorize_http(&hc, &hd, NOW).await.unwrap(),
            Write::Existing(_)
        ));

        let mut hr = report(&hs.row);

        hr.phase = "complete".into();

        hr.outcome = "response".into();

        hr.submission_state = Some("submitted".into());

        hr.socket_activity_state = Some("some".into());

        hr.socket_positive_calls = Some(1);

        hr.socket_positive_bytes = Some(12);

        hr.socket_first_positive_at_ms = Some(NOW);

        hr.response_state = Some("complete".into());

        hr.response_status = Some(200);

        hr.io_completion_state = Some("complete".into());

        hr.body_profile = Some("normalized_response".into());

        hr.body_sha256 = Some(digest(b""));

        ack(s.observe(&hs.row.send_id, &hr, Some(b"")).await.unwrap());

        assert_eq!(
            send(&mut s.pool.acquire().await.unwrap(), &hs.row.send_id)
                .await
                .unwrap()
                .unwrap()
                .http_transmission_state
                .as_deref(),
            Some("unknown")
        );

        let mut fake = hr.clone();

        fake.http_transmission_state = Some("observed".into());

        fake.http_attribution_profile = Some("invented-profile".into());

        fake.http_attribution_evidence = Some(vec![1]);

        assert!(s.observe(&hs.row.send_id, &fake, Some(b"")).await.is_err());

        ack(s
            .settle(&claim, &settlement("complete"), NOW + 1, None)
            .await
            .unwrap());
        let mut anchored = schedule_input();
        anchored.anchor = Some(op.envelope().operation_id.clone());
        anchored.action = Action::RecoverOriginal;
        let aw = ack(s.schedule(&anchored).await.unwrap());
        let claim = ack(s.claim(&aw.row.window_id, NOW).await.unwrap());
        let mut next = anchored;

        next.cause = "inspect".into();

        next.scheduled_at_ms = NOW + 1;

        next.due_at_ms = NOW + 2;

        let end = ack(s
            .settle(&claim, &settlement("wait_original"), NOW + 1, Some(&next))
            .await
            .unwrap());

        assert_eq!(end.row.revision, 2);

        assert!(
            s.settle(&claim, &settlement("complete"), NOW + 1, None)
                .await
                .is_err()
        );

        assert!(s.inventory(NOW + 1).await.unwrap().is_empty());

        let ready = s.inventory(NOW + 2).await.unwrap();

        assert_eq!(ready.len(), 1);

        assert_eq!(ready[0].ordinal, 1);

        assert_eq!(ready[0].due_at_ms, NOW + 2);

        let cold = open(&_dir.path().join("accounting.sqlite"), false, false).await;

        crate::migrations::migrate(&cold).await.unwrap();

        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_send_claims")
            .fetch_one(&cold)
            .await
            .unwrap();

        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn storage_all_pragma_pairs_raw_bytes_physical_victims_and_progress() {
        for fk in [false, true] {
            for recursive in [false, true] {
                let (_d, s) = database(fk, recursive).await;

                fixture(&s).await;

                let w = scheduled(&s).await;

                let run = format!(
                    "X'{}'",
                    RUN.iter().map(|b| format!("{b:02x}")).collect::<String>()
                );

                let event = format!(
                    "X'{}'",
                    EVENT.iter().map(|b| format!("{b:02x}")).collect::<String>()
                );

                for statement in [
                "DELETE FROM native_runtime_windows".into(),"DELETE FROM native_run_status WHERE rowid=-3".into(),"DELETE FROM function_runs WHERE rowid=0".into(),"DELETE FROM events WHERE rowid=-7".into(),"DELETE FROM native_outbox WHERE id=1".into(),
                "UPDATE function_runs SET cron=CAST(X'6265666F7265006368616E676564' AS TEXT) WHERE rowid=0".into(),
                "UPDATE events SET source=X'00FF0062' WHERE rowid=-7".into(),
                "UPDATE events SET source=CAST(source AS TEXT) WHERE rowid=-7".into(),
                "UPDATE native_run_status SET rowid=-8 WHERE rowid=-3".into(),
                "INSERT OR REPLACE INTO events(rowid,event_id,event_name,event_ts) VALUES(-7,'changed','changed','raw')".into(),
                format!("INSERT INTO events(internal_id,event_id,event_name,event_ts) VALUES({event},'duplicate','duplicate','raw')"),
                format!("INSERT INTO function_runs(run_id,function_version,event_id) VALUES({run},1,{event})"),
                format!("INSERT OR REPLACE INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(9,{run},'changed',{event},'queued')"),
                format!("INSERT OR REPLACE INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(-3,X'03030303030303030303030303030303','changed',{event},'queued')"),
                "INSERT OR REPLACE INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload) VALUES(2,'a','w',(SELECT dedupe_key FROM native_outbox WHERE id=1),'schedule_run','changed')".into(),
                "UPDATE native_runtime_windows SET due_at_ms=due_at_ms+1".into(),
                "INSERT OR REPLACE INTO native_runtime_windows SELECT * FROM native_runtime_windows".into(),
            ] {
refuse(&s.pool,&statement).await;
}

                // Separate implicit rowid victim, reached from an unlinked OLD row.
                exec(&s.pool,"INSERT INTO events(rowid,internal_id,event_id,event_name,event_ts) VALUES(20,X'03030303030303030303030303030303','other','other','raw')").await;

                refuse(
                    &s.pool,
                    "UPDATE OR REPLACE events SET rowid=-7 WHERE rowid=20",
                )
                .await;

                exec(&s.pool,&format!("INSERT INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(20,X'03030303030303030303030303030303','other',{event},'queued')")).await;

                refuse(
                    &s.pool,
                    "UPDATE OR REPLACE native_run_status SET rowid=-3 WHERE rowid=20",
                )
                .await;

                // Multi-row statement must restore its unrelated first write, too.
                refuse(&s.pool,"INSERT OR REPLACE INTO events(rowid,event_id,event_name,event_ts) VALUES(30,'earlier','earlier','raw'),(-7,'changed','changed','raw')").await;

                // No-op/IGNORE/DO NOTHING are legal SQL but never new acknowledgements.
                let before = snapshot(&s.pool, false).await;

                exec(&s.pool,"INSERT INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload) VALUES(1,'a','w','different','schedule_run','changed') ON CONFLICT(id) DO NOTHING").await;

                assert_eq!(snapshot(&s.pool, false).await, before);

                exec(&s.pool,"UPDATE native_outbox SET attempts=attempts+1,last_error='diagnostic' WHERE id=1; UPDATE native_run_status SET status='running',updated_at='later',blocked_reason='retained diagnostic' WHERE rowid=-3").await;

                let mut c = s.pool.acquire().await.unwrap();

                validate_storage(&mut c).await.unwrap();

                drop(c);

                assert!(
                    s.claim(&w.row.window_id, NOW).await.is_err(),
                    "storage progress cannot bypass execution gate"
                );
            }
        }
    }

    #[tokio::test]
    async fn storage_every_linked_baseline_column_is_raw_immutable() {
        let (_d, s) = database(false, false).await;

        fixture(&s).await;

        scheduled(&s).await;

        for (table, key) in [("function_runs", "rowid=0"), ("events", "rowid=-7")] {
            let cols: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_xinfo(?) ORDER BY cid")
                    .bind(table)
                    .fetch_all(&s.pool)
                    .await
                    .unwrap();

            for col in cols {
                refuse(&s.pool,&format!("UPDATE {table} SET \"{col}\"=CAST(coalesce(CAST(\"{col}\" AS BLOB),X'')||X'0078' AS BLOB) WHERE {key}")).await;
            }
        }

        for col in ["run_id", "function_id", "event_internal_id", "created_at"] {
            refuse(&s.pool,&format!("UPDATE native_run_status SET {col}=CAST(CAST({col} AS BLOB)||X'0078' AS BLOB) WHERE rowid=-3")).await;
        }
    }

    #[tokio::test]
    async fn storage_unique_series_root_predecessor_operation_slots_and_terminal_observation() {
        let (_d, s) = database(false, false).await;

        let op = fixture(&s).await;

        let w = scheduled(&s).await;

        let mut c = s.pool.acquire().await.unwrap();

        let mut alternate = w.row.clone();

        alternate.window_id = Uuid::new_v4().to_string();

        alternate.series_id = Uuid::new_v4().to_string();

        assert!(insert_window(&mut c, &alternate).await.is_err());

        alternate.episode_key = digest(b"different phase");

        alternate.series_id = w.row.series_id.clone();

        assert!(insert_window(&mut c, &alternate).await.is_err());

        drop(c);

        let claim = ack(s.claim(&w.row.window_id, NOW).await.unwrap());

        let d = descriptor(&op, None, false);

        let a = ack(s.arm_native(&claim, &op, &d, NOW).await.unwrap());

        refuse(
            &s.pool,
            "INSERT OR REPLACE INTO native_send_claims SELECT * FROM native_send_claims",
        )
        .await;

        refuse(&s.pool, "DELETE FROM native_send_claims").await;

        refuse(
            &s.pool,
            "UPDATE native_send_claims SET descriptor=descriptor||X'00'",
        )
        .await;

        refuse(
            &s.pool,
            "UPDATE native_send_claims SET operation_id='different'",
        )
        .await;

        let r = report(&a.row);

        ack(s.observe(&a.row.send_id, &r, None).await.unwrap());

        refuse(
            &s.pool,
            "UPDATE native_send_claims SET revision=0,observation=NULL,observation_sha256=NULL",
        )
        .await;

        let old = snapshot(&s.pool, false).await;

        let mut next = schedule_input();

        next.scheduled_at_ms = NOW + 1;

        next.due_at_ms = NOW + 30002;

        assert!(
            s.settle(&claim, &settlement("complete"), NOW + 1, Some(&next))
                .await
                .is_err()
        );

        assert_eq!(snapshot(&s.pool, false).await, old);

        let halt = ack(s
            .settle(&claim, &settlement("blocked"), NOW + 1, None)
            .await
            .unwrap());

        assert_eq!(halt.row.state, "halted");

        assert!(matches!(
            s.schedule(&schedule_input()).await,
            Err(_) | Ok(Write::Existing(_))
        ));
    }

    #[tokio::test]
    async fn storage_ignored_and_after_trigger_corruption_rollback_without_ack() {
        for fault in ["ignore", "after_progress", "nested_ignore"] {
            let (_d, s) = database(false, false).await;

            fixture(&s).await;

            let before = snapshot(&s.pool, false).await;

            match fault {

                "ignore"=>exec(&s.pool,"CREATE TRIGGER fault_window BEFORE INSERT ON native_runtime_windows BEGIN SELECT RAISE(IGNORE); END").await,
                "after_progress"=>exec(&s.pool,"CREATE TRIGGER fault_window AFTER INSERT ON native_runtime_windows BEGIN UPDATE native_runtime_windows SET state='claimed',revision=1,claim_token='00000000-0000-4000-a000-000000000001',claimed_at_ms=NEW.due_at_ms,claim_until_ms=NEW.due_at_ms+30000 WHERE window_id=NEW.window_id; END").await,
                _=>{

                    let cols="window_id,series_id,ordinal,episode_key,previous_window_id,run_id,run_status_rowid,function_run_rowid,event_rowid,source_outbox_id,schedule_sha256,anchor_operation_id,lane,cause,scheduled_at_ms,due_at_ms,state,revision";

                    let vals=cols.split(',').map(|c|format!("NEW.{c}")).collect::<Vec<_>>().join(",");

                    exec(&s.pool,&format!("CREATE TRIGGER fault_window BEFORE INSERT ON native_runtime_windows BEGIN INSERT INTO native_runtime_windows({cols}) VALUES({vals}); SELECT RAISE(IGNORE); END")).await;

                }

            }

            assert!(
                s.schedule(&schedule_input()).await.is_err(),
                "no ack for {fault}"
            );

            assert_eq!(
                snapshot(&s.pool, false).await,
                before,
                "whole transaction rollback: {fault}"
            );
        }

        let (_d, s) = database(false, false).await;

        let op = fixture(&s).await;

        let claim = claimed(&s).await;

        exec(&s.pool,"CREATE TRIGGER fault_send BEFORE INSERT ON native_send_claims BEGIN SELECT RAISE(IGNORE); END").await;

        let before = snapshot(&s.pool, false).await;

        assert!(
            s.arm_native(&claim, &op, &descriptor(&op, None, false), NOW)
                .await
                .is_err()
        );

        assert_eq!(
            snapshot(&s.pool, false).await,
            before,
            "ignored slot rolls back inserted journal"
        );

        exec(&s.pool, "DROP TRIGGER fault_send").await;

        let a = ack(s
            .arm_native(&claim, &op, &descriptor(&op, None, false), NOW)
            .await
            .unwrap());

        exec(&s.pool,"CREATE TRIGGER fault_observe BEFORE UPDATE ON native_send_claims BEGIN SELECT RAISE(IGNORE); END").await;

        let before = snapshot(&s.pool, false).await;

        assert!(
            s.observe(&a.row.send_id, &report(&a.row), None)
                .await
                .is_err()
        );

        assert_eq!(snapshot(&s.pool, false).await, before);
    }

    #[tokio::test]
    async fn storage_missing_associations_and_global_legacy_unsupported_pending_block_only_execution()
     {
        for case in [
            "missing_event",
            "duplicate_event",
            "missing_run",
            "pending_source",
            "skipped_source",
            "legacy",
            "unsealed",
            "unsupported_pending",
            "owner_operation_without_anchor",
        ] {
            let (_d, s) = database(false, false).await;

            let op = fixture(&s).await;

            match case {

                "missing_event"=>exec(&s.pool,"DELETE FROM events").await,
                "duplicate_event"=>exec(&s.pool,"INSERT INTO events SELECT * FROM events").await,
                "missing_run"=>exec(&s.pool,"DELETE FROM function_runs").await,
                "pending_source"|"skipped_source"=>{

                    exec(&s.pool,"DROP TRIGGER native_outbox_outcome_immutable").await;

                    exec(&s.pool,if case=="pending_source" {
"UPDATE native_outbox SET outcome=NULL,completed_at=NULL"}
else{
"UPDATE native_outbox SET outcome='skipped'"}
).await;

                    // Restore exact schema after constructing the inadmissible
                    // storage state; no weakened catalog gate is exercised.
                    let ddl=include_str!("../native_migrations/000003_recovery_contract.sql");
let trigger=ddl.split("CREATE TRIGGER native_outbox_outcome_immutable").nth(1).unwrap().split("END;").next().unwrap();
exec(&s.pool,&format!("CREATE TRIGGER native_outbox_outcome_immutable{trigger}END;")).await;

                }

                "owner_operation_without_anchor"=>{
                    insert_archival(&s.pool, &op).await;
                    exec(&s.pool,"UPDATE native_operation_intents SET state='proven',revision=1,evidence=X'00FF'").await;
                }
                "legacy"=>{

                    // An actual native5 legacy inventory is produced by the old
                    // migration in the upgrade test; here retain a fresh opaque
                    // unrelated C receipt as unsealed for the same global gate.
                    exec(&s.pool,"INSERT INTO native_finalizations(run_id,payload) VALUES(zeroblob(16),'unsealed opaque')").await;

                }

                "unsealed"=>exec(&s.pool,"INSERT INTO native_finalizations(run_id,payload) VALUES(zeroblob(16),'unsealed opaque')").await,
                _=>{

                    let mut e=op.envelope().clone();
e.semantic.mutation="{\"historical\":true}".into();
let archived=StoredOperation::new(e).unwrap();

                    insert_archival(&s.pool,&archived).await;

                }

            }

            assert!(
                s.schedule(&schedule_input()).await.is_err(),
                "execution admitted {case}"
            );

            let n: i64 = sqlx::query_scalar("SELECT count(*) FROM native_runtime_windows")
                .fetch_one(&s.pool)
                .await
                .unwrap();

            assert_eq!(n, 0);

            if case == "unsupported_pending" {
                crate::migrations::migrate(&s.pool).await.unwrap();
            }
        }
    }

    async fn insert_archival(pool: &SqlitePool, op: &StoredOperation) {
        let e = op.envelope();

        sqlx::query("INSERT INTO native_operation_intents(operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES(?,'claim',?,'schedule','1',1,?,?,?,?)").bind(&e.operation_id).bind(e.source.run_id.as_slice()).bind(&e.source.schedule_sha256).bind(op.as_bytes()).bind(op.sha256()).bind(e.send_deadline_ms).execute(pool).await.unwrap();
    }

    #[tokio::test]
    async fn storage_inventory_overflow_and_malformed_reopen_fail_closed() {
        let (_d, s) = database(false, false).await;

        fixture(&s).await;

        let w = scheduled(&s).await;

        // Synthetic SQL roots qualify the inventory bound, not service episodes.
        for i in 0..32 {
            let mut row = w.row.clone();

            row.window_id = Uuid::new_v4().to_string();

            row.series_id = Uuid::new_v4().to_string();

            row.episode_key = digest(format!("synthetic SQL root {i}").as_bytes());

            insert_window(&mut s.pool.acquire().await.unwrap(), &row)
                .await
                .unwrap();
        }

        assert!(s.inventory(NOW).await.unwrap_err().contains("overflow"));

        let (_d, s) = database(false, false).await;

        let op = fixture(&s).await;

        let claim = claimed(&s).await;

        let a = ack(s
            .arm_native(&claim, &op, &descriptor(&op, None, false), NOW)
            .await
            .unwrap());

        // Simulate damaged inventory, then restore exact trigger bytes. Startup
        // must inspect DATA rather than trusting restored DDL/check constraints.
        let trigger: String =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE name='native_send_update'")
                .fetch_one(&s.pool)
                .await
                .unwrap();

        exec(&s.pool, "DROP TRIGGER native_send_update").await;

        exec(&s.pool, "UPDATE native_send_claims SET descriptor=X'00'").await;

        exec(&s.pool, &trigger).await;

        assert!(crate::migrations::migrate(&s.pool).await.is_err());

        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT revision FROM native_send_claims WHERE send_id=?")
                .bind(&a.row.send_id)
                .fetch_one(&s.pool)
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn storage_schema_fingerprint_refuses_experimental6_and_missing_links() {
        let (_d, s) = database(false, false).await;

        exec(&s.pool, "DROP INDEX native_runtime_event_rowid").await;

        assert!(
            crate::migrations::migrate(&s.pool)
                .await
                .unwrap_err()
                .contains("does not match")
        );

        let (_d, s) = database(false, false).await;

        exec(
            &s.pool,
            "ALTER TABLE native_send_claims ADD COLUMN experimental TEXT",
        )
        .await;

        assert!(crate::migrations::migrate(&s.pool).await.is_err());

        let (_d, s) = database(false, false).await;

        fixture(&s).await;

        scheduled(&s).await;

        // Keep schema tampering on one connection: another pooled connection
        // can still have the dropped trigger in its SQLite schema cache.
        let mut connection = s.pool.acquire().await.unwrap();
        let trigger: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE name='native_runtime_retain_events_delete'",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();

        sqlx::raw_sql("DROP TRIGGER native_runtime_retain_events_delete; DELETE FROM events")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(trigger.as_str()))
            .execute(&mut *connection)
            .await
            .unwrap();
        let restored: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE name='native_runtime_retain_events_delete'",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(restored, trigger);
        let event_count: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(event_count, 0);
        drop(connection);

        assert!(crate::migrations::migrate(&s.pool).await.is_err());
    }

    async fn native_five(pool: &SqlitePool) -> StoredOperation {
        exec(pool,"CREATE TABLE goose_db_version (id INTEGER PRIMARY KEY AUTOINCREMENT, version_id INTEGER NOT NULL, is_applied INTEGER NOT NULL, tstamp TIMESTAMP DEFAULT (datetime('now'))); INSERT INTO goose_db_version(version_id,is_applied) VALUES(0,1),(1,1),(2,1),(3,1),(4,1),(5,1); CREATE TABLE native_schema_version(version INTEGER PRIMARY KEY NOT NULL, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP); INSERT INTO native_schema_version(version) VALUES(1),(2),(3),(4),(5)").await;

        for ddl in [
            include_str!("../migrations/000001_baseline.sql"),
            include_str!("../migrations/000002_functions_primary_key.sql"),
            include_str!("../migrations/000003_functions_unique_active_slug.sql"),
            include_str!("../migrations/000004_apps_unique_active_name.sql"),
            include_str!("../migrations/000005_spans_is_deferred.sql"),
        ] {
            exec(pool, ddl.split("-- +goose Down").next().unwrap()).await;
        }

        for ddl in [
            include_str!("../native_migrations/000001_event_outbox.sql"),
            include_str!("../native_migrations/000002_function_event_dedupe.sql"),
            include_str!("../native_migrations/000003_recovery_contract.sql"),
            include_str!("../native_migrations/000004_operation_intents.sql"),
        ] {
            exec(pool, ddl).await;
        }

        let s = Store { pool: pool.clone() };

        let op = fixture(&s).await;

        exec(pool,"INSERT INTO native_finalizations(rowid,run_id,payload,match_evidence,reconciled_at) VALUES(17,zeroblob(16),'opaque'||char(0)||'exact old C bytes','opaque evidence','historical marker'); INSERT INTO function_finishes(rowid,run_id,status,output) VALUES(-13,zeroblob(16),'COMPLETED','{ \"raw\": 1e0 }'); INSERT INTO native_function_event_dedupe VALUES('a','w','retained','retained',zeroblob(16),100,200); INSERT INTO native_recovery_blocks VALUES('old resource','old reason','raw created')").await;

        // Native5 creates its real historical legacy anchor/inventory. This is
        // before native6; the accounting upgrade may not synthesize anything.
        exec(
            pool,
            include_str!("../native_migrations/000005_terminal_retention.sql"),
        )
        .await;

        op
    }

    #[tokio::test]
    async fn storage_true_five_to_six_preserves_nonempty_shared_c_native_wire_and_ledgers() {
        for state in ["pending", "proven", "halted", "superseded"] {
            let d = tempfile::tempdir().unwrap();

            let pool = open(&d.path().join("five.sqlite"), false, false).await;

            let op = native_five(&pool).await;

            let mut envelope = op.envelope().clone();

            envelope.prestate = "{ \"legacy\": 1e0 }".into();

            envelope.semantic.mutation = "{\"legacy\":true}".into();

            let old = StoredOperation::new(envelope.clone()).unwrap();

            insert_archival(&pool, &old).await;

            if state == "halted" {
                exec(&pool,"UPDATE native_operation_intents SET state='halted',revision=1,recovery_halt='original halt'").await;
            } else if state != "pending" {
                exec(&pool,&format!("UPDATE native_operation_intents SET state='{state}',revision=1,evidence=X'0001FF'")).await;
            }

            if state == "superseded" {
                envelope.operation_id = Uuid::new_v4().to_string();

                envelope.send_deadline_ms += 10000;

                let replacement = StoredOperation::new(envelope).unwrap();

                let e = replacement.envelope();

                sqlx::query("INSERT INTO native_operation_intents(operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms,supersedes) VALUES(?,'claim',?,'schedule','1',1,?,?,?,?,?)").bind(&e.operation_id).bind(RUN.as_slice()).bind(&e.source.schedule_sha256).bind(replacement.as_bytes()).bind(replacement.sha256()).bind(e.send_deadline_ms).bind(&old.envelope().operation_id).execute(&pool).await.unwrap();
            }

            let before = snapshot(&pool, true).await;

            let ledger: Vec<(i64, String)> = sqlx::query_as(
                "SELECT version,applied_at FROM native_schema_version ORDER BY version",
            )
            .fetch_all(&pool)
            .await
            .unwrap();

            let ddl:Vec<(String,String)>=sqlx::query_as("SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY name").fetch_all(&pool).await.unwrap();

            crate::migrations::migrate(&pool).await.unwrap();

            assert_eq!(
                snapshot(&pool, true).await,
                before,
                "native5 data changed: {state}"
            );

            let after: Vec<(i64, String)> = sqlx::query_as(
                "SELECT version,applied_at FROM native_schema_version ORDER BY version",
            )
            .fetch_all(&pool)
            .await
            .unwrap();

            assert_eq!(&after[..5], ledger);

            assert_eq!(
                after.iter().map(|r| r.0).collect::<Vec<_>>(),
                [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
            );

            for (name, sql) in ddl {
                // Migration 9 recreates the two terminal triggers only to admit
                // the Cancelled status; every other object is unchanged.
                let sql = sql
                    .replace(
                        "NOT IN ('Completed','Failed'))",
                        "NOT IN ('Completed','Failed','Cancelled'))",
                    )
                    .replace(
                        "OLD.status IN ('completed','failed','skipped')",
                        "OLD.status IN ('completed','failed','cancelled','skipped')",
                    );
                assert_eq!(
                    sqlx::query_scalar::<_, String>("SELECT sql FROM sqlite_master WHERE name=?")
                        .bind(name)
                        .fetch_one(&pool)
                        .await
                        .unwrap(),
                    sql
                );
            }

            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_runtime_windows")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                0
            );

            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_send_claims")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                0
            );

            let s = Store { pool: pool.clone() };

            assert!(
                s.schedule(&schedule_input()).await.is_err(),
                "legacy archival success is not execution eligibility"
            );

            pool.close().await;

            let cold = open(&d.path().join("five.sqlite"), false, false).await;

            crate::migrations::migrate(&cold).await.unwrap();

            assert_eq!(snapshot(&cold, true).await, before);

            cold.close().await;

            if state == "pending"
                && let Some(dest) = std::env::var_os("ACCOUNTING_UPGRADE_DB")
            {
                std::fs::copy(d.path().join("five.sqlite"), dest).unwrap();
            }
        }
    }

    // Task17's same linked SQLite PROFILE boundary, entirely test-side. This
    // qualifies storage ACK loss only, never combined service D7/native/HTTP.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    mod commit_fault {

        use super::*;

        use std::{
            ffi::{CStr, c_char, c_int, c_uint, c_void},
            io::Write as _,
            process::{Command, Stdio},
        };

        type Trace = unsafe extern "C" fn(c_uint, *mut c_void, *mut c_void, *mut c_void) -> c_int;

        unsafe extern "C" {

            fn sqlite3_trace_v2(
                db: *mut c_void,
                mask: c_uint,
                callback: Option<Trace>,
                context: *mut c_void,
            ) -> c_int;

            fn sqlite3_sql(statement: *mut c_void) -> *const c_char;

            fn sqlite3_expanded_sql(statement: *mut c_void) -> *mut c_char;

            fn sqlite3_free(p: *mut c_void);

        }

        struct Barrier {
            dir: std::path::PathBuf,
            mutations: Vec<String>,
        }

        unsafe extern "C" fn profile(
            _: c_uint,
            ctx: *mut c_void,
            stmt: *mut c_void,
            _: *mut c_void,
        ) -> c_int {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(||{

                // SAFETY: retained context and linked ABI, synchronous sole SQLite worker.
                let b=unsafe{
&mut *ctx.cast::<Barrier>()}
;
let text=unsafe{
CStr::from_ptr(sqlite3_sql(stmt))}
.to_str().unwrap().trim().trim_end_matches(';');

                if text.starts_with("INSERT INTO native_runtime_windows") || text.starts_with("UPDATE native_runtime_windows SET state") || text.starts_with("INSERT INTO native_send_claims") || text.starts_with("UPDATE native_send_claims SET revision") || text.starts_with("INSERT INTO native_operation_intents") {

                    let expanded=unsafe{
sqlite3_expanded_sql(stmt)}
;
assert!(!expanded.is_null());
b.mutations.push(unsafe{
CStr::from_ptr(expanded)}
.to_str().unwrap().to_owned());
unsafe{
sqlite3_free(expanded.cast())}
;

                }

                if text=="ROLLBACK" {
b.mutations.clear();
}

                if text=="COMMIT" && !b.mutations.is_empty() {

                    let event=json!({
"sql":text,"mutations":b.mutations,"pid":std::process::id(),"thread":std::thread::current().name()}
);

                    std::fs::write(b.dir.join("entered.json"),event.to_string()).unwrap();

                    // Park after real COMMIT while sqlite3_step has not returned
                    // to SQLx. Parent independently verifies WAL and SIGKILLs.
                    let until=Instant::now()+Duration::from_secs(12);

                    while !b.dir.join("release").exists() {
assert!(Instant::now()<until);
std::thread::sleep(Duration::from_millis(2));
}

                }

            }
)).unwrap_or_else(|_|std::process::abort());

            0
        }

        #[test]
        fn storage_commit_child() {
            let Some(dir) =
                std::env::var_os("ACCOUNTING_COMMIT_CHILD").map(std::path::PathBuf::from)
            else {
                return;
            };

            tokio::runtime::Runtime::new().unwrap().block_on(async {

                let target=std::env::var("ACCOUNTING_COMMIT_TARGET").unwrap();

                let pool=SqlitePoolOptions::new().max_connections(1).connect_with(SqliteConnectOptions::new().filename(dir.join("fault.sqlite")).create_if_missing(true).journal_mode(SqliteJournalMode::Wal)).await.unwrap();

                crate::migrations::migrate(&pool).await.unwrap();
let s=Store{
pool}
;
let op=fixture(&s).await;

                let mut claim=None;
let mut slot=None;

                if target!="schedule" {

                    let w=scheduled(&s).await;

                    if target=="claim" {
std::fs::write(dir.join("window_id"),&w.row.window_id).unwrap();
}

                    else {
claim=Some(ack(s.claim(&w.row.window_id,NOW).await.unwrap()));
}

                }

                if target=="observe" {
slot=Some(ack(s.arm_native(claim.as_ref().unwrap(),&op,&descriptor(&op,None,false),NOW).await.unwrap()));
}



                if target=="http" {

                    // Set up a proven SQL anchor, without asserting native proof.
                    let cl=claim.take().unwrap();
ack(s.arm_native(&cl,&op,&descriptor(&op,None,false),NOW).await.unwrap());

                    exec(&s.pool,"UPDATE native_operation_intents SET state='proven',revision=1,evidence=X'00FF'; UPDATE native_run_status SET status='running'").await;

                    let mut input=schedule_input();
input.anchor=Some(op.envelope().operation_id.clone());
input.lane="sdk_http".into();
input.action=Action::HttpExchange;

                    let h=ack(s.schedule(&input).await.unwrap());
claim=Some(ack(s.claim(&h.row.window_id,NOW).await.unwrap()));

                }

                let ctx=Box::into_raw(Box::new(Barrier{
dir:dir.clone(),mutations:vec![]}
));

                let mut c=s.pool.acquire().await.unwrap();
{

                    let mut handle=c.lock_handle().await.unwrap();
let rc=unsafe{
sqlite3_trace_v2(handle.as_raw_handle().as_ptr().cast(),2,Some(profile),ctx.cast())}
;
assert_eq!(rc,0);

                }
drop(c);

                match target.as_str() {

                    "schedule"=>{
ack(s.schedule(&schedule_input()).await.unwrap());
}

                    "claim"=>{
let id=std::fs::read_to_string(dir.join("window_id")).unwrap();
ack(s.claim(&id,NOW).await.unwrap());
}

                    "native"=>{
ack(s.arm_native(claim.as_ref().unwrap(),&op,&descriptor(&op,None,false),NOW).await.unwrap());
}

                    "http"=>{
ack(s.authorize_http(claim.as_ref().unwrap(),&descriptor(&op,Some(op.envelope().operation_id.clone()),true),NOW).await.unwrap());
}

                    "observe"=>{
let slot=slot.unwrap();
ack(s.observe(&slot.row.send_id,&report(&slot.row),None).await.unwrap());
}

                    "settle"=>{
let mut next=schedule_input();
next.scheduled_at_ms=NOW+1;
next.due_at_ms=NOW+2;
ack(s.settle(claim.as_ref().unwrap(),&settlement("complete"),NOW+1,Some(&next)).await.unwrap());
}

                    _=>panic!("unknown target"),
                }

                std::fs::write(dir.join("returned_ack"),b"ACK returned").unwrap();

            }
);
        }

        #[tokio::test]
        async fn storage_actual_commit_ack_loss_wal_visibility_kill_and_cold_readback() {
            for target in ["schedule", "claim", "native", "http", "observe", "settle"] {
                let dir = tempfile::tempdir().unwrap();

                let log = std::fs::File::create(dir.path().join("child.log")).unwrap();

                let mut child = Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "runtime_accounting::tests::commit_fault::storage_commit_child",
                        "--nocapture",
                    ])
                    .env("ACCOUNTING_COMMIT_CHILD", dir.path())
                    .env("ACCOUNTING_COMMIT_TARGET", target)
                    .stdout(Stdio::from(log.try_clone().unwrap()))
                    .stderr(Stdio::from(log))
                    .spawn()
                    .unwrap();

                let until = Instant::now() + Duration::from_secs(12);

                while !dir.path().join("entered.json").exists() {
                    assert!(
                        child.try_wait().unwrap().is_none(),
                        "child failed {target}: {}",
                        std::fs::read_to_string(dir.path().join("child.log")).unwrap()
                    );

                    if Instant::now() >= until {
                        let _ = child.kill();

                        let _ = child.wait();

                        panic!("PROFILE deadline {target}");
                    }

                    tokio::time::sleep(Duration::from_millis(2)).await;
                }

                let event: serde_json::Value = serde_json::from_slice(
                    &std::fs::read(dir.path().join("entered.json")).unwrap(),
                )
                .unwrap();

                assert_eq!(event["sql"], "COMMIT");

                assert!(!event["mutations"].as_array().unwrap().is_empty());

                assert!(
                    !dir.path().join("returned_ack").exists(),
                    "COMMIT PROFILE must precede SQLx acknowledgement"
                );

                // Independent connection observes the actual committed WAL while
                // the original worker is still parked, not after kill/release.
                let pool = open(&dir.path().join("fault.sqlite"), false, false).await;

                let windows: i64 =
                    sqlx::query_scalar("SELECT count(*) FROM native_runtime_windows")
                        .fetch_one(&pool)
                        .await
                        .unwrap();

                let sends: i64 = sqlx::query_scalar("SELECT count(*) FROM native_send_claims")
                    .fetch_one(&pool)
                    .await
                    .unwrap();

                match target {
                    "schedule" => assert_eq!((windows, sends), (1, 0)),
                    "claim" => {
                        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM native_runtime_windows WHERE state='claimed' AND revision=1").fetch_one(&pool).await.unwrap(),1);
                    }

                    "native" => {
                        assert_eq!((windows, sends), (1, 1));

                        assert_eq!(
                            sqlx::query_scalar::<_, i64>(
                                "SELECT count(*) FROM native_operation_intents"
                            )
                            .fetch_one(&pool)
                            .await
                            .unwrap(),
                            1
                        );
                    }

                    "http" => assert_eq!((windows, sends), (2, 2)),
                    "observe" => assert_eq!(
                        sqlx::query_scalar::<_, i64>(
                            "SELECT count(*) FROM native_send_claims WHERE revision=1"
                        )
                        .fetch_one(&pool)
                        .await
                        .unwrap(),
                        1
                    ),
                    "settle" => {
                        assert_eq!((windows, sends), (2, 0));

                        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM native_runtime_windows WHERE state='settled' AND revision=2").fetch_one(&pool).await.unwrap(),1);
                    }

                    _ => unreachable!(),
                }

                child.kill().unwrap();

                let status = child.wait().unwrap();

                use std::os::unix::process::ExitStatusExt;

                assert_eq!(status.signal(), Some(9));

                assert!(!dir.path().join("returned_ack").exists());

                let before = snapshot(&pool, false).await;

                crate::migrations::migrate(&pool).await.unwrap();

                let s = Store { pool: pool.clone() };

                if target == "schedule" {
                    assert!(matches!(
                        s.schedule(&schedule_input()).await.unwrap(),
                        Write::Existing(_)
                    ));
                }

                if target == "claim" {
                    let id = std::fs::read_to_string(dir.path().join("window_id")).unwrap();

                    assert!(matches!(s.claim(&id, NOW).await.unwrap(), Write::Lost));
                }

                if target == "observe" {
                    let id: String = sqlx::query_scalar("SELECT send_id FROM native_send_claims")
                        .fetch_one(&pool)
                        .await
                        .unwrap();

                    let row = send(&mut pool.acquire().await.unwrap(), &id)
                        .await
                        .unwrap()
                        .unwrap();

                    let r: ObservationV2 =
                        decode(row.observation.as_deref().unwrap(), MAX_DATA).unwrap();

                    assert!(matches!(
                        s.observe(&id, &r, None).await.unwrap(),
                        Write::Existing(_)
                    ));
                }

                assert_eq!(
                    snapshot(&pool, false).await,
                    before,
                    "cold readback must not mint/rewrite obligations: {target}"
                );

                if target == "claim" {
                    let id = std::fs::read_to_string(dir.path().join("window_id")).unwrap();
                    let old = window(&mut pool.acquire().await.unwrap(), &id)
                        .await
                        .unwrap()
                        .unwrap();
                    let mut next = schedule_input();
                    next.scheduled_at_ms = NOW + 1;
                    next.due_at_ms = NOW + 2;
                    let closed = ack(s
                        .settle_snapshot(&old, &settlement("lost_authority"), NOW + 1, Some(&next))
                        .await
                        .unwrap());
                    assert_eq!(closed.row.state, "settled");
                    assert!(
                        s.settle_snapshot(&old, &settlement("lost_authority"), NOW + 1, None)
                            .await
                            .is_err()
                    );
                    assert!(matches!(s.claim(&id, NOW + 2).await.unwrap(), Write::Lost));
                    let due = s.inventory(NOW + 2).await.unwrap();
                    assert_eq!(due.len(), 1);
                    assert_eq!(due[0].ordinal, 1);
                    assert_eq!(due[0].previous_window_id.as_deref(), Some(id.as_str()));
                }
                if let Some(evidence) =
                    std::env::var_os("ACCOUNTING_COMMIT_EVIDENCE").map(std::path::PathBuf::from)
                {
                    std::fs::create_dir_all(&evidence).unwrap();

                    std::fs::copy(
                        dir.path().join("entered.json"),
                        evidence.join(format!("{target}.json")),
                    )
                    .unwrap();

                    let mut f =
                        std::fs::File::create(evidence.join(format!("{target}-result.json")))
                            .unwrap();

                    writeln!(f,"{}",json!({
"WAL_visible_before_kill":true,"ack_returned":false,"signal":9,"windows":windows,"sends":sends,"cold_exact":true}
)).unwrap();
                }

                pool.close().await;
            }
        }
    }

    #[tokio::test]
    async fn storage_three_native_slots_no_refund_and_fourth_journal_rollback() {
        let (_d, s) = database(false, false).await;

        let op = fixture(&s).await;

        let claim = claimed(&s).await;

        for slot in 1..=4 {
            let mut e = op.envelope().clone();

            e.operation_id = Uuid::new_v4().to_string();

            let next = StoredOperation::new(e).unwrap();

            let before = snapshot(&s.pool, false).await;

            let result = s
                .arm_native(&claim, &next, &descriptor(&next, None, false), NOW)
                .await;

            if slot == 4 {
                assert!(result.is_err());

                assert_eq!(
                    snapshot(&s.pool, false).await,
                    before,
                    "slot overflow must roll back its new journal"
                );

                break;
            }

            let a = ack(result.unwrap());

            assert_eq!(a.row.slot, slot);

            // Private storage DATA about a hypothetical no-effect result does
            // not refund/reuse the charged operation/slot.
            sqlx::query("UPDATE native_operation_intents SET state='no_effects',revision=1,evidence=X'0001' WHERE operation_id=?").bind(&next.envelope().operation_id).execute(&s.pool).await.unwrap();

            assert!(matches!(
                s.arm_native(&claim, &next, &descriptor(&next, None, false), NOW)
                    .await
                    .unwrap(),
                Write::Existing(_)
            ));
        }

        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_send_claims")
                .fetch_one(&s.pool)
                .await
                .unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn storage_v2_sql_shape_immutable_all_seven_fields_loader_rejects_named_profile() {
        let (_d, s) = database(false, false).await;

        let op = fixture(&s).await;

        insert_archival(&s.pool, &op).await;

        exec(&s.pool,"UPDATE native_operation_intents SET state='proven',revision=1,evidence=X'00FF'; UPDATE native_run_status SET status='running'").await;

        let mut input = schedule_input();

        input.anchor = Some(op.envelope().operation_id.clone());

        input.lane = "sdk_http".into();

        input.action = Action::HttpExchange;

        let w = ack(s.schedule(&input).await.unwrap());

        let c = ack(s.claim(&w.row.window_id, NOW).await.unwrap());

        let a = ack(s
            .authorize_http(&c, &descriptor(&op, input.anchor.clone(), true), NOW)
            .await
            .unwrap());

        let mut r = report(&a.row);

        r.submission_state = Some("submitted".into());

        r.socket_activity_state = Some("some".into());

        r.http_transmission_state = Some("observed".into());

        r.io_completion_state = Some("complete".into());

        r.http_attribution_profile = Some("synthetic-sql-shape-only".into());

        r.http_attribution_evidence = Some(vec![0, 255, 0]);

        assert!(
            s.observe(&a.row.send_id, &r, None).await.is_err(),
            "no production profile is admitted"
        );

        // Intentionally synthetic positive SQL shape. This validates constraints
        // and all-field immutability, and explicitly fails the Rust DATA loader.
        let raw = encode(&r, MAX_DATA).unwrap();

        sqlx::query("UPDATE native_send_claims SET revision=1,observation=?,observation_sha256=?,submission_state='submitted',socket_activity_state='some',http_transmission_state='observed',response_state='unknown',io_completion_state='complete',http_attribution_profile='synthetic-sql-shape-only',http_attribution_evidence=X'00FF00' WHERE send_id=?").bind(&raw).bind(digest(&raw)).bind(&a.row.send_id).execute(&s.pool).await.unwrap();

        for field in [
            "submission_state",
            "socket_activity_state",
            "http_transmission_state",
            "response_state",
            "io_completion_state",
            "http_attribution_profile",
            "http_attribution_evidence",
        ] {
            refuse(
                &s.pool,
                &format!("UPDATE native_send_claims SET {field}=NULL"),
            )
            .await;
        }

        assert!(
            crate::migrations::migrate(&s.pool).await.is_err(),
            "named SQL DATA cannot upgrade HTTP truth"
        );
    }

    #[tokio::test]
    async fn storage_claim_settle_ignored_cas_and_successor_rollback() {
        let (_d, s) = database(false, false).await;

        fixture(&s).await;

        let w = scheduled(&s).await;

        exec(&s.pool,"CREATE TRIGGER fault_claim BEFORE UPDATE ON native_runtime_windows WHEN NEW.state='claimed' BEGIN SELECT RAISE(IGNORE); END").await;

        let before = snapshot(&s.pool, false).await;

        assert!(s.claim(&w.row.window_id, NOW).await.is_err());

        assert_eq!(snapshot(&s.pool, false).await, before);

        exec(&s.pool, "DROP TRIGGER fault_claim").await;

        exec(&s.pool,"CREATE TRIGGER fault_nested_claim BEFORE UPDATE ON native_runtime_windows WHEN NEW.state='claimed' BEGIN UPDATE native_runtime_windows SET state='claimed',revision=1,claim_token=NEW.claim_token,claimed_at_ms=NEW.claimed_at_ms,claim_until_ms=NEW.claim_until_ms WHERE window_id=NEW.window_id; SELECT RAISE(IGNORE); END").await;

        let before = snapshot(&s.pool, false).await;

        assert!(
            s.claim(&w.row.window_id, NOW).await.is_err(),
            "no ack for zero-row nested claim CAS"
        );

        assert_eq!(snapshot(&s.pool, false).await, before);

        exec(&s.pool, "DROP TRIGGER fault_nested_claim").await;

        let claim = ack(s.claim(&w.row.window_id, NOW).await.unwrap());

        exec(&s.pool,"CREATE TRIGGER fault_settle BEFORE UPDATE ON native_runtime_windows WHEN NEW.state='settled' BEGIN SELECT RAISE(IGNORE); END").await;

        let before = snapshot(&s.pool, false).await;

        assert!(
            s.settle(&claim, &settlement("complete"), NOW, None)
                .await
                .is_err()
        );

        assert_eq!(snapshot(&s.pool, false).await, before);

        exec(&s.pool, "DROP TRIGGER fault_settle").await;

        exec(&s.pool,"CREATE TRIGGER fault_successor BEFORE INSERT ON native_runtime_windows WHEN NEW.ordinal=1 BEGIN SELECT RAISE(IGNORE); END").await;

        let mut next = schedule_input();

        next.scheduled_at_ms = NOW;

        next.due_at_ms = NOW + 1;

        let before = snapshot(&s.pool, false).await;

        assert!(
            s.settle(&claim, &settlement("complete"), NOW, Some(&next))
                .await
                .is_err()
        );

        assert_eq!(
            snapshot(&s.pool, false).await,
            before,
            "ignored successor rolls back settlement"
        );
    }
}
