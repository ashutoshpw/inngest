//! First-T2 registry certification only. Replays use immutable retained evidence.
use super::*;
use crate::{
    intake,
    internal_child::prepare_internal_child,
    internal_source::{MatchDecision, MatchDisposition, Outbox, Reservation},
};
use native_step_state::{
    RunIdentity,
    schedule::ScheduleFunction,
    terminal::{InternalSourceV2, TerminalProvenanceV1},
};
use serde_json::Value;

struct Registration {
    id: String,
    app: Option<String>,
    method: Option<String>,
    raw: Vec<u8>,
}
fn selected(
    r: &Registration,
    event: &str,
    event_map: &Value,
) -> (
    Option<u32>,
    Vec<u32>,
    Result<intake::FunctionSchedule, &'static str>,
) {
    let Ok(value) = serde_json::from_slice::<Value>(&r.raw) else {
        return (None, vec![], Err("invalid_configuration"));
    };
    let Some(config) = value.as_object() else {
        return (None, vec![], Err("invalid_configuration"));
    };
    let version = config
        .get("fv")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok());
    let Some(triggers) = config.get("triggers").and_then(Value::as_array) else {
        return (version, vec![], Err("no_matching_trigger"));
    };
    let mut indices = vec![];
    let mut unsupported = false;
    let patterns = intake::matching_patterns(event);
    for (i, t) in triggers.iter().enumerate() {
        let Some(t) = t.as_object() else {
            unsupported = true;
            continue;
        };
        match t.get("event").and_then(Value::as_str) {
            Some(n) if patterns.iter().any(|p| p == n) => {
                if t.keys().any(|key| key != "event" && key != "expression") {
                    unsupported = true;
                }
                // Go runner.handleEvent: a trigger whose expression is not
                // true over the event is skipped.
                if !intake::trigger_expression_passes(t.get("expression"), event_map, &r.id) {
                    continue;
                }
                if let Ok(i) = u32::try_from(i) {
                    indices.push(i);
                } else {
                    unsupported = true;
                }
            }
            Some(_) => {}
            None if t.contains_key("cron") => {}
            None => unsupported = true,
        }
    }
    let schedule = if version.is_none() {
        Err("invalid_function_version")
    } else if unsupported {
        Err("unsupported_trigger")
    } else if indices.is_empty() {
        Err("no_matching_trigger")
    } else if r.method.as_deref() == Some("connect") {
        Err("unsupported_connect")
    } else if r.method.is_none() || r.app.is_none() {
        Err("invalid_app")
    } else {
        intake::select_function_schedule(r.id.clone(), r.app.clone().unwrap(), config)
            .map_err(|_| "unsupported_configuration")
    };
    (version, indices, schedule)
}
async fn reservation(
    c: &mut SqliteConnection,
    account: &str,
    workspace: &str,
    function: &str,
    event: &str,
) -> Result<Option<Reservation>, StoreError> {
    let row=sqlx::query("SELECT account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms,typeof(run_id) AS run_type,typeof(created_at_ms) AS created_type,typeof(expires_at_ms) AS expires_type FROM native_function_event_dedupe WHERE account_id=? AND workspace_id=? AND function_id=? AND event_id=?").bind(account).bind(workspace).bind(function).bind(event).fetch_optional(c).await?;
    row.map(|r| {
        if r.try_get::<String, _>("run_type")? != "blob"
            || r.try_get::<String, _>("created_type")? != "integer"
            || r.try_get::<String, _>("expires_type")? != "integer"
        {
            return Err(StoreError::InvalidSource);
        }
        let run: Vec<u8> = r.try_get("run_id")?;
        Ok(Reservation {
            account_id: r.try_get("account_id")?,
            workspace_id: r.try_get("workspace_id")?,
            function_id: r.try_get("function_id")?,
            event_id: r.try_get("event_id")?,
            run_id: run.try_into().map_err(|_| StoreError::InvalidSource)?,
            created_at_ms: r.try_get("created_at_ms")?,
            expires_at_ms: r.try_get("expires_at_ms")?,
        })
    })
    .transpose()
}
pub(super) async fn match_generated(
    c: &mut SqliteConnection,
    terminal: &TerminalPayload,
    now: i64,
) -> Result<(Vec<EventSnapshot>, Vec<MatchDecision>), StoreError> {
    let t = terminal.payload();
    if t.generated_events.is_empty() {
        return Ok((vec![], vec![]));
    }
    let parent = &t.source;
    let generic = ScheduleSource::from_bytes(parent.source_payload.as_bytes())
        .map_err(|_| StoreError::InvalidSource)?;
    let ident = generic.identity();
    let SourceAuthority::Schedule {
        outbox_id: parent_outbox_id,
    } = parent.authority
    else {
        return Err(StoreError::InvalidSource);
    };
    // Bound complete inventory BEFORE loading raw configs. Refuse the whole
    // transaction on excess; no truncated set can be sealed as complete.
    let (count,bytes):(i64,i64)=sqlx::query_as("SELECT count(*),coalesce(sum(octet_length(f.id)+coalesce(octet_length(f.app_id),0)+octet_length(f.config)+coalesce(octet_length(a.method),0)),0) FROM functions f LEFT JOIN apps a ON a.id=f.app_id WHERE f.archived_at IS NULL AND (a.archived_at IS NULL)").fetch_one(&mut *c).await?;
    if count > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64 / 128
        || bytes > crate::internal_source::MAX_MATCH_EVIDENCE_BYTES as i64
    {
        return Err(StoreError::UnsupportedSource);
    }
    let rows=sqlx::query("SELECT f.id,f.app_id,CAST(f.config AS BLOB) AS config_bytes,a.method FROM functions f LEFT JOIN apps a ON a.id=f.app_id WHERE f.archived_at IS NULL AND (a.archived_at IS NULL) ORDER BY f.id COLLATE BINARY").fetch_all(&mut *c).await?;
    let regs = rows
        .into_iter()
        .map(|r| {
            Ok(Registration {
                id: r.try_get("id")?,
                app: r.try_get("app_id")?,
                raw: r.try_get("config_bytes")?,
                method: r.try_get("method")?,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    if regs.len() != count as usize {
        return Err(StoreError::InvariantConflict);
    }
    intake::prune_expired_function_event_keys(c, now)
        .await
        .map_err(|_| StoreError::InvariantConflict)?;
    let mut events = vec![];
    let mut matches = vec![];
    for g in &t.generated_events {
        let event: native_step_state::schedule::ScheduleEvent =
            crate::internal_source::terminal_event(&g.delivery_event_json)?;
        let internal =
            crate::run_status::ulid_bytes(&g.internal_id).ok_or(StoreError::InvalidSource)?;
        let received = intake::sqlite_timestamp(now);
        let event_rowid = sqlx::query("INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at) VALUES(?,?,?,?,?,?,?,?)").bind(internal.as_slice()).bind(&g.external_id).bind(&event.name).bind(&g.sql_data_json).bind(&g.sql_user_json).bind(&event.v).bind(intake::sqlite_timestamp(event.ts)).bind(&received).execute(&mut *c).await?.last_insert_rowid();
        let event_meta = event
            .meta
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| StoreError::InvalidSource)?;
        crate::event_delivery::enqueue_if_direct_owner_in(
            c,
            event_rowid,
            &internal,
            &ident.account_id,
            &ident.env_id,
            now,
            event_meta.as_deref(),
        )
        .await
        .map_err(|error| match error {
            crate::event_delivery::DirectEventDeliveryError::Sql(error) => {
                StoreError::Sqlite(error)
            }
            _ => StoreError::InvariantConflict,
        })?;
        let mut snapshot = event_snapshot(c, &internal).await?;
        snapshot.generated_index = Some(g.generated_index);
        snapshot.publication_json = Some(g.publication_json.clone());
        snapshot.delivery_event_json = Some(g.delivery_event_json.clone());
        if !snapshot.matches_event(c, &g.internal_id, &event).await? {
            return Err(StoreError::InvalidSource);
        }
        link(
            c,
            &parent.run_id,
            "event",
            &format!("generated:{}", g.generated_index),
            Some(snapshot.rowid),
            Some(&internal),
        )
        .await?;
        // Go finalizeEvents -> HandleInvokeFinish (and HandlePauses for the
        // published event): function.finished resumes the step.invoke pause
        // waiting on its correlation ID, in the transaction that stores it.
        if event.name == crate::pause::FUNCTION_FINISHED {
            let incoming: Value = serde_json::from_str(&g.delivery_event_json)
                .map_err(|_| StoreError::InvalidSource)?;
            crate::pause::match_event(c, &incoming, &g.internal_id, now, now).await?;
        }
        // Go Event.Map(): the `event` of trigger and cancellation expressions.
        let event_value: Value =
            native_step_state::terminal::ProjectionEventV1::from_json(&g.delivery_event_json)
                .and_then(|e| e.map_json())
                .ok()
                .and_then(|map| serde_json::from_str(&map).ok())
                .ok_or(StoreError::InvalidSource)?;
        for reg in &regs {
            let (version, indices, selection) = selected(reg, &event.name, &event_value);
            let disposition = match selection {
                Err(reason) => MatchDisposition::Skipped {
                    reason: reason.into(),
                },
                Ok(schedule) => {
                    let existing =
                        reservation(c, &ident.account_id, &ident.env_id, &reg.id, &g.external_id)
                            .await?;
                    if let Some(existing) = existing.filter(|r| r.expires_at_ms >= now) {
                        MatchDisposition::Deduplicated {
                            reservation: existing,
                        }
                    } else {
                        let child =
                            intake::random_ulid(now).map_err(|_| StoreError::InvalidSource)?;
                        let run = intake::ulid_string(&child);
                        let version = u32::try_from(schedule.function_version)
                            .map_err(|_| StoreError::InvalidSource)?;
                        let priority_factor = Some(
                            schedule.priority_factor(
                                &serde_json::from_str(&g.delivery_event_json)
                                    .map_err(|_| StoreError::InvalidSource)?,
                            ),
                        )
                        .filter(|factor| *factor != 0);
                        let source = InternalSourceV2 {
                            v: 2,
                            identity: RunIdentity {
                                run_id: run.clone(),
                                function_id: reg.id.clone(),
                                app_id: schedule.app_id,
                                account_id: ident.account_id.clone(),
                                env_id: ident.env_id.clone(),
                            },
                            internal_event_id: g.internal_id.clone(),
                            function: ScheduleFunction {
                                version,
                                name: schedule.name,
                                slug: schedule.slug,
                                step_id: schedule.step_id,
                                step_name: schedule.step_name,
                                step_uri: schedule.step_uri,
                                retries: u32::try_from(schedule.retries)
                                    .map_err(|_| StoreError::InvalidSource)?,
                                priority_factor,
                            },
                            event_json: g.delivery_event_json.clone(),
                            received_at_ms: now,
                            scheduled_at_ms: now.max(event.ts),
                            provenance: TerminalProvenanceV1 {
                                v: 1,
                                parent_run_id: ident.run_id.clone(),
                                parent_outbox_id,
                                parent_source_sha256: parent.source_sha256.clone(),
                                parent_schedule_sha256: parent.schedule_sha256.clone(),
                                terminal_sha256: terminal.digest().into(),
                                status: t.status,
                                generated_index: g.generated_index,
                                event_rowid: snapshot.rowid,
                                external_event_id: g.external_id.clone(),
                                internal_event_id: g.internal_id.clone(),
                            },
                        };
                        match prepare_internal_child(&source, now) {
                            Err(reason) => MatchDisposition::Skipped {
                                reason: reason.as_str().into(),
                            },
                            Ok(prepared) => {
                                // Reserve only after all future reader/SDK representations fit.
                                one(sqlx::query("INSERT INTO native_function_event_dedupe(account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms) VALUES(?,?,?,?,?,?,?) ON CONFLICT(account_id,workspace_id,function_id,event_id) DO UPDATE SET run_id=excluded.run_id,created_at_ms=excluded.created_at_ms,expires_at_ms=excluded.expires_at_ms WHERE native_function_event_dedupe.expires_at_ms < excluded.created_at_ms").bind(&ident.account_id).bind(&ident.env_id).bind(&reg.id).bind(&g.external_id).bind(child.as_slice()).bind(now).bind(now+86400000).execute(&mut *c).await?.rows_affected())?;
                                let reservation = reservation(
                                    c,
                                    &ident.account_id,
                                    &ident.env_id,
                                    &reg.id,
                                    &g.external_id,
                                )
                                .await?
                                .ok_or(StoreError::InvalidSource)?;
                                if reservation.run_id != child
                                    || reservation.created_at_ms != now
                                    || reservation.expires_at_ms != now + 86400000
                                {
                                    return Err(StoreError::InvariantConflict);
                                }
                                one(sqlx::query("INSERT INTO function_runs(run_id,function_id,function_version,trigger_type,event_id,workspace_id) VALUES(?,?,?,'event',?,?)").bind(child.as_slice()).bind(&reg.id).bind(version).bind(internal.as_slice()).bind(&ident.env_id).execute(&mut *c).await?.rows_affected())?;
                                one(sqlx::query("INSERT INTO native_run_status(run_id,function_id,event_internal_id,status) VALUES(?,?,?,'queued')").bind(child.as_slice()).bind(&reg.id).bind(internal.as_slice()).execute(&mut *c).await?.rows_affected())?;
                                let key = format!("schedule:{run}");
                                let row=sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload,available_at) VALUES(?,?,?,'schedule_run',?,?)").bind(&ident.account_id).bind(&ident.env_id).bind(&key).bind(prepared.source_payload()).bind(&received).execute(&mut *c).await?;
                                one(row.rows_affected())?;
                                if !(1..=(1_i64 << 53) - 1).contains(&row.last_insert_rowid()) {
                                    return Err(StoreError::UnsupportedSource);
                                }
                                let outbox = Outbox {
                                    id: row.last_insert_rowid(),
                                    account_id: ident.account_id.clone(),
                                    workspace_id: ident.env_id.clone(),
                                    dedupe_key: key,
                                    kind: "schedule_run".into(),
                                    payload: prepared.source_payload().into(),
                                };
                                let assoc = run_snapshot(c, &child).await?;
                                let role = format!("child:{}:{}", g.generated_index, reg.id);
                                link(c, &parent.run_id, "source", &role, Some(outbox.id), None)
                                    .await?;
                                link(
                                    c,
                                    &parent.run_id,
                                    "run",
                                    &role,
                                    Some(assoc.rowid),
                                    Some(&child),
                                )
                                .await?;
                                link(c, &parent.run_id, "status", &role, None, Some(&child))
                                    .await?;
                                // Go Schedule -> createCancellationPauses for
                                // the run this lifecycle event triggers.
                                crate::pause::create_cancellations(
                                    c,
                                    &crate::pause::NewCancellations {
                                        run_id: &run,
                                        function_id: &reg.id,
                                        account_id: &ident.account_id,
                                        cancel: &schedule.cancel,
                                        trigger_event: &event_value,
                                    },
                                    now,
                                )
                                .await?;
                                crate::timeouts::create(
                                    c,
                                    &run,
                                    &reg.id,
                                    &ident.account_id,
                                    schedule.timeouts.as_ref(),
                                    now,
                                )
                                .await?;
                                MatchDisposition::Scheduled {
                                    reservation,
                                    run_association: Box::new(assoc),
                                    internal_event_id: internal,
                                    outbox,
                                    source_payload: prepared.source_payload().into(),
                                    source_sha256: prepared.source_sha256().into(),
                                }
                            }
                        }
                    }
                }
            };
            matches.push(MatchDecision {
                generated_index: g.generated_index,
                function_id: reg.id.clone(),
                app_id: reg.app.clone(),
                function_version: version,
                configuration_sha256: digest(&reg.raw),
                matching_trigger_indices: indices,
                disposition,
            });
        }
        events.push(snapshot);
    }
    Ok((events, matches))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `runner.functions` matches the published `inngest/function.*` events
    /// against wildcard triggers too.
    #[test]
    fn a_wildcard_trigger_matches_a_published_function_event() {
        let registration = Registration {
            id: "listener".into(),
            app: Some("app".into()),
            raw: json!({"fv":1,"name":"listener","slug":"listener",
                "triggers":[{"event":"orders/*"},{"event":"inngest/*"}],
                "steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/sdk"}]})
            .to_string()
            .into_bytes(),
            method: Some("serve".into()),
        };
        let name = "inngest/function.finished";
        let (_, indices, selection) = selected(&registration, name, &json!({"name": name}));
        assert_eq!(indices, [1]);
        assert!(selection.is_ok());
    }

    // Authoring gate: same function matching both generated events must get two
    // pair-key decisions/reservations/children. This is honestly SQL component
    // Failed DATA, not D authority or a fabricated SDK completion. Existing
    // codec cases cannot exercise this real first-T2 matcher and SQL tuple.
    #[tokio::test]
    async fn failed_data_pair_keys_and_receiver_rounding_use_actual_matcher_sql() {
        let (_dir, pool) = super::super::super::tests::database().await;
        let op = super::super::super::tests::fixture(&pool, 1, true).await;
        let facts = &op.envelope().source;
        let raw: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE id=?")
                .bind(sql_schedule_id(&facts.authority).unwrap())
                .fetch_one(&pool)
                .await
                .unwrap();
        let witness =
            PreparedScheduleV1::from_bytes(raw.as_bytes(), &facts.schedule_sha256).unwrap();
        let binding =
            TerminalBinding::from_data(facts.clone(), witness.metadata()["id"].clone()).unwrap();
        let now = 1_800_000_000_000;
        let pins = (0..2)
            .map(|index| native_step_state::terminal::PinnedEventIdentityV1 {
                external_id: if index == 1 {
                    intake::ulid_string(&facts.run_id)
                } else {
                    intake::ulid_string(&intake::random_ulid(now).unwrap())
                },
                internal_id: intake::ulid_string(&intake::random_ulid(now).unwrap()),
            })
            .collect();
        let terminal = TerminalPayload::new(
            &binding,
            native_step_state::terminal::TerminalInputV1 {
                status: native_step_state::terminal::TerminalStatus::Failed,
                finished_at_ms: now,
                finished_at: "2027-01-15T08:00:00.000Z".into(),
                output: native_step_state::terminal::TerminalOutputV1::RawJson(
                    "9007199254740993".into(),
                ),
                error_json: None,
                pinned_ids: pins,
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();
        assert_eq!(terminal.payload().finish_output, "9007199254740993");
        assert!(
            terminal.payload().generated_events[0]
                .sql_data_json
                .contains("9007199254740992"),
            "receiver uses Go float64 while finish retains raw token"
        );
        let app = "00000000-0000-4000-c000-000000000000";
        let function = "11111111-1111-4111-a111-111111111111";
        sqlx::query("INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url) VALUES(?,'handler','js','4.3.0','ok','fixture','http://127.0.0.1:9999')").bind(app).execute(&pool).await.unwrap();
        let raw=json!({"id":"handler","fv":1,"name":"handler","slug":"handler","triggers":[{"event":"inngest/function.finished"},{"event":"inngest/function.failed"}],"steps":[{"id":"step","name":"step","uri":"http://127.0.0.1:9999/handler","retries":0}]}).to_string();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config) VALUES(?,?,'handler','handler',?)",
        )
        .bind(function)
        .bind(app)
        .bind(&raw)
        .execute(&pool)
        .await
        .unwrap();
        let mut c = pool.acquire().await.unwrap();
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
            .bind(facts.run_id.as_slice())
            .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
            .execute(&mut *tx)
            .await
            .unwrap();
        let (events, matches) = match_generated(&mut tx, &terminal, now).await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(matches.len(), 2);
        let mut children = vec![];
        for (index, m) in matches.iter().enumerate() {
            assert_eq!(m.generated_index, index as u8);
            assert_eq!(m.function_id, function);
            assert_eq!(m.configuration_sha256, digest(raw.as_bytes()));
            assert_eq!(m.matching_trigger_indices, vec![index as u32]);
            let MatchDisposition::Scheduled {
                reservation,
                run_association,
                source_payload,
                ..
            } = &m.disposition
            else {
                panic!("pair must schedule");
            };
            assert_eq!(reservation.run_id, run_association.run_id);
            assert_eq!(
                reservation.event_id,
                terminal.payload().generated_events[index].external_id
            );
            assert_eq!(reservation.created_at_ms, now);
            assert_eq!(reservation.expires_at_ms, now + 86400000);
            let source = InternalSourceV2::from_bytes(
                source_payload.as_bytes(),
                &digest(source_payload.as_bytes()),
            )
            .unwrap();
            assert_eq!(source.provenance.generated_index, index as u8);
            assert_eq!(events[index].account_id, None);
            assert_eq!(events[index].event_user, "null");
            children.push(reservation.run_id);
        }
        assert_ne!(children[0], children[1]);
        tx.rollback().await.unwrap();
        let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM native_finalizations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            receipts, 0,
            "DATA component probe never claims C authority or publishes a receipt"
        );
    }
}
