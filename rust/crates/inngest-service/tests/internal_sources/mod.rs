//! Conditional SQL seal fixtures plus actual native T1/readers. These fixtures
//! do not execute the sole service T2 writer or grant sealed SDK completion.
use super::*;
use inngest_service::internal_child::prepare_internal_child;
use native_step_state::{operation::*, queue::*, schedule::*, terminal::*};
use sqlx::{Row, SqliteConnection};
fn id(ms: i64, n: u128) -> String {
    let mut v = ((ms as u128) << 80) | n;
    let alphabet = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut a = [b'0'; 26];
    for c in a.iter_mut().rev() {
        *c = alphabet[(v & 31) as usize];
        v >>= 5;
    }
    String::from_utf8(a.to_vec()).unwrap()
}
fn sha(b: &[u8]) -> String {
    format!("{:x}", Sha256::digest(b))
}
struct Policy;
impl BlockingPolicy for Policy {
    async fn is_blocked(&mut self, _: &str, _: &str) -> Result<bool, ScheduleError> {
        Ok(false)
    }
    async fn block(&mut self, _: &str, _: &str, _: UnknownReason) -> Result<(), ScheduleError> {
        panic!("native fixture invariant")
    }
}
async fn run_snapshot(c: &mut SqliteConnection, run: &[u8; 16]) -> Value {
    let r = sqlx::query("SELECT rowid,* FROM function_runs WHERE run_id=?")
        .bind(run.as_slice())
        .fetch_one(c)
        .await
        .unwrap();
    let values = json!([
        run,
        r.get::<String, _>("run_started_at"),
        r.get::<String, _>("function_id"),
        r.get::<i64, _>("function_version"),
        r.get::<String, _>("trigger_type"),
        r.get::<Vec<u8>, _>("event_id"),
        r.get::<Option<Vec<u8>>, _>("batch_id"),
        r.get::<Option<Vec<u8>>, _>("original_run_id"),
        r.get::<Option<String>, _>("cron"),
        r.get::<String, _>("workspace_id")
    ]);
    json!({"rowid":r.get::<i64,_>("rowid"),"run_id":values[0],"run_started_at":values[1],"function_id":values[2],"function_version":values[3],"trigger_type":values[4],"event_id":values[5],"batch_id":values[6],"original_run_id":values[7],"cron":values[8],"workspace_id":values[9],"original_row_json":values.to_string()})
}
async fn event_snapshot(c: &mut SqliteConnection, event: &[u8; 16]) -> Value {
    let r = sqlx::query("SELECT rowid,* FROM events WHERE internal_id=?")
        .bind(event.as_slice())
        .fetch_one(c)
        .await
        .unwrap();
    let v = json!([
        event,
        r.get::<Option<String>, _>("account_id"),
        r.get::<Option<String>, _>("workspace_id"),
        r.get::<Option<String>, _>("source"),
        r.get::<Option<String>, _>("source_id"),
        r.get::<String, _>("received_at"),
        r.get::<String, _>("event_id"),
        r.get::<String, _>("event_name"),
        r.get::<String, _>("event_data"),
        r.get::<String, _>("event_user"),
        r.get::<Option<String>, _>("event_v"),
        r.get::<String, _>("event_ts")
    ]);
    json!({"rowid":r.get::<i64,_>("rowid"),"internal_id":v[0],"account_id":v[1],"workspace_id":v[2],"source":v[3],"source_id":v[4],"received_at":v[5],"event_id":v[6],"event_name":v[7],"event_data":v[8],"event_user":v[9],"event_v":v[10],"event_ts":v[11],"original_row_json":v.to_string()})
}
async fn link(
    c: &mut SqliteConnection,
    parent: &[u8; 16],
    kind: &str,
    role: &str,
    rowid: Option<i64>,
    target: Option<&[u8; 16]>,
) {
    sqlx::query("INSERT INTO native_terminal_links(receipt_run_id,kind,role,target_rowid,target_id) VALUES(?,?,?,?,?)").bind(parent.as_slice()).bind(kind).bind(role).bind(rowid).bind(target.map(|x|x.as_slice())).execute(c).await.unwrap();
}
struct Children {
    parent_owner: FinalizingOwner,
    sources: Vec<InternalSourceV2>,
    terminal: TerminalPayload,
    operation: StoredOperation,
}
async fn sealed_children(f: &Fixture) -> Children {
    sealed_children_with(f, "valid").await
}
async fn sealed_children_with(f: &Fixture, change: &str) -> Children {
    let children = sealed_children_unreconciled(f, change).await;
    // These retained tests own source readers, not the C writer. Positive
    // component histories must now finish actual journaled cleanup/T4 before
    // asking A/B to mutate. Contradictory DATA stays unreconciled and is rejected
    // by the real source/history admission. No fake receipt or C authority.
    if matches!(
        change,
        "valid"
            | "sql_time_equivalent"
            | "evidence_last"
            | "evidence_compact_last"
            | "evidence_over"
    ) {
        let mut queue = QueueClient::connect(&f.store.config).await.unwrap();
        let binding = actual_sql_cleanup_binding(&f.db, &children.terminal).await;
        let cleanup = queue
            .prepare_cleanup(&children.parent_owner, &binding)
            .await
            .unwrap();
        let outcome = actual_component_cleanup(f, &mut queue, &cleanup).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
    }
    children
}
async fn sealed_children_unreconciled(f: &Fixture, change: &str) -> Children {
    // The immutable real SDK descriptor exports the distinct lifecycle
    // handler and its own actual fnId URI; no synthetic registration identity.
    let descriptor = f.sdk.descriptor();
    let handler = &descriptor["functions"][1];
    let childrow = sqlx::query("SELECT id,app_id,config FROM functions WHERE slug=?")
        .bind(handler["id"].as_str().unwrap())
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    let childfn: String = childrow.get("id");
    let childapp: String = childrow.get("app_id");
    // Model a first-writer mapping error before the receipt exists. All actual
    // rows are snapshotted and sealed with the normal native5 guards retained.
    let parent_update = match change {
        "sql_parent_event_data" => {
            Some("UPDATE events SET event_data='{\"review\":true}' WHERE internal_id=?")
        }
        "sql_parent_event_id" => {
            Some("UPDATE events SET event_id='review/wrong-id' WHERE internal_id=?")
        }
        "sql_parent_event_name" => {
            Some("UPDATE events SET event_name='review/wrong-name' WHERE internal_id=?")
        }
        "sql_parent_event_user" => Some("UPDATE events SET event_user='null' WHERE internal_id=?"),
        "sql_parent_event_version" => {
            Some("UPDATE events SET event_v='review' WHERE internal_id=?")
        }
        "sql_parent_event_time" => {
            Some("UPDATE events SET event_ts='2001-01-01 00:00:00' WHERE internal_id=?")
        }
        "sql_parent_event_account" => Some(
            "UPDATE events SET account_id='11111111-1111-4111-a111-111111111111' WHERE internal_id=?",
        ),
        "sql_parent_event_workspace" => Some(
            "UPDATE events SET workspace_id='11111111-1111-4111-a111-111111111111' WHERE internal_id=?",
        ),
        "sql_parent_event_source" => Some("UPDATE events SET source='review' WHERE internal_id=?"),
        "sql_parent_event_source_id" => Some(
            "UPDATE events SET source_id='11111111-1111-4111-a111-111111111111' WHERE internal_id=?",
        ),
        "sql_time_equivalent" => Some(
            "UPDATE events SET event_ts=replace(replace(event_ts,'T',' '),'Z','') WHERE internal_id=?",
        ),
        _ => None,
    };
    if let Some(query) = parent_update {
        sqlx::query(query)
            .bind(ulid(&f.source.internal_event_id).as_slice())
            .execute(&f.db.pool)
            .await
            .unwrap();
    }
    let run_update = match change {
        "sql_parent_run_function" => Some(
            "UPDATE function_runs SET function_id='11111111-1111-4111-a111-111111111111' WHERE run_id=?",
        ),
        "sql_parent_run_version" => {
            Some("UPDATE function_runs SET function_version=function_version+1 WHERE run_id=?")
        }
        "sql_parent_run_workspace" => Some(
            "UPDATE function_runs SET workspace_id='11111111-1111-4111-a111-111111111111' WHERE run_id=?",
        ),
        _ => None,
    };

    let raw_config: String = childrow.get("config");
    let config: Value = serde_json::from_str(&raw_config).unwrap();
    let step = &config["steps"][0];
    let childfunction = ScheduleFunction {
        version: config["fv"].as_u64().unwrap() as u32,
        name: config["name"].as_str().unwrap().into(),
        slug: config["slug"].as_str().unwrap().into(),
        step_id: step["id"].as_str().unwrap().into(),
        step_name: step["name"].as_str().unwrap().into(),
        step_uri: step["uri"].as_str().unwrap().into(),
        retries: step["retries"].as_u64().unwrap() as u32,
        priority_factor: None,
    };
    let row = sqlx::query("SELECT id,payload,prepared_payload,prepared_sha256 FROM native_outbox")
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    let parent_outbox: i64 = row.get("id");
    let payload: String = row.get("payload");
    let witness = PreparedScheduleV1::from_bytes(
        row.get::<String, _>("prepared_payload").as_bytes(),
        row.get::<String, _>("prepared_sha256").as_str(),
    )
    .unwrap();
    let facts = SourceFacts {
        authority: SourceAuthority::Schedule {
            outbox_id: parent_outbox,
        },
        run_id: ulid(&f.source.identity.run_id),
        source_sha256: sha(payload.as_bytes()),
        source_payload: payload,
        schedule_sha256: witness.digest().into(),
    };
    let data = ValidatedSource::new(facts.clone(), &witness).unwrap();
    let mut q = QueueClient::connect(&f.store.config).await.unwrap();
    let candidate = q.scan(ScanMode::Ready).await.unwrap().pop().unwrap();
    let claim = q.prepare_claim(&data, candidate).await.unwrap();
    let outcome = q.apply(&claim, &mut Policy).await;
    let owner = claim.owner(&outcome).unwrap();
    let mark = q.prepare_mark_started(&owner).await.unwrap();
    let outcome = q.apply(&mark, &mut Policy).await;
    let owner = mark.owner(&outcome).unwrap();
    let now = q.server_time_ms().await.unwrap();
    let at: String =
        sqlx::query_scalar("SELECT strftime('%Y-%m-%dT%H:%M:%fZ',?/1000.0,'unixepoch')")
            .bind(now)
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
    let binding =
        TerminalBinding::from_data(facts.clone(), witness.metadata()["id"].clone()).unwrap();
    let terminal = TerminalPayload::new(
        &binding,
        TerminalInputV1 {
            status: TerminalStatus::Failed,
            finished_at_ms: now,
            finished_at: at.clone(),
            output: TerminalOutputV1::RawJson("[9007199254740993]".into()),
            error_json: None,
            pinned_ids: vec![
                PinnedEventIdentityV1 {
                    external_id: id(now, 101),
                    internal_id: id(now, 102),
                },
                PinnedEventIdentityV1 {
                    external_id: f.source.identity.run_id.clone(),
                    internal_id: id(now, 103),
                },
            ],
            attempt: 0,
            group_id: None,
            history_result: None,
        },
    )
    .unwrap();
    let t1 = q.prepare_terminal(&owner, &terminal).await.unwrap();
    let outcome = q.apply(&t1, &mut Policy).await;
    let parent_owner = t1.finalizing_owner(&outcome).unwrap();
    let QueueOutcome::Applied(result) = outcome else {
        panic!("T1 did not apply")
    };
    let op = t1.stored();
    let e = op.envelope();
    let mut c = f.db.pool.acquire().await.unwrap();
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
    // Retain the ACTUAL original T1 operation and its actual result. This direct
    // fixture seed is not the unimplemented C journal/terminal coordinator.
    sqlx::query("INSERT INTO native_operation_intents(operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES(?,'terminal_intent',?,'schedule',?,?,?,?,?,?)").bind(&e.operation_id).bind(facts.run_id.as_slice()).bind(parent_outbox.to_string()).bind(parent_outbox).bind(&facts.schedule_sha256).bind(op.as_bytes()).bind(op.sha256()).bind(e.send_deadline_ms).execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE native_operation_intents SET state='proven',revision=1,evidence=? WHERE operation_id=?").bind(serde_json::to_vec(&result).unwrap()).bind(&e.operation_id).execute(&mut *tx).await.unwrap();
    if let Some(query) = run_update {
        sqlx::query(query)
            .bind(ulid(&f.source.identity.run_id).as_slice())
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    if change == "sql_parent_run_function" {
        sqlx::query("UPDATE native_run_status SET function_id='11111111-1111-4111-a111-111111111111' WHERE run_id=?").bind(facts.run_id.as_slice()).execute(&mut *tx).await.unwrap();
    }
    sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
        .bind(facts.run_id.as_slice())
        .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
        .execute(&mut *tx)
        .await
        .unwrap();
    let finish=sqlx::query("INSERT INTO function_finishes(run_id,status,completed_step_count,created_at,output) VALUES(?,'Failed',0,?,?)").bind(facts.run_id.as_slice()).bind(&at).bind(&terminal.payload().finish_output).execute(&mut *tx).await.unwrap().last_insert_rowid();
    sqlx::query("UPDATE native_run_status SET status='failed' WHERE run_id=?")
        .bind(facts.run_id.as_slice())
        .execute(&mut *tx)
        .await
        .unwrap();
    let parent_run = run_snapshot(&mut tx, &facts.run_id).await;
    let parent_event = event_snapshot(&mut tx, &ulid(&f.source.internal_event_id)).await;
    for (kind, role, row, target) in [
        ("source", "parent", Some(parent_outbox), None),
        ("status", "parent", None, Some(facts.run_id)),
        (
            "run",
            "parent",
            parent_run["rowid"].as_i64(),
            Some(facts.run_id),
        ),
        (
            "event",
            "parent",
            parent_event["rowid"].as_i64(),
            Some(ulid(&f.source.internal_event_id)),
        ),
        ("finish", "finish", Some(finish), Some(facts.run_id)),
    ] {
        link(&mut tx, &facts.run_id, kind, role, row, target.as_ref()).await;
    }
    let mut generated = vec![];
    let mut matches = vec![];
    let mut sources = vec![];
    for g in &terminal.payload().generated_events {
        let event: Value = serde_json::from_str(&g.delivery_event_json).unwrap();
        let ev = ulid(&g.internal_id);
        let selected = g.generated_index == 0;
        let wrong = |suffix: &str| selected && change == format!("sql_event_{suffix}");
        let alternate_time = at.replace('T', " ").trim_end_matches('Z').to_owned();
        let eventrow=sqlx::query("INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at,account_id,workspace_id,source,source_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)")
            .bind(ev.as_slice()).bind(&g.external_id)
            .bind(if wrong("name") { "review/wrong-name" } else { event["name"].as_str().unwrap() })
            .bind(&g.sql_data_json)
            .bind(&g.sql_user_json)
            .bind(wrong("version").then_some("review"))
            .bind(if wrong("time") { "2001-01-01 00:00:00" } else if change == "sql_time_equivalent" { &alternate_time } else { &at })
            .bind(&at)
            .bind(wrong("account").then_some("11111111-1111-4111-a111-111111111111"))
            .bind(wrong("workspace").then_some("11111111-1111-4111-a111-111111111111"))
            .bind(wrong("source").then_some("review"))
            .bind(wrong("source_id").then_some("11111111-1111-4111-a111-111111111111"))
            .execute(&mut *tx).await.unwrap().last_insert_rowid();
        let childrun = id(now, 200 + u128::from(g.generated_index));
        let child = ulid(&childrun);
        let mut identity = f.source.identity.clone();
        identity.run_id = childrun.clone();
        identity.function_id = childfn.clone();
        identity.app_id = childapp.clone();
        let mut source = InternalSourceV2 {
            v: 2,
            identity,
            internal_event_id: g.internal_id.clone(),
            function: childfunction.clone(),
            event_json: g.delivery_event_json.clone(),
            received_at_ms: now,
            scheduled_at_ms: now + 60000 * i64::from(g.generated_index),
            provenance: TerminalProvenanceV1 {
                v: 1,
                parent_run_id: f.source.identity.run_id.clone(),
                parent_outbox_id: parent_outbox,
                parent_source_sha256: facts.source_sha256.clone(),
                parent_schedule_sha256: facts.schedule_sha256.clone(),
                terminal_sha256: terminal.digest().into(),
                status: TerminalStatus::Failed,
                generated_index: g.generated_index,
                event_rowid: eventrow,
                external_event_id: g.external_id.clone(),
                internal_event_id: g.internal_id.clone(),
            },
        };
        if g.generated_index == 0 {
            match change {
                "parent_source" => source.provenance.parent_source_sha256 = "0".repeat(64),
                "parent_schedule" => source.provenance.parent_schedule_sha256 = "0".repeat(64),
                "terminal" => source.provenance.terminal_sha256 = "0".repeat(64),
                "event_row" => source.provenance.event_rowid += 1000,
                "child" => source.identity.run_id = id(now, 500),
                "event_identity" => {
                    source.internal_event_id = id(now, 600);
                    source.provenance.internal_event_id = source.internal_event_id.clone();
                }
                "app" => source.identity.app_id = "11111111-1111-4111-a111-111111111111".into(),
                _ => {}
            }
        }
        let prepared = prepare_internal_child(&source, now).unwrap();
        sqlx::query("INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id) VALUES(?,?,?,?,?)").bind(child.as_slice()).bind(&source.identity.function_id).bind(source.function.version).bind(ev.as_slice()).bind(&source.identity.env_id).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO native_run_status(run_id,function_id,event_internal_id,status) VALUES(?,?,?,'queued')").bind(child.as_slice()).bind(&source.identity.function_id).bind(ev.as_slice()).execute(&mut *tx).await.unwrap();
        let dedupe = format!("schedule:{childrun}");
        let outbox=sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload) VALUES(?,?,?,'schedule_run',?)").bind(&source.identity.account_id).bind(&source.identity.env_id).bind(&dedupe).bind(prepared.source_payload()).execute(&mut *tx).await.unwrap().last_insert_rowid();
        sqlx::query("INSERT INTO native_function_event_dedupe(account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms) VALUES(?,?,?,?,?,?,?)").bind(&source.identity.account_id).bind(&source.identity.env_id).bind(&source.identity.function_id).bind(&g.external_id).bind(child.as_slice()).bind(now).bind(now+86400000).execute(&mut *tx).await.unwrap();
        let run = run_snapshot(&mut tx, &child).await;
        let mut evsnapshot = event_snapshot(&mut tx, &ev).await;
        evsnapshot["generated_index"] = json!(g.generated_index);
        evsnapshot["publication_json"] = json!(g.publication_json);
        evsnapshot["delivery_event_json"] = json!(g.delivery_event_json);
        generated.push(evsnapshot);
        let role = format!(
            "child:{}:{}",
            g.generated_index, source.identity.function_id
        );
        let generated_role = format!("generated:{}", g.generated_index);
        link(
            &mut tx,
            &facts.run_id,
            "event",
            &generated_role,
            Some(eventrow),
            Some(&ev),
        )
        .await;
        link(&mut tx, &facts.run_id, "source", &role, Some(outbox), None).await;
        link(&mut tx, &facts.run_id, "status", &role, None, Some(&child)).await;
        link(
            &mut tx,
            &facts.run_id,
            "run",
            &role,
            run["rowid"].as_i64(),
            Some(&child),
        )
        .await;
        matches.push(json!({"generated_index":g.generated_index,"function_id":source.identity.function_id,"app_id":childapp,"function_version":source.function.version,"configuration_sha256":sha(raw_config.as_bytes()),"matching_trigger_indices":[g.generated_index],"disposition":{"kind":"scheduled","reservation":{"account_id":source.identity.account_id,"workspace_id":source.identity.env_id,"function_id":source.identity.function_id,"event_id":g.external_id,"run_id":child,"created_at_ms":now,"expires_at_ms":now+86400000},"run_association":run,"internal_event_id":ev,"outbox":{"id":outbox,"account_id":source.identity.account_id,"workspace_id":source.identity.env_id,"dedupe_key":dedupe,"kind":"schedule_run","payload":prepared.source_payload()},"source_payload":prepared.source_payload(),"source_sha256":prepared.source_sha256()}}));
        sources.push(source);
    }
    let mut evidence = json!({"v":1,"terminal_sha256":terminal.digest(),"parent_run":parent_run,"parent_event":parent_event,"finish":{"rowid":finish,"run_id":facts.run_id,"status":"Failed","completed_step_count":0,"created_at":at,"output":terminal.payload().finish_output},"generated_events":generated,"matches":matches});
    if matches!(
        change,
        "evidence_last" | "evidence_compact_last" | "evidence_over"
    ) {
        // A structurally sealable skipped decision pads the COMPLETE retained
        // set. No trigger, inventory or association guard is dropped. This is
        // conditional SQL data, not first-T2 registry/matching certification.
        let matches = evidence["matches"].as_array_mut().unwrap();
        matches.push(json!({"generated_index":0,"function_id":"zzzz-boundary-data","app_id":null,"function_version":null,"configuration_sha256":"0".repeat(64),"matching_trigger_indices":[],"disposition":{"kind":"skipped","reason":""}}));
        matches.sort_by(|a, b| {
            a["generated_index"]
                .as_u64()
                .cmp(&b["generated_index"].as_u64())
                .then_with(|| a["function_id"].as_str().cmp(&b["function_id"].as_str()))
        });
        let target = 4 * 1024 * 1024 + usize::from(change == "evidence_over");
        let remaining = target - evidence.to_string().len();
        let index = evidence["matches"]
            .as_array()
            .unwrap()
            .iter()
            .position(|m| m["function_id"] == "zzzz-boundary-data")
            .unwrap();
        if change == "evidence_last" {
            // Raw UTF-8 byte admission is distinct from dense typed-data work.
            // JSON whitespace is admitted by the existing storage/read codec.
            evidence["matches"][index]["disposition"]["reason"] = json!("é");
        } else {
            evidence["matches"][index]["disposition"]["reason"] = json!(format!(
                "{}{}",
                "é".repeat(remaining / 2),
                if remaining.is_multiple_of(2) { "" } else { "x" }
            ));
            assert_eq!(evidence.to_string().len(), target);
        }
    }
    let mut evidence_json = evidence.to_string();
    if change == "evidence_last" {
        let padding = 4 * 1024 * 1024 - evidence_json.len();
        evidence_json.extend(std::iter::repeat_n(' ', padding));
        assert_eq!(evidence_json.len(), 4 * 1024 * 1024);
    }
    sqlx::query("UPDATE native_finalizations SET match_evidence=? WHERE run_id=?")
        .bind(evidence_json)
        .bind(facts.run_id.as_slice())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    Children {
        parent_owner,
        sources,
        terminal,
        operation: op.clone(),
    }
}
#[tokio::test]
async fn internal_sql_source_real_schedule_status_owned_sdk_continue_and_replay() {
    let f = Fixture::start("internal-source").await;
    let children = sealed_children(&f).await;
    let source = &children.sources[0];
    let dispatcher = f.dispatcher().await;
    assert!(matches!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Proven { .. }
    ));
    assert_eq!(dispatcher.reconcile().await.unwrap(), 1);
    assert!(matches!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Proven { .. }
    ));
    assert_eq!(dispatcher.reconcile().await.unwrap(), 1);
    // Changing registrations after the seal cannot replace pinned source facts.
    sqlx::query("UPDATE functions SET config='{}' WHERE id=?")
        .bind(&source.identity.function_id)
        .execute(&f.db.pool)
        .await
        .unwrap();
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    assert_eq!(owner.run_id(), source.identity.run_id);
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &f.config())
        .await
        .unwrap();
    let request = f.sdk.received();
    let mut clock = ScheduleClient::connect(&f.store.config).await.unwrap();
    let data = prepare_internal_child(source, clock.server_time_ms().await.unwrap()).unwrap();
    assert_eq!(
        request["bodyBytes"].as_u64(),
        Some(data.initial_request_bytes() as u64)
    );
    assert_eq!(
        request["body"]["event"]["name"],
        "inngest/function.finished"
    );
    assert_eq!(
        request["body"]["event"]["data"]["result"][0],
        json!(9007199254740992u64)
    );
    assert_eq!(request["body"]["event"]["user"], json!({}));
    assert_eq!(
        request["body"]["event"]["data"]["events"][0]["user"],
        json!({})
    );
    let successor = match dispatcher.continue_owned_sdk(proposal).await.unwrap() {
        OperationDispatchResult::Confirmed { owner, .. } => owner,
        _ => None,
    };
    assert!(successor.is_none());
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &f.config())
        .await
        .unwrap();
    assert!(matches!(
        proposal.response().disposition,
        SdkDisposition::RunComplete(_)
    ));
    drop(proposal);
    let response = f
        .app
        .router()
        .oneshot(
            Request::get(format!("/native/v1/runs/{}", source.identity.run_id))
                .header("authorization", "Bearer signkey-test-control")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = f
        .app
        .router()
        .oneshot(
            Request::post("/e/events")
                .header("content-type", "application/json")
                .body(Body::from(source.event_json.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(f.sdk.post_count(), 2);
    assert_eq!(children.terminal.payload().generated_events.len(), 2);
    assert_eq!(
        children.operation.envelope().kind,
        OperationKind::TerminalIntent
    );
    f.app.close().await;
}

#[tokio::test]
async fn internal_sources_refuse_wrong_parent_bindings_and_missing_native_proof_before_effects() {
    for change in [
        "parent_source",
        "parent_schedule",
        "terminal",
        "event_row",
        "child",
        "event_identity",
        "app",
        "native_proof",
    ] {
        let f = Fixture::start("internal-source").await;
        let children = sealed_children_with(&f, change).await;
        let child = &children.sources[0];
        let sealed:i64=sqlx::query_scalar("SELECT count(*) FROM native_terminal_anchors WHERE run_id=? AND sealed=1 AND legacy_unknown=0").bind(ulid(&f.source.identity.run_id).as_slice()).fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(
            sealed, 1,
            "{change}: reach the source reader after actual native5 seal"
        );
        if change == "native_proof" {
            let mut c = f.store.connection().await;
            let _: () = redis::cmd("HSET")
                .arg(format!(
                    "{{estate:{0}}}:native:run:{0}",
                    f.source.identity.run_id
                ))
                .arg("term_sha")
                .arg("0".repeat(64))
                .query_async(&mut c)
                .await
                .unwrap();
        }
        let mut c = f.store.connection().await;
        let before: Vec<String> = redis::cmd("KEYS")
            .arg("*")
            .query_async(&mut c)
            .await
            .unwrap();
        let dispatcher = f.dispatcher().await;
        assert!(dispatcher.dispatch_next().await.is_err(), "{change}");
        let after: Vec<String> = redis::cmd("KEYS")
            .arg("*")
            .query_async(&mut c)
            .await
            .unwrap();
        let mut before = before;
        let mut after = after;
        before.sort();
        after.sort();
        assert_eq!(before, after, "{change}: no native child/effect keys");
        let exists: i64 = redis::cmd("EXISTS")
            .arg(format!(
                "{{estate:{0}}}:native:run:{0}",
                child.identity.run_id
            ))
            .query_async(&mut c)
            .await
            .unwrap();
        assert_eq!(exists, 0, "{change}");
        assert_eq!(f.sdk.post_count(), 0, "{change}");
        f.app.close().await;
    }
}

#[tokio::test]
async fn internal_child_capacity_checks_complete_escaped_claim_and_actual_sdk_body() {
    let f = Fixture::start("internal-source").await;
    let children = sealed_children(&f).await;
    let original = &children.sources[0];
    let mut clock = ScheduleClient::connect(&f.store.config).await.unwrap();
    let now = clock.server_time_ms().await.unwrap();
    // This is standalone bounded capacity DATA, not another SQL/native receipt.
    let sized = |n: usize| {
        let mut s = original.clone();
        let mut event: Value = serde_json::from_str(&s.event_json).unwrap();
        event["data"]["result"] = json!(["\"\\".repeat(n), "\"\\".repeat(n)]);
        s.event_json = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
            event["id"], event["name"], event["data"], event["ts"]
        );
        s
    };
    let mut low = 0;
    let mut high = 32000;
    while low + 1 < high {
        let mid = (low + high) / 2;
        if prepare_internal_child(&sized(mid), now).is_ok() {
            low = mid
        } else {
            high = mid
        }
    }
    let source = sized(low);
    let prepared = prepare_internal_child(&source, now).unwrap();
    assert!(prepared.first_claim_bound() > 4 * 1024 * 1024 - 4096);
    let rejected = sized(high);
    rejected.to_bytes().unwrap(); // Valid source and generated-event ceilings alone are insufficient.
    assert!(matches!(
        prepare_internal_child(&rejected, now),
        Err(inngest_service::internal_child::ChildSkipReason::SourceOversize)
    ));
    let store = Store::start().await;
    let mut publisher = ScheduleClient::connect(&store.config).await.unwrap();
    let w = prepared.witness();
    let envelope = ClaimEnvelope::new(
        uuid::Uuid::new_v4().to_string(),
        publisher.server_time_ms().await.unwrap() + 30000,
    )
    .unwrap();
    assert_eq!(
        publisher.apply(w, &envelope, &mut Policy).await,
        ScheduleOutcome::Applied
    );
    let facts = SourceFacts {
        authority: SourceAuthority::Schedule { outbox_id: 1 },
        run_id: ulid(&source.identity.run_id),
        source_payload: prepared.source_payload().into(),
        source_sha256: prepared.source_sha256().into(),
        schedule_sha256: w.digest().into(),
    };
    let data = ValidatedSource::new(facts, w).unwrap();
    let mut queue = QueueClient::connect(&store.config).await.unwrap();
    let candidate = queue.scan(ScanMode::Ready).await.unwrap().pop().unwrap();
    let claim = queue.prepare_claim(&data, candidate).await.unwrap();
    assert!(claim.as_bytes().len() <= prepared.first_claim_bound());
    assert!(matches!(
        queue.apply(&claim, &mut Policy).await,
        QueueOutcome::Applied(_)
    ));
    assert!(
        prepared.initial_request_bytes() <= sdk_transport::sdk_request::MAX_SDK_REQUEST_BODY_SIZE
    );
    if let Some(dir) = std::env::var_os("INTERNAL_SOURCE_EVIDENCE_DIR") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("capacity.json"),json!({"last_admitted_string_pairs":low,"first_skipped_string_pairs":high,"source_bytes":prepared.source_payload().len(),"witness_bytes":w.as_bytes().len(),"actual_store_claim_bytes":claim.as_bytes().len(),"complete_claim_bound":prepared.first_claim_bound(),"actual_sdk_request_bytes":prepared.initial_request_bytes(),"skip_reason":"source_oversize","snapshot_reserve_bytes":1048576,"fake_receipt":false}).to_string()).unwrap();
    }
    f.app.close().await;
}

#[tokio::test]
async fn internal_source_genuine_native_a_skip_retains_authenticated_historical_association() {
    let f = Fixture::start("internal-source").await;
    let children = sealed_children(&f).await;
    let source = &children.sources[0];
    let mut clock = ScheduleClient::connect(&f.store.config).await.unwrap();
    let prepared = prepare_internal_child(source, clock.server_time_ms().await.unwrap()).unwrap();
    let mut c = f.store.connection().await;
    // Existing Go seen/dedupe state is an input, not a supplied effect outcome.
    // The actual A script must produce and independently prove the skip.
    let _: () = redis::cmd("SET")
        .arg(format!(
            "{{queue}}:queue:seen:{}",
            prepared.witness().item_id()
        ))
        .arg("seen")
        .query_async(&mut c)
        .await
        .unwrap();
    let dispatcher = f.dispatcher().await;
    assert!(matches!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Proven { .. }
    ));
    assert_eq!(dispatcher.reconcile().await.unwrap(), 1);
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE run_id=?")
        .bind(ulid(&source.identity.run_id).as_slice())
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    assert_eq!(n, 0);
    let n: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_skipped WHERE receipt_run_id=?")
            .bind(ulid(&f.source.identity.run_id).as_slice())
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
    assert_eq!(n, 1);
    let response = f
        .app
        .router()
        .oneshot(
            Request::get(format!("/native/v1/runs/{}", source.identity.run_id))
                .header("authorization", "Bearer signkey-test-control")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1048576).await.unwrap()).unwrap();
    assert_eq!(body["status"], "skipped");
    assert_eq!(body["schedule_outcome"], "skipped");
    assert_eq!(f.sdk.post_count(), 0);
    f.app.close().await;
}

#[tokio::test]
async fn complete_sql_evidence_utf8_profile_last_byte_and_oversize_reach_source_loader() {
    // Keep the original dense canonical representation at the real typed
    // source/dispatch owner; it is not an HTTP latency guarantee.
    {
        let f = Fixture::start("internal-source").await;
        let children = sealed_children_with(&f, "evidence_compact_last").await;
        let row: (i64, i64, i64) = sqlx::query_as(
            "SELECT octet_length(f.match_evidence), length(f.match_evidence), a.sealed FROM native_finalizations f JOIN native_terminal_anchors a ON a.run_id=f.run_id WHERE f.run_id=?",
        )
        .bind(ulid(&f.source.identity.run_id).as_slice())
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(row.0, 4 * 1024 * 1024);
        assert!(row.1 < row.0);
        assert_eq!(row.2, 1);
        let dispatcher = f.dispatcher().await;
        let result = dispatcher.dispatch_next().await;
        assert!(
            matches!(result, Ok(DispatchResult::Proven { .. })),
            "dense canonical complete4MiB must reach real dispatch: {result:?}"
        );
        assert_eq!(children.sources.len(), 2);
        assert_eq!(f.sdk.post_count(), 0);
        f.app.close().await;
    }
    for (change, bytes, status) in [
        ("evidence_last", 4 * 1024 * 1024, StatusCode::OK),
        (
            "evidence_over",
            4 * 1024 * 1024 + 1,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let f = Fixture::start("internal-source").await;
        let children = sealed_children_with(&f, change).await;
        let source = &children.sources[0];
        let row=sqlx::query("SELECT sqlite_version() AS engine, octet_length(f.match_evidence) AS bytes, length(f.match_evidence) AS chars, a.sealed FROM native_finalizations f JOIN native_terminal_anchors a ON a.run_id=f.run_id WHERE f.run_id=?").bind(ulid(&f.source.identity.run_id).as_slice()).fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(row.get::<String, _>("engine"), "3.51.3");
        assert_eq!(
            row.get::<i64, _>("sealed"),
            1,
            "actual retention seal precedes the reader"
        );
        assert_eq!(row.get::<i64, _>("bytes"), bytes as i64);
        assert!(row.get::<i64, _>("chars") < bytes as i64);
        let response = f
            .app
            .router()
            .oneshot(
                Request::get(format!("/native/v1/runs/{}", source.identity.run_id))
                    .header("authorization", "Bearer signkey-test-control")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            status,
            "{change}: actual authenticated loader boundary"
        );
        let dispatcher = f.dispatcher().await;
        let result = dispatcher.dispatch_next().await;
        if change == "evidence_last" {
            assert!(
                matches!(result, Ok(DispatchResult::Proven { .. })),
                "{result:?}"
            );
        } else {
            assert!(result.is_err());
            let mut c = f.store.connection().await;
            let exists: i64 = redis::cmd("EXISTS")
                .arg(format!(
                    "{{estate:{0}}}:native:run:{0}",
                    source.identity.run_id
                ))
                .query_async(&mut c)
                .await
                .unwrap();
            assert_eq!(exists, 0);
        }
        assert_eq!(f.sdk.post_count(), 0);
        f.app.close().await;
    }
}

// This is a source-reader intersection fixture, not the future C writer. Both
// SQL seals are conditional data; every native T1/T3/ownership result is real.
async fn actual_sql_cleanup_binding(
    db: &Database,
    terminal: &TerminalPayload,
) -> native_step_state::finalizing::TerminalReceiptBinding {
    use native_step_state::finalizing::*;
    let s = &terminal.payload().source;
    let r=sqlx::query("SELECT f.rowid,f.match_evidence FROM native_finalizations f JOIN native_terminal_anchors a ON a.run_id=f.run_id AND a.receipt_rowid=f.rowid WHERE f.run_id=? AND a.sealed=1 AND a.legacy_unknown=0").bind(s.run_id.as_slice()).fetch_one(&db.pool).await.unwrap();
    let SourceAuthority::Schedule { outbox_id } = s.authority else {
        panic!("schedule source")
    };
    TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
        v: 1,
        parent_run_id: terminal
            .payload()
            .metadata_identifier
            .parse::<Value>()
            .unwrap()["runID"]
            .as_str()
            .unwrap()
            .into(),
        parent_outbox_id: outbox_id,
        source_sha256: s.source_sha256.clone(),
        schedule_sha256: s.schedule_sha256.clone(),
        terminal_sha256: terminal.digest().into(),
        finished_at_ms: terminal.payload().finished_at_ms,
        receipt_rowid: r.get("rowid"),
        evidence_sha256: sha(r.get::<String, _>("match_evidence").as_bytes()),
    })
    .unwrap()
}
async fn conditional_recursive_child_seal(
    db: &Database,
    source: &InternalSourceV2,
    t1: &PreparedQueueOperation,
    terminal: &TerminalPayload,
    result: &OperationResult,
) {
    let e = t1.stored().envelope();
    let s = &e.source;
    let run = s.run_id;
    let SourceAuthority::Schedule { outbox_id } = s.authority else {
        panic!("schedule source")
    };
    let mut c = db.pool.acquire().await.unwrap();
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("INSERT INTO native_operation_intents(operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES(?,'terminal_intent',?,'schedule',?,?,?,?,?,?)").bind(&e.operation_id).bind(run.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&s.schedule_sha256).bind(t1.as_bytes()).bind(t1.digest()).bind(e.send_deadline_ms).execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE native_operation_intents SET state='proven',revision=1,evidence=? WHERE operation_id=?").bind(serde_json::to_vec(result).unwrap()).bind(&e.operation_id).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
        .bind(run.as_slice())
        .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
        .execute(&mut *tx)
        .await
        .unwrap();
    let finish=sqlx::query("INSERT INTO function_finishes(run_id,status,completed_step_count,created_at,output) VALUES(?,'Completed',0,?,?)").bind(run.as_slice()).bind(&terminal.payload().finished_at).bind(&terminal.payload().finish_output).execute(&mut *tx).await.unwrap().last_insert_rowid();
    sqlx::query("UPDATE native_run_status SET status='completed' WHERE run_id=?")
        .bind(run.as_slice())
        .execute(&mut *tx)
        .await
        .unwrap();
    let association = run_snapshot(&mut tx, &run).await;
    let event = event_snapshot(&mut tx, &ulid(&source.internal_event_id)).await;
    for (kind, role, row, target) in [
        ("source", "parent", Some(outbox_id), None),
        ("status", "parent", None, Some(run)),
        ("run", "parent", association["rowid"].as_i64(), Some(run)),
        (
            "event",
            "parent",
            event["rowid"].as_i64(),
            Some(ulid(&source.internal_event_id)),
        ),
        ("finish", "finish", Some(finish), Some(run)),
    ] {
        link(&mut tx, &run, kind, role, row, target.as_ref()).await;
    }
    let evidence = json!({"v":1,"terminal_sha256":terminal.digest(),"parent_run":association,"parent_event":event,"finish":{"rowid":finish,"run_id":run,"status":"Completed","completed_step_count":0,"created_at":terminal.payload().finished_at,"output":terminal.payload().finish_output},"generated_events":[],"matches":[]});
    sqlx::query("UPDATE native_finalizations SET match_evidence=? WHERE run_id=?")
        .bind(evidence.to_string())
        .bind(run.as_slice())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}
struct ChildFinalizingState {
    child: InternalSourceV2,
    t1: PreparedQueueOperation,
    terminal: TerminalPayload,
    data: ValidatedSource,
    finalizing: FinalizingOwner,
}

async fn parent_cleanup_phase(
    f: &Fixture,
) -> (
    QueueClient,
    native_step_state::operation_inspect::OperationInspector,
    InternalSourceV2,
) {
    use native_step_state::operation_inspect::{OperationInspection, OperationInspector};
    let children = sealed_children_unreconciled(f, "valid").await;
    let mut queue = QueueClient::connect(&f.store.config).await.unwrap();
    let binding = actual_sql_cleanup_binding(&f.db, &children.terminal).await;
    let cleanup = queue
        .prepare_cleanup(&children.parent_owner, &binding)
        .await
        .unwrap();
    let outcome = actual_component_cleanup(f, &mut queue, &cleanup).await;
    assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
    let mut inspector = OperationInspector::connect(&f.store.config).await.unwrap();
    assert!(matches!(
        inspector
            .inspect_operation(&children.operation)
            .await
            .unwrap(),
        OperationInspection::Proven(_)
    ));
    let mut c = f.store.connection().await;
    let gone: i64 = redis::cmd("EXISTS")
        .arg(format!(
            "{{estate:{0}}}:metadata:{0}",
            f.source.identity.run_id
        ))
        .query_async(&mut c)
        .await
        .unwrap();
    assert_eq!(gone, 0);
    let child = children.sources[0].clone();
    (queue, inspector, child)
}

async fn internal_child_data_phase(
    f: &Fixture,
    queue: &mut QueueClient,
    child: InternalSourceV2,
) -> ChildFinalizingState {
    let dispatcher = f.dispatcher().await;
    assert!(matches!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Proven { .. }
    ));
    assert_eq!(dispatcher.reconcile().await.unwrap(), 1);
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &f.config())
        .await
        .unwrap();
    assert!(matches!(
        proposal.response().disposition,
        SdkDisposition::StepRun(_)
    ));
    assert!(matches!(
        dispatcher.continue_owned_sdk(proposal).await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let successor = confirmed_owner(dispatcher.claim_next().await.unwrap());
    let proposal = dispatcher
        .execute_owned_sdk(&successor, &f.config())
        .await
        .unwrap();
    assert!(matches!(
        proposal.response().disposition,
        SdkDisposition::RunComplete(_)
    ));
    drop(proposal);
    assert_eq!(f.sdk.post_count(), 2);
    // This source-reader component test drops the real proposal, closing its
    // coordinator. Subsequent native DATA progress is not service C authority.
    let row=sqlx::query("SELECT operation_payload,operation_sha256 FROM native_operation_intents WHERE run_id=? AND kind='mark_started' ORDER BY rowid DESC LIMIT 1").bind(ulid(&child.identity.run_id).as_slice()).fetch_one(&f.db.pool).await.unwrap();
    let mark = PreparedQueueOperation::from_bytes(
        &row.get::<Vec<u8>, _>("operation_payload"),
        &row.get::<String, _>("operation_sha256"),
    )
    .unwrap();
    let already = queue.apply(&mark, &mut Policy).await;
    assert!(matches!(already, QueueOutcome::Already(_)));
    let old_owner = mark.owner(&already).unwrap();
    assert_ne!(old_owner.state().cur, successor.state().cur);
    // Running replay uses a successor claim; the original MarkStarted receipt
    // proves history and cannot grant ownership of that new queue item.
    let row = sqlx::query("SELECT operation_payload,operation_sha256 FROM native_operation_intents WHERE run_id=? AND kind='claim' ORDER BY rowid DESC LIMIT 1")
        .bind(ulid(&child.identity.run_id).as_slice()).fetch_one(&f.db.pool).await.unwrap();
    let claim = PreparedQueueOperation::from_bytes(
        &row.get::<Vec<u8>, _>("operation_payload"),
        &row.get::<String, _>("operation_sha256"),
    )
    .unwrap();
    let already = queue.apply(&claim, &mut Policy).await;
    assert!(matches!(already, QueueOutcome::Already(_)));
    let native_owner = claim.owner(&already).unwrap();
    assert_eq!(native_owner.state(), successor.state());
    let row = sqlx::query(
        "SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE dedupe_key=?",
    )
    .bind(format!("schedule:{}", child.identity.run_id))
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    let witness = PreparedScheduleV1::from_bytes(
        row.get::<String, _>("prepared_payload").as_bytes(),
        row.get::<String, _>("prepared_sha256").as_str(),
    )
    .unwrap();
    let now = queue.server_time_ms().await.unwrap();
    let at: String =
        sqlx::query_scalar("SELECT strftime('%Y-%m-%dT%H:%M:%fZ',?/1000.0,'unixepoch')")
            .bind(now)
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
    let data_binding = TerminalBinding::from_data(
        mark.stored().envelope().source.clone(),
        witness.metadata()["id"].clone(),
    )
    .unwrap();
    let terminal = TerminalPayload::new(
        &data_binding,
        TerminalInputV1 {
            status: TerminalStatus::Completed,
            finished_at_ms: now,
            finished_at: at,
            output: TerminalOutputV1::Text("conditional recursive-source DATA".into()),
            error_json: None,
            pinned_ids: vec![],
            attempt: 0,
            group_id: None,
            history_result: None,
        },
    )
    .unwrap();
    assert!(terminal.payload().generated_events.is_empty());
    assert!(matches!(
        queue.prepare_terminal(&old_owner, &terminal).await,
        Err(PrepareError::Rejected(PreparationRejection::Stale))
    ));
    let t1 = queue
        .prepare_terminal(&native_owner, &terminal)
        .await
        .unwrap();
    let outcome = queue.apply(&t1, &mut Policy).await;
    let finalizing = t1.finalizing_owner(&outcome).unwrap();
    let QueueOutcome::Applied(result) = outcome else {
        panic!("actual recursive T1")
    };
    conditional_recursive_child_seal(&f.db, &child, &t1, &terminal, &result).await;
    let data = ValidatedSource::new(t1.stored().envelope().source.clone(), &witness).unwrap();
    ChildFinalizingState {
        child,
        t1,
        terminal,
        data,
        finalizing,
    }
}

async fn internal_child_finalizing_phase(
    store: &Store,
    db: &Database,
    app: AppState,
    queue: &mut QueueClient,
    inspector: &mut native_step_state::operation_inspect::OperationInspector,
    state: ChildFinalizingState,
) {
    use native_step_state::operation_inspect::OperationInspection;
    let ChildFinalizingState {
        child,
        t1,
        terminal,
        data,
        finalizing,
    } = state;
    wait_expiry(store, finalizing.state().exp).await;
    let candidate = queue
        .scan_finalizing(ScanMode::Expired)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(candidate.run_id(), child.identity.run_id);
    let scavenge = queue
        .prepare_finalizing_scavenge(&data, candidate)
        .await
        .unwrap();
    assert!(matches!(
        queue.apply(&scavenge, &mut Policy).await,
        QueueOutcome::Applied(_)
    ));
    let candidate = queue
        .scan_finalizing(ScanMode::Ready)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let claim = queue
        .prepare_finalizing_claim(&data, candidate)
        .await
        .unwrap();
    let outcome = queue.apply(&claim, &mut Policy).await;
    let finalizing = claim.finalizing_owner(&outcome).unwrap();
    let renew = queue.prepare_finalizing_renew(&finalizing).await.unwrap();
    let outcome = queue.apply(&renew, &mut Policy).await;
    let finalizing = renew.finalizing_owner(&outcome).unwrap();
    let binding = actual_sql_cleanup_binding(db, &terminal).await;
    let cleanup = queue.prepare_cleanup(&finalizing, &binding).await.unwrap();
    let outcome = queue.apply(&cleanup, &mut Policy).await;
    assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
    assert!(matches!(
        inspector.inspect_operation(t1.stored()).await.unwrap(),
        OperationInspection::Proven(_)
    ));
    let response = app
        .router()
        .oneshot(
            Request::get(format!("/native/v1/runs/{}", child.identity.run_id))
                .header("authorization", "Bearer signkey-test-control")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1048576).await.unwrap()).unwrap();
    assert_eq!(body["status"], "completed");
    assert_eq!(body["finalization_reconciled"], false);
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(events, 3, "recursive completion emits no events");
    app.close().await;
}

#[tokio::test]
async fn parent_history_after_cleanup_and_internal_child_finalizing_readers_use_actual_native_results()
 {
    let f = Box::pin(Fixture::start("internal-source")).await;
    let (mut queue, mut inspector, child) = Box::pin(parent_cleanup_phase(&f)).await;
    let state = Box::pin(internal_child_data_phase(&f, &mut queue, child)).await;
    // Stop the bounded SDK fixture before waiting for a genuine native expiry;
    // no additional HTTP or completion proposal is consumed by this test.
    drop(f.sdk);
    Box::pin(internal_child_finalizing_phase(
        &f.store,
        &f.db,
        f.app,
        &mut queue,
        &mut inspector,
        state,
    ))
    .await;
}

#[tokio::test]
async fn sealed_event_rows_must_match_authenticated_parent_and_generated_delivery() {
    let mut violations = Vec::new();
    for change in [
        "sql_parent_event_data",
        "sql_parent_event_id",
        "sql_parent_event_name",
        "sql_parent_event_user",
        "sql_parent_event_version",
        "sql_parent_event_time",
        "sql_parent_event_account",
        "sql_parent_event_workspace",
        "sql_parent_event_source",
        "sql_parent_event_source_id",
        "sql_parent_run_function",
        "sql_parent_run_version",
        "sql_parent_run_workspace",
        "sql_event_name",
        "sql_event_version",
        "sql_event_time",
        "sql_event_account",
        "sql_event_workspace",
        "sql_event_source",
        "sql_event_source_id",
        "sql_time_equivalent",
    ] {
        let f = Fixture::start("internal-source").await;
        eprintln!("semantic binding case={change}");
        let children = sealed_children_with(&f, change).await;
        let child = &children.sources[0];
        let sealed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_anchors WHERE sealed=1 AND legacy_unknown=0",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(sealed, 1, "{change}: physical seal precedes the reader");
        let invalid: i64=sqlx::query_scalar("SELECT (SELECT count(*) FROM native_terminal_invalid_associations)+(SELECT count(*) FROM native_terminal_invalid_snapshots)").fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(
            invalid, 0,
            "{change}: actual sealed snapshots reach semantic reader validation"
        );
        let response = f
            .app
            .router()
            .oneshot(
                Request::get(format!("/native/v1/runs/{}", child.identity.run_id))
                    .header("authorization", "Bearer signkey-test-control")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let dispatcher = f.dispatcher().await;
        let dispatched = dispatcher.dispatch_next().await;
        let mut native = f.store.connection().await;
        let native_keys: i64 = redis::cmd("EXISTS")
            .arg(format!(
                "{{estate:{0}}}:native:run:{0}",
                child.identity.run_id
            ))
            .arg(format!(
                "{{estate:{0}}}:metadata:{0}",
                child.identity.run_id
            ))
            .query_async(&mut native)
            .await
            .unwrap();
        let prepared: i64 = sqlx::query_scalar("SELECT prepared_payload IS NOT NULL OR prepared_sha256 IS NOT NULL FROM native_outbox WHERE dedupe_key=?")
            .bind(format!("schedule:{}",child.identity.run_id)).fetch_one(&f.db.pool).await.unwrap();

        if change == "sql_time_equivalent" {
            assert_eq!(status, StatusCode::OK, "equivalent SQL time representation");
            assert_eq!(native_keys, 2);
            assert_eq!(prepared, 1);
            assert!(
                matches!(dispatched, Ok(DispatchResult::Proven { .. })),
                "{dispatched:?}"
            );
        } else if status != StatusCode::SERVICE_UNAVAILABLE
            || dispatched.is_ok()
            || native_keys != 0
            || prepared != 0
        {
            violations.push((
                change,
                status.as_u16(),
                format!("{dispatched:?}; native_keys={native_keys}; prepared={prepared}"),
            ));
        }
        assert_eq!(f.sdk.post_count(), 0, "{change}: no SDK invocation");
        f.app.close().await;
    }
    assert!(
        violations.is_empty(),
        "sealed SQL event rows must match authenticated native source before reader admission: {violations:?}"
    );
}

// Conditional SQL/native component history only. This extends the existing DATA
// fixture to actual cleanup history; genuine service T2/T4 authority is owned by
// terminal_completion's actual SDK tests. All native results/proofs are real.
async fn actual_component_cleanup(
    f: &Fixture,
    queue: &mut QueueClient,
    cleanup: &PreparedQueueOperation,
) -> QueueOutcome {
    use native_step_state::finalizing::TerminalReceiptBinding;
    use native_step_state::operation_inspect::{OperationInspection, OperationInspector};
    let op = cleanup.stored();
    let e = op.envelope();
    let SourceAuthority::Schedule { outbox_id } = e.source.authority else {
        panic!("schedule fixture");
    };
    let mutation: Value = serde_json::from_str(&e.semantic.mutation).unwrap();
    let binding = TerminalReceiptBinding::from_bytes(
        mutation["cleanup"]["binding"].as_str().unwrap().as_bytes(),
        mutation["cleanup"]["sha256"].as_str().unwrap(),
    )
    .unwrap();
    let mut c = f.db.pool.acquire().await.unwrap();
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let inserted=sqlx::query("INSERT INTO native_operation_intents(operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES(?,'finalize_cleanup',?,'schedule',?,?,?,?,?,?)").bind(&e.operation_id).bind(e.source.run_id.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&e.source.schedule_sha256).bind(op.as_bytes()).bind(op.sha256()).bind(e.send_deadline_ms).execute(&mut *tx).await.unwrap();
    assert_eq!(inserted.rows_affected(), 1);
    tx.commit().await.unwrap();
    drop(c);
    let originals = inngest_service::operation_store::pending_operations(&f.db.pool)
        .await
        .unwrap();
    assert_eq!(originals.len(), 1);
    let original = &originals[0];
    assert_eq!(original.operation(), op);
    assert_eq!(original.revision(), 0);
    let outcome = queue.apply(cleanup, &mut Policy).await;
    let mut inspector = OperationInspector::connect(&f.store.config).await.unwrap();
    let OperationInspection::Proven(proof) = inspector
        .inspect_operation(original.operation())
        .await
        .unwrap()
    else {
        panic!("actual cleanup proof required");
    };
    assert_eq!(proof.operation(), original.operation());
    assert_eq!(
        proof.result().cleanup.as_ref().unwrap().binding_sha256,
        binding.digest()
    );
    let mut c = f.db.pool.acquire().await.unwrap();
    let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let row=sqlx::query("SELECT payload,match_evidence FROM native_finalizations WHERE rowid=? AND run_id=? AND reconciled_at IS NULL").bind(binding.data().receipt_rowid).bind(e.source.run_id.as_slice()).fetch_one(&mut *tx).await.unwrap();
    let payload: String = row.get("payload");
    let evidence: String = row.get("match_evidence");
    assert_eq!(sha(payload.as_bytes()), binding.data().terminal_sha256);
    assert_eq!(sha(evidence.as_bytes()), binding.data().evidence_sha256);
    let updated=sqlx::query("UPDATE native_operation_intents SET state='proven',revision=1,evidence=? WHERE operation_id=? AND operation_payload=? AND operation_sha256=? AND state='pending' AND revision=0 AND evidence IS NULL").bind(serde_json::to_vec(proof.result()).unwrap()).bind(&e.operation_id).bind(op.as_bytes()).bind(op.sha256()).execute(&mut *tx).await.unwrap();
    assert_eq!(updated.rows_affected(), 1);
    let marked=sqlx::query("UPDATE native_finalizations SET reconciled_at=strftime('%Y-%m-%dT%H:%M:%fZ',?/1000.0,'unixepoch') WHERE rowid=? AND run_id=? AND payload=? AND match_evidence=? AND reconciled_at IS NULL").bind(proof.observed_at_ms()).bind(binding.data().receipt_rowid).bind(e.source.run_id.as_slice()).bind(payload).bind(evidence).execute(&mut *tx).await.unwrap();
    assert_eq!(marked.rows_affected(), 1);
    tx.commit().await.unwrap();
    outcome
}
