use super::*;
// Authoring gate: C must certify actual parent event NULL provenance before its
// physical seal; native5 alone merely certifies SQL snapshot correspondence.
// The ordinary retained-source validator intentionally does not inspect these
// omitted SQL metadata columns. A real T1 is applied before the SQL mutation.
#[tokio::test]
async fn actual_t1_cannot_certify_contradictory_parent_event_sql_metadata() {
    let f = Fixture::start("internal-source").await;
    let proxy = Proxy::start(f.store.config.address, "t_terminal_after_apply");
    let d = f.db.dispatcher(&proxy.config(&f.store)).await;
    let proposal = completion(&f, &d).await;
    let writer = d.clone();
    let task = tokio::spawn(async move { writer.complete_owned_sdk(proposal).await });
    proxy.wait_reached().await;
    let end = tokio::time::Instant::now() + Duration::from_millis(500);
    while !proxy.after_prepare_time.load(Ordering::SeqCst) {
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    sqlx::query("UPDATE events SET account_id='11111111-1111-4111-a111-111111111111'")
        .execute(&f.db.pool)
        .await
        .unwrap();
    proxy.release.store(true, Ordering::SeqCst);
    assert!(
        task.await.unwrap().is_err(),
        "actual SQL provenance mismatch must block first T2"
    );
    assert_eq!(count(&f, "native_finalizations").await, 0);
    assert_eq!(count(&f, "function_finishes").await, 0);
    let (state, rev): (String, i64) = sqlx::query_as(
        "SELECT state,revision FROM native_operation_intents WHERE kind='terminal_intent'",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!((state, rev), ("pending".into(), 0));
    // Adjacent valid source: repairing only the unsealed SQL mismatch lets the
    // same independently inspected T1 commit; it never redraws terminal IDs/time.
    sqlx::query("UPDATE events SET account_id=NULL")
        .execute(&f.db.pool)
        .await
        .unwrap();
    let cold = f.dispatcher().await;
    assert!(matches!(
        cold.recover_terminal().await.unwrap(),
        TerminalDispatchResult::Reconciled { .. }
    ));
}
// Authoring gate: an invalid lifecycle registration must durably skip without
// poisoning parent finalization, while raw config hash/identity are retained.
#[tokio::test]
async fn first_t2_certifies_raw_registry_inventory_and_skips_unsupported_handlers() {
    for raw in [
        "{invalid",
        "{\"fv\":1,\"triggers\":[{\"event\":\"inngest/function.finished\",\"expression\":\"true\"}]}",
    ] {
        let f = Fixture::start("internal-source").await;
        let descriptor = f.sdk.descriptor();
        let slug = descriptor["functions"][1]["id"].as_str().unwrap();
        sqlx::query("UPDATE functions SET config=? WHERE slug=?")
            .bind(raw)
            .bind(slug)
            .execute(&f.db.pool)
            .await
            .unwrap();
        let d = f.dispatcher().await;
        let proposal = completion(&f, &d).await;
        assert!(matches!(
            d.complete_owned_sdk(proposal).await.unwrap(),
            TerminalDispatchResult::Reconciled { .. }
        ));
        let bytes: String = sqlx::query_scalar("SELECT match_evidence FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        let evidence: Value = serde_json::from_str(&bytes).unwrap();
        let configsha = format!("{:x}", Sha256::digest(raw.as_bytes()));
        let decisions = evidence["matches"].as_array().unwrap();
        assert_eq!(
            decisions.len(),
            2,
            "every inspected pair, including no-match, retained"
        );
        let handler = decisions
            .iter()
            .find(|m| m["configuration_sha256"] == configsha)
            .unwrap();
        assert_eq!(handler["disposition"]["kind"], "skipped");
        assert!(handler["app_id"].is_string());
        assert_eq!(
            handler["matching_trigger_indices"],
            if raw == "{invalid" {
                json!([])
            } else {
                json!([0])
            }
        );
        let children: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox WHERE json_extract(payload,'$.v')=2",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(children, 0);
        assert_eq!(count(&f, "function_finishes").await, 1);
    }
}
// Authoring gate: the sole first-T2 writer creates historical child associations.
// Real A can later skip a child; retained evidence must continue to verify that
// history rather than deleting/replacing the original association snapshot.
#[tokio::test]
async fn genuine_c_child_a_seen_skip_preserves_historical_terminal_evidence() {
    // Existing Go dequeue pointer DATA: whole and fractional seconds. This is
    // not a clock/owner/receipt; genuine SDK C still supplies every capability.
    // The fractional case makes the observed cross-second Go path deterministic.
    for fractional_pointer in [false, true] {
        let f = Fixture::start("internal-source").await;
        let d = f.dispatcher().await;
        let proposal = completion(&f, &d).await;
        assert!(matches!(
            d.complete_owned_sdk(proposal).await.unwrap(),
            TerminalDispatchResult::Reconciled { .. }
        ));
        let before: String = sqlx::query_scalar("SELECT match_evidence FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        let evidence: Value = serde_json::from_str(&before).unwrap();
        let selected = evidence["matches"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["disposition"]["kind"] == "scheduled")
            .unwrap();
        let raw = selected["disposition"]["source_payload"].as_str().unwrap();
        let source = native_step_state::terminal::InternalSourceV2::from_bytes(
            raw.as_bytes(),
            &format!("{:x}", Sha256::digest(raw.as_bytes())),
        )
        .unwrap();
        let mut clock = native_step_state::schedule::ScheduleClient::connect(&f.store.config)
            .await
            .unwrap();
        let seed_prepared_at_ms = clock.server_time_ms().await.unwrap();
        let prepared =
            inngest_service::internal_child::prepare_internal_child(&source, seed_prepared_at_ms)
                .unwrap();
        let mut c = f.store.connection().await;
        let pointer =
            (f.source.scheduled_at_ms / 1000) as f64 + if fractional_pointer { 0.5 } else { 0.0 };
        // Go queue/dequeue.lua:93-98 updates these three retained pointer indexes
        // with earliest_ready_ms / 1000, without rounding. Seed only that DATA.
        for (key, member) in [
            (
                "{queue}:partition:sorted".to_owned(),
                f.source.identity.function_id.as_str(),
            ),
            (
                format!(
                    "{{queue}}:accounts:{}:partition:sorted",
                    f.source.identity.account_id
                ),
                f.source.identity.function_id.as_str(),
            ),
            (
                "{queue}:accounts:sorted".to_owned(),
                f.source.identity.account_id.as_str(),
            ),
        ] {
            let _: () = redis::cmd("ZADD")
                .arg(key)
                .arg(pointer)
                .arg(member)
                .query_async(&mut c)
                .await
                .unwrap();
        }
        let _: () = redis::cmd("SET")
            .arg(format!(
                "{{queue}}:queue:seen:{}",
                prepared.witness().item_id()
            ))
            .arg("seen")
            .query_async(&mut c)
            .await
            .unwrap();
        let dispatch_started = std::time::Instant::now();
        let dispatched = d.dispatch_next().await;
        let elapsed_ms = dispatch_started.elapsed().as_millis();
        let proven = matches!(dispatched, Ok(DispatchResult::Proven { .. }));
        let mut diagnostic = Value::Null;
        if !proven || std::env::var_os("M2_SKIP_DIAGNOSTICS_DIR").is_some() {
            eprintln!("C_SKIPPED_SINGLE_DISPATCH_RESULT {dispatched:?}; elapsed_ms={elapsed_ms}");
            diagnostic = match tokio::time::timeout(
                Duration::from_secs(2),
                skipped_child_observation(&f, &source, prepared.witness()),
            )
            .await
            {
                Ok(v) => v,
                Err(_) => json!({"diagnostic_timeout":true}),
            };
            let record = json!({"case":"genuine_seen_skip","dispatch":format!("{dispatched:?}"),"elapsed_ms":elapsed_ms,"seed_prepared_at_ms":seed_prepared_at_ms,"observation":diagnostic});
            eprintln!("C_SKIPPED_DIAGNOSTIC {record}");
            if let Some(dir) = std::env::var_os("M2_SKIP_DIAGNOSTICS_DIR") {
                let dir = PathBuf::from(dir);
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(
                    dir.join(format!(
                        "{}-{}.json",
                        std::process::id(),
                        source.identity.run_id
                    )),
                    record.to_string(),
                )
                .unwrap();
            }
        }
        assert!(
            proven,
            "expected single child dispatch Proven; got {dispatched:?}; elapsed_ms={elapsed_ms}; seed_prepared_at_ms={seed_prepared_at_ms}; observation={diagnostic}"
        );
        assert_eq!(d.reconcile().await.unwrap(), 1);
        let run_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE run_id=?")
                .bind(ulid(&source.identity.run_id).as_slice())
                .fetch_one(&f.db.pool)
                .await
                .unwrap();
        assert_eq!(run_count, 0);
        let skipped: i64 = sqlx::query_scalar("SELECT count(*) FROM native_terminal_skipped")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        assert_eq!(skipped, 1);
        let after: String = sqlx::query_scalar("SELECT match_evidence FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        assert_eq!(after, before);
        let cold = f.dispatcher().await;
        assert!(cold.admit_execution().await.unwrap().is_some());
        assert_eq!(f.sdk.post_count(), 2);
    }
}
// Authoring gate: consistent legacy receipts and fresh unsealed anchors need a
// global execution fence even when validate_storage accepts opaque legacy DATA.
// This is explicitly SQL/native admission DATA, not SDK failure authority.
#[tokio::test]
async fn legacy_and_fresh_unsealed_receipts_block_unrelated_mutations_at_admission() {
    for mode in ["clean", "legacy", "unsealed"] {
        let store = Store::start().await;
        let dir = tempfile::tempdir().unwrap();
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(dir.path().join("legacy.sqlite"))
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        for source in [
            include_str!("../../migrations/000001_baseline.sql"),
            include_str!("../../migrations/000002_functions_primary_key.sql"),
            include_str!("../../migrations/000003_functions_unique_active_slug.sql"),
            include_str!("../../migrations/000004_apps_unique_active_name.sql"),
            include_str!("../../migrations/000005_spans_is_deferred.sql"),
        ] {
            let up = source.split("-- +goose Down").next().unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(up))
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "CREATE TABLE goose_db_version (id INTEGER PRIMARY KEY AUTOINCREMENT, version_id INTEGER NOT NULL, is_applied INTEGER NOT NULL, tstamp TIMESTAMP DEFAULT (datetime('now')));\
             INSERT INTO goose_db_version(version_id,is_applied) VALUES(0,1),(1,1),(2,1),(3,1),(4,1),(5,1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        for source in [
            include_str!("../../native_migrations/000001_event_outbox.sql"),
            include_str!("../../native_migrations/000002_function_event_dedupe.sql"),
            include_str!("../../native_migrations/000003_recovery_contract.sql"),
            include_str!("../../native_migrations/000004_operation_intents.sql"),
        ] {
            sqlx::raw_sql(source).execute(&pool).await.unwrap();
        }
        sqlx::raw_sql(
            "CREATE TABLE native_schema_version (version INTEGER PRIMARY KEY NOT NULL, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);\
             INSERT INTO native_schema_version(version) VALUES(1),(2),(3),(4)",
        )
        .execute(&pool)
        .await
        .unwrap();
        if mode == "legacy" {
            sqlx::query("INSERT INTO native_finalizations(run_id,payload,reconciled_at) VALUES(?, '{}', '2026-10-28 00:00:00')")
                .bind([1u8; 16].as_slice())
                .execute(&pool)
                .await
                .unwrap();
        }
        for (version, source) in [
            include_str!("../../native_migrations/000005_terminal_retention.sql"),
            include_str!("../../native_migrations/000006_runtime_accounting.sql"),
            include_str!("../../native_migrations/000007_pauses.sql"),
            include_str!("../../native_migrations/000008_invoke_pauses.sql"),
            include_str!("../../native_migrations/000009_cancellations.sql"),
            include_str!("../../native_migrations/000010_gcra.sql"),
            include_str!("../../native_migrations/000011_cron.sql"),
            include_str!("../../native_migrations/000012_signal_pauses.sql"),
            include_str!("../../native_migrations/000013_run_timeouts.sql"),
            include_str!("../../native_migrations/000014_singletons.sql"),
            include_str!("../../native_migrations/000015_debounces.sql"),
            include_str!("../../native_migrations/000016_batches.sql"),
            include_str!("../../native_migrations/000017_large_state_operations.sql"),
            include_str!("../../native_migrations/000018_direct_run_owners.sql"),
            include_str!("../../native_migrations/000019_direct_resume_receipts.sql"),
            include_str!("../../native_migrations/000020_service_session_ownership.sql"),
            include_str!("../../native_migrations/000021_pristine_legacy_owner_cleanup.sql"),
            include_str!("../../native_migrations/000022_direct_trace_receipts.sql"),
            include_str!("../../native_migrations/000023_native_outbox_lookup_indexes.sql"),
            include_str!("../../native_migrations/000024_history_store_idempotency.sql"),
            include_str!("../../native_migrations/000025_terminal_payload_history_binding.sql"),
        ]
        .into_iter()
        .enumerate()
        {
            let version = i64::try_from(version + 5).unwrap();
            sqlx::raw_sql(source).execute(&pool).await.unwrap();
            sqlx::query("INSERT INTO native_schema_version(version) VALUES(?)")
                .bind(version)
                .execute(&pool)
                .await
                .unwrap();
            if version == 5 && mode == "unsealed" {
                sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?, '{}')")
                    .bind([1u8; 16].as_slice())
                    .execute(&pool)
                    .await
                    .unwrap();
            }
        }
        let d = EffectDispatcher::connect(pool.clone(), &store.config)
            .await
            .unwrap();
        if mode == "clean" {
            assert!(d.admit_execution().await.unwrap().is_some());
            assert!(matches!(
                d.claim_next().await.unwrap(),
                OperationDispatchResult::Idle
            ));
        } else {
            assert!(
                d.admit_execution().await.is_err(),
                "{mode}: execution gate must block without any matching run lookup"
            );
            assert!(d.dispatch_next().await.is_err());
            assert!(d.claim_next().await.is_err());
        }
        pool.close().await;
    }
}

// Authoring gate: actual Pending0 CAS loss cannot adopt external Proven history
// without a matching T2. The globally visible orphan must block unrelated A/B.
#[tokio::test]
async fn actual_t1_snapshot_cas_loss_never_hides_native_finalizing_history() {
    let f = Fixture::start("internal-source").await;
    let proxy = Proxy::start(f.store.config.address, "t_terminal_after_apply");
    let d = f.db.dispatcher(&proxy.config(&f.store)).await;
    let proposal = completion(&f, &d).await;
    let writer = d.clone();
    let task = tokio::spawn(async move { writer.complete_owned_sdk(proposal).await });
    proxy.wait_reached().await;
    let end = tokio::time::Instant::now() + Duration::from_millis(500);
    while !proxy.after_prepare_time.load(Ordering::SeqCst) {
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    sqlx::query("UPDATE native_operation_intents SET state='proven',revision=1,evidence=X'01' WHERE kind='terminal_intent'").execute(&f.db.pool).await.unwrap();
    proxy.release.store(true, Ordering::SeqCst);
    assert!(
        task.await.unwrap().is_err(),
        "actual original snapshot CAS must reject externally advanced T1"
    );
    assert_eq!(count(&f, "native_finalizations").await, 0);
    let cold = f.dispatcher().await;
    assert!(
        cold.admit_execution().await.is_err(),
        "Proven T1 without atomic T2 must remain globally fenced"
    );
    assert!(cold.dispatch_next().await.is_err());
    assert!(cold.claim_next().await.is_err());
}

// Authoring gate: first T2 must consume the real all-reader DATA preflight
// before a reservation or child can commit; the DATA gate's own capacity tests
// do not prove the writer calls it. Oversize handlers durably skip, parent wins.
#[tokio::test]
async fn first_t2_consumes_internal_child_profile_before_committing_child() {
    let f = Fixture::start("internal-source").await;
    let descriptor = f.sdk.descriptor();
    let slug = descriptor["functions"][1]["id"].as_str().unwrap();
    let raw: String = sqlx::query_scalar("SELECT config FROM functions WHERE slug=?")
        .bind(slug)
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    let mut config: Value = serde_json::from_str(&raw).unwrap();
    config["name"] = json!("x".repeat(1024 * 1024 + 1));
    sqlx::query("UPDATE functions SET config=? WHERE slug=?")
        .bind(config.to_string())
        .bind(slug)
        .execute(&f.db.pool)
        .await
        .unwrap();
    let d = f.dispatcher().await;
    let proposal = completion(&f, &d).await;
    assert!(matches!(
        d.complete_owned_sdk(proposal).await.unwrap(),
        TerminalDispatchResult::Reconciled { .. }
    ));
    let text: String = sqlx::query_scalar("SELECT match_evidence FROM native_finalizations")
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    let evidence: Value = serde_json::from_str(&text).unwrap();
    let handler = evidence["matches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["matching_trigger_indices"] == json!([0]))
        .unwrap();
    assert_eq!(handler["disposition"]["kind"], "skipped");
    assert!(matches!(
        handler["disposition"]["reason"].as_str(),
        Some("source_oversize" | "unsupported_representation")
    ));
    let children: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_outbox WHERE json_extract(payload,'$.v')=2",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(children, 0);
    let reservations: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_function_event_dedupe WHERE function_id=?")
            .bind(handler["function_id"].as_str().unwrap())
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
    assert_eq!(reservations, 0);
}

// Authoring gate: DATA preflight reserves the largest representable future
// outbox locator; the actual SQL allocator must also fit that native wire.
// This actual-SQL writer check is not reached by pure envelope-bound tests.
#[tokio::test]
async fn actual_child_outbox_locator_must_fit_native_exact_integer_profile() {
    let f = Fixture::start("internal-source").await;
    let d = f.dispatcher().await;
    let proposal = completion(&f, &d).await;
    sqlx::query("UPDATE sqlite_sequence SET seq=9007199254740991 WHERE name='native_outbox'")
        .execute(&f.db.pool)
        .await
        .unwrap();
    assert!(
        d.complete_owned_sdk(proposal).await.is_err(),
        "unrepresentable actual outbox locator cannot commit a child"
    );
    assert_eq!(count(&f, "native_finalizations").await, 0);
    assert_eq!(count(&f, "function_finishes").await, 0);
    let state: String = sqlx::query_scalar(
        "SELECT state FROM native_operation_intents WHERE kind='terminal_intent'",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(state, "pending");
}

// Test-only observations after the single dispatch result. These reads cannot
// authorize effects, reconcile a receipt, retry dispatch, or alter fixture state.
pub(super) async fn skipped_child_observation(
    f: &Fixture,
    source: &native_step_state::terminal::InternalSourceV2,
    witness: &native_step_state::schedule::PreparedScheduleV1,
) -> Value {
    async fn rows(f: &Fixture, query: &'static str) -> Value {
        match sqlx::query_scalar::<_, String>(query)
            .fetch_all(&f.db.pool)
            .await
        {
            Ok(rows) => json!(
                rows.into_iter()
                    .map(|s| serde_json::from_str::<Value>(&s).unwrap())
                    .collect::<Vec<_>>()
            ),
            Err(e) => json!({"read_error":e.to_string()}),
        }
    }
    let outbox = rows(f,"SELECT json_object('id',id,'available_at',available_at,'attempts',attempts,'claim_until_ms',claim_until_ms,'claim_token',claim_token,'outcome',outcome,'completed_at',completed_at,'last_error',last_error,'had_unknown',had_unknown,'recovery_halt',recovery_halt,'prepared_sha256',prepared_sha256,'prepared_bytes',length(prepared_payload),'prepared_prefix_32768',substr(prepared_payload,1,32768),'source_run',json_extract(payload,'$.identity.runId'),'received_at_ms',json_extract(payload,'$.received_at_ms'),'scheduled_at_ms',json_extract(payload,'$.scheduled_at_ms'),'prepared_at_ms',json_extract(prepared_payload,'$.generated.prepared_at_ms')) FROM native_outbox ORDER BY id LIMIT 4").await;
    let terminal = rows(f,"SELECT json_object('rowid',f.rowid,'run',hex(f.run_id),'reconciled_at',f.reconciled_at,'legacy_unknown',a.legacy_unknown,'sealed',a.sealed,'payload_bytes',length(f.payload),'evidence_bytes',length(f.match_evidence),'finished_at_ms',json_extract(f.payload,'$.finished_at_ms')) FROM native_finalizations f LEFT JOIN native_terminal_anchors a ON a.run_id=f.run_id ORDER BY f.rowid LIMIT 4").await;
    let operations = rows(f,"SELECT json_object('kind',kind,'run',hex(run_id),'state',state,'revision',revision,'send_deadline_ms',send_deadline_ms,'operation_sha256',operation_sha256,'evidence_bytes',length(evidence),'recovery_halt',recovery_halt) FROM native_operation_intents ORDER BY rowid LIMIT 12").await;
    let registry = rows(f,"SELECT json_object('id',id,'app_id',app_id,'archived_at',archived_at,'fv',json_extract(CASE WHEN json_valid(config) THEN config ELSE '{}' END,'$.fv'),'config_bytes',length(config),'config_prefix',substr(config,1,1024)) FROM functions ORDER BY id LIMIT 4").await;
    let status = rows(f,"SELECT json_object('run',hex(run_id),'status',status,'blocked_reason',blocked_reason,'updated_at',updated_at) FROM native_run_status ORDER BY rowid LIMIT 4").await;
    let blocks = rows(f,"SELECT json_object('resource_key',resource_key,'reason',reason) FROM native_recovery_blocks ORDER BY resource_key LIMIT 4").await;
    let mut c = f.store.connection().await;
    let time: Result<Vec<i64>, _> = redis::cmd("TIME").query_async(&mut c).await;
    let mut keys = witness.keys().to_vec();
    keys.push(format!("{{queue}}:queue:seen:{}", witness.item_id()));
    let mut native = vec![];
    for key in keys {
        let kind: Result<String, _> = redis::cmd("TYPE").arg(&key).query_async(&mut c).await;
        let ttl: Result<i64, _> = redis::cmd("PTTL").arg(&key).query_async(&mut c).await;
        let value = match kind.as_deref() {
            Ok("string") => {
                let v: Result<String, _> = redis::cmd("GETRANGE")
                    .arg(&key)
                    .arg(0)
                    .arg(1023)
                    .query_async(&mut c)
                    .await;
                json!(format!("{v:?}"))
            }
            Ok("hash") => {
                let v: Result<Vec<Option<String>>, _> = redis::cmd("HMGET")
                    .arg(&key)
                    .arg(&[
                        "status", "rv", "schat", "sat", "id", "sid", "gen", "exp", "phase", "owner",
                    ])
                    .query_async(&mut c)
                    .await;
                json!(
                    v.map(|v| v
                        .into_iter()
                        .map(|s| s.map(|s| s.chars().take(1024).collect::<String>()))
                        .collect::<Vec<_>>())
                        .map_err(|e| e.to_string())
                )
            }
            Ok("list") => {
                let n: Result<i64, _> = redis::cmd("LLEN").arg(&key).query_async(&mut c).await;
                json!(format!("{n:?}"))
            }
            _ => Value::Null,
        };
        native.push(json!({"key":key,"type":format!("{kind:?}"),"ttl":format!("{ttl:?}"),"bounded_value":value}));
    }
    let item: Result<Option<String>, _> = redis::cmd("HGET")
        .arg("{queue}:queue:item")
        .arg(witness.item_id())
        .query_async(&mut c)
        .await;
    let mut queue_heads = vec![];
    for index in [2_usize, 3, 4, 6, 20, 21] {
        let key = &witness.queue_keys()[index];
        let v: Result<Vec<String>, _> = redis::cmd("ZRANGE")
            .arg(key)
            .arg(0)
            .arg(3)
            .arg("WITHSCORES")
            .query_async(&mut c)
            .await;
        queue_heads.push(json!({"key":key,"head_4":format!("{v:?}")}));
    }
    let partitions: Result<Vec<Option<String>>, _> = redis::cmd("HMGET")
        .arg(&witness.queue_keys()[1])
        .arg(&[&f.source.identity.function_id, &source.identity.function_id])
        .query_async(&mut c)
        .await;
    // Read-only localization on the ACTUAL current fixture and original SQL
    // witness/token/deadline. Cut before the first mutation and label refusals;
    // the result is diagnostic DATA and can never grant a permit/native proof.
    let original:Result<Option<(String,String,String,i64)>,_>=sqlx::query_as("SELECT prepared_payload,prepared_sha256,claim_token,claim_until_ms FROM native_outbox WHERE json_extract(payload,'$.identity.runId')=? AND prepared_payload IS NOT NULL AND length(prepared_payload)<=32768 ORDER BY id LIMIT 1").bind(&source.identity.run_id).fetch_optional(&f.db.pool).await;
    let readonly_check = if let Ok(Some((raw, sha, token, deadline))) = original {
        let w: Value = serde_json::from_str(&raw).unwrap();
        let prefix = native_step_state::schedule::SCHEDULE_LUA
            .split_once("-- First mutation.")
            .unwrap()
            .0;
        let mut validator = String::new();
        for (i, line) in prefix.lines().enumerate() {
            validator.push_str(&line.replace(
                "return preflight()",
                &format!(
                    "return {{'DIAGNOSTIC_PREFLIGHT','combined-line:{}'}}",
                    i + 1
                ),
            ));
            validator.push('\n');
        }
        validator.push_str("return {'DIAGNOSTIC_READONLY_VALIDATED','NO_AUTHORITY'}\n");
        let keys: Vec<&str> = w["keys"]
            .as_array()
            .unwrap()
            .iter()
            .chain(w["queue_keys"].as_array().unwrap())
            .map(|v| v.as_str().unwrap())
            .collect();
        let reply: Result<Vec<String>, _> = redis::cmd("EVAL_RO")
            .arg(&validator)
            .arg(keys.len())
            .arg(&keys)
            .arg(&raw)
            .arg(&sha)
            .arg(&token)
            .arg(deadline)
            .query_async(&mut c)
            .await;
        json!({"reply":format!("{reply:?}"),"validator_sha256":format!("{:x}",Sha256::digest(validator.as_bytes())),"original_sql_witness_sha256":sha,"original_deadline_ms":deadline,"read_only":true,"authority":false})
    } else {
        json!({"no_bounded_original_witness":true})
    };
    json!({"queue_heads":queue_heads,"partition_fields_parent_child":format!("{partitions:?}"),"readonly_localization":readonly_check,"child_run":source.identity.run_id,"child_function":source.identity.function_id,"source_received_at_ms":source.received_at_ms,"source_scheduled_at_ms":source.scheduled_at_ms,"seed_witness_sha256":witness.digest(),"server_time":format!("{time:?}"),"outbox":outbox,"terminal":terminal,"operations":operations,"registry":registry,"status":status,"blocks":blocks,"native":native,"queue_item":format!("{:?}",item.map(|s|s.map(|s|s.chars().take(2048).collect::<String>())))})
}
