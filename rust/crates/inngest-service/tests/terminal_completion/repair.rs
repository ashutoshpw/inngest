//! Owning regressions for independent P2 review; no production test seam.
//! Three cancellation windows and one contended reservation clock, distinct
//! from retained pre-T2 cancellation and process death qualification.
use super::*;
mod cancellation_and_clock {
    use super::*;
    use sqlx::Row;
    use std::ffi::{CStr, c_int, c_uint, c_void};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    unsafe extern "C" {
        fn sqlite3_trace_v2(
            db: *mut c_void,
            mask: c_uint,
            callback: Option<
                unsafe extern "C" fn(c_uint, *mut c_void, *mut c_void, *mut c_void) -> c_int,
            >,
            ctx: *mut c_void,
        ) -> c_int;
        fn sqlite3_sql(stmt: *mut c_void) -> *const std::ffi::c_char;
    }
    struct Watch {
        armed: AtomicBool,
        entered: AtomicBool,
        release: AtomicBool,
        receipt: AtomicBool,
        park: bool,
    }
    unsafe extern "C" fn trace(
        _: c_uint,
        ctx: *mut c_void,
        stmt: *mut c_void,
        _: *mut c_void,
    ) -> c_int {
        let w = unsafe { &*ctx.cast::<Watch>() };
        let sql = unsafe { CStr::from_ptr(sqlite3_sql(stmt)) }.to_string_lossy();
        if !w.armed.load(Ordering::SeqCst) {
            return 0;
        }
        if w.park {
            if sql.starts_with("INSERT INTO native_finalizations")
                || sql.starts_with("UPDATE native_finalizations SET reconciled_at")
            {
                w.receipt.store(true, Ordering::SeqCst);
            }
            if sql.trim() == "COMMIT" && w.receipt.load(Ordering::SeqCst) {
                w.entered.store(true, Ordering::SeqCst);
                while !w.release.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        } else if sql.trim() == "BEGIN IMMEDIATE" {
            w.entered.store(true, Ordering::SeqCst);
        }
        0
    }
    struct Watches {
        watch: Arc<Watch>,
        pool: sqlx::SqlitePool,
        refs: Vec<Arc<Watch>>,
    }
    impl std::ops::Deref for Watches {
        type Target = Watch;
        fn deref(&self) -> &Watch {
            &self.watch
        }
    }
    impl Drop for Watches {
        fn drop(&mut self) {
            self.watch.armed.store(false, Ordering::SeqCst);
            self.watch.release.store(true, Ordering::SeqCst);
            for context in self.refs.drain(..) {
                std::mem::forget(context);
            }
        }
    }
    impl Watches {
        async fn finish(mut self) {
            self.watch.armed.store(false, Ordering::SeqCst);
            self.watch.release.store(true, Ordering::SeqCst);
            let mut cs = Vec::new();
            for _ in 0..3 {
                cs.push(self.pool.acquire().await.unwrap());
            }
            for c in &mut cs {
                let mut h = c.lock_handle().await.unwrap();
                assert_eq!(
                    unsafe {
                        sqlite3_trace_v2(
                            h.as_raw_handle().as_ptr().cast(),
                            0,
                            None,
                            std::ptr::null_mut(),
                        )
                    },
                    0
                );
            }
            self.refs.clear();
        }
    }
    async fn watches(f: &Fixture, park: bool) -> Watches {
        let w = Arc::new(Watch {
            armed: AtomicBool::new(false),
            entered: AtomicBool::new(false),
            release: AtomicBool::new(false),
            receipt: AtomicBool::new(false),
            park,
        });
        let mut cs = Vec::new();
        for _ in 0..3 {
            cs.push(f.db.pool.acquire().await.unwrap());
        }
        let mut refs = Vec::new();
        for c in &mut cs {
            let mut h = c.lock_handle().await.unwrap();
            let context = w.clone();
            let p = Arc::as_ptr(&context);
            refs.push(context);
            assert_eq!(
                unsafe {
                    sqlite3_trace_v2(
                        h.as_raw_handle().as_ptr().cast(),
                        if park { 2 } else { 1 },
                        Some(trace),
                        p.cast_mut().cast(),
                    )
                },
                0
            );
        }
        drop(cs);
        Watches {
            watch: w,
            pool: f.db.pool.clone(),
            refs,
        }
    }
    async fn wait(b: &AtomicBool) {
        let end = tokio::time::Instant::now() + Duration::from_secs(4);
        while !b.load(Ordering::SeqCst) {
            assert!(tokio::time::Instant::now() < end);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    #[tokio::test]
    async fn cancelled_admission_c_recovery_must_close_same_controller() {
        let f = Fixture::start("internal-source").await;
        let d = f.dispatcher().await;
        let p = completion(&f, &d).await;
        sqlx::query("CREATE TRIGGER reviewer_ignore BEFORE INSERT ON function_finishes BEGIN SELECT RAISE(IGNORE); END").execute(&f.db.pool).await.unwrap();
        assert!(d.complete_owned_sdk(p).await.is_err());
        sqlx::query("DROP TRIGGER reviewer_ignore")
            .execute(&f.db.pool)
            .await
            .unwrap();
        let cold = f.dispatcher().await;
        let w = watches(&f, true).await;
        w.armed.store(true, Ordering::SeqCst);
        let clone = cold.clone();
        let task = tokio::spawn(async move { clone.admit_execution().await });
        wait(&w.entered).await;
        assert!(!task.is_finished());
        task.abort();
        assert!(matches!(task.await, Err(e) if e.is_cancelled()));
        w.release.store(true, Ordering::SeqCst);
        w.armed.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(30)).await;
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_finalizations WHERE match_evidence IS NOT NULL",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(count, 1, "actual T2 committed before cancelled ACK");
        let out = cold.admit_execution().await;
        println!(
            "reviewer observed admission after cancellation: {:?}",
            out.as_ref().map(|v| v.is_some())
        );
        assert!(
            out.is_err(),
            "cancellation of C recovery SQL must close same controller before mutex release"
        );
        assert!(cold.dispatch_next().await.is_err());
        w.finish().await;
        let restarted = f.dispatcher().await;
        assert!(matches!(
            restarted.recover_terminal().await.unwrap(),
            TerminalDispatchResult::Reconciled { .. }
        ));
        assert!(restarted.admit_execution().await.unwrap().is_some());
    }
    #[tokio::test]
    async fn first_t2_reservation_expiry_must_use_transaction_time() {
        let f = Fixture::start("internal-source").await;
        let proxy = Proxy::start(f.store.config.address, "t_terminal_after_apply");
        let d = f.db.dispatcher(&proxy.config(&f.store)).await;
        let p = completion(&f, &d).await;
        let writer = d.clone();
        let task = tokio::spawn(async move { writer.complete_owned_sdk(p).await });
        proxy.wait_reached().await;
        wait(&proxy.after_prepare_time).await;
        let raw: Vec<u8> = sqlx::query_scalar(
            "SELECT operation_payload FROM native_operation_intents WHERE kind='terminal_intent'",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        let op: Value = serde_json::from_slice(&raw).unwrap();
        let mutnode = &op["semantic"]["mutation"];
        let mutvalue: Value = serde_json::from_str(mutnode.as_str().unwrap()).unwrap();
        let terminal: Value =
            serde_json::from_str(mutvalue["terminal"]["payload"].as_str().unwrap()).unwrap();
        let event = terminal["generated_events"][0]["external_id"]
            .as_str()
            .unwrap();
        let row = sqlx::query("SELECT id FROM functions WHERE slug=?")
            .bind(f.sdk.descriptor()["functions"][1]["id"].as_str().unwrap())
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        let function: String = row.get("id");
        let w = watches(&f, false).await;
        let mut clock = native_step_state::schedule::ScheduleClient::connect(&f.store.config)
            .await
            .unwrap();
        let now = clock.server_time_ms().await.unwrap();
        sqlx::query("INSERT INTO native_function_event_dedupe(account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms) VALUES(?,?,?,?,?,?,?)").bind(&f.source.identity.account_id).bind(&f.source.identity.env_id).bind(&function).bind(event).bind(ulid(&f.source.identity.run_id).as_slice()).bind(now+80-86400000).bind(now+80).execute(&f.db.pool).await.unwrap();
        let mut lock = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&f.db.path)
                .busy_timeout(Duration::from_millis(200)),
        )
        .await
        .unwrap();
        let tx = lock.begin_with("BEGIN IMMEDIATE").await.unwrap();
        w.armed.store(true, Ordering::SeqCst);
        proxy.release.store(true, Ordering::SeqCst);
        wait(&w.entered).await;
        tokio::time::sleep(Duration::from_millis(130)).await;
        tx.commit().await.unwrap();
        w.armed.store(false, Ordering::SeqCst);
        let at = clock.server_time_ms().await.unwrap();
        assert!(at > now + 80);
        let result = task.await.unwrap();
        println!(
            "reviewer completion: {result:?}, reservation expired {} ms at post-release sample",
            at - now - 80
        );
        assert!(result.is_ok());
        let raw: String = sqlx::query_scalar("SELECT match_evidence FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        let e: Value = serde_json::from_str(&raw).unwrap();
        let m = e["matches"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["function_id"] == function)
            .unwrap();
        assert_eq!(
            m["disposition"]["kind"], "scheduled",
            "reservation expired before BEGIN IMMEDIATE was acquired must not suppress this child"
        );
        let reservation = &m["disposition"]["reservation"];
        assert!(reservation["created_at_ms"].as_i64().unwrap() > now + 80);
        assert_eq!(
            reservation["expires_at_ms"].as_i64().unwrap()
                - reservation["created_at_ms"].as_i64().unwrap(),
            86400000
        );
        let source: Value =
            serde_json::from_str(m["disposition"]["source_payload"].as_str().unwrap()).unwrap();
        assert_eq!(source["received_at_ms"], reservation["created_at_ms"]);
        let retained: String = sqlx::query_scalar("SELECT payload FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        assert_eq!(
            retained,
            mutvalue["terminal"]["payload"].as_str().unwrap(),
            "T1-pinned finish/output/IDs stay exact despite lock wait"
        );
        w.finish().await;
    }
    #[tokio::test]
    async fn cancelled_admission_t4_recovery_must_close_same_controller() {
        let f = Fixture::start("internal-source").await;
        let proxy = Proxy::start(f.store.config.address, "t_cleanup_after_apply");
        let d = f.db.dispatcher(&proxy.config(&f.store)).await;
        let p = completion(&f, &d).await;
        let writer = d.clone();
        let task = tokio::spawn(async move { writer.complete_owned_sdk(p).await });
        proxy.wait_reached().await;
        wait(&proxy.after_prepare_time).await;
        task.abort();
        assert!(matches!(task.await,Err(e)if e.is_cancelled()));
        proxy.release.store(true, Ordering::SeqCst);
        let pending:i64=sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='finalize_cleanup' AND state='pending'").fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(pending, 1);
        let cold = f.dispatcher().await;
        let w = watches(&f, true).await;
        w.armed.store(true, Ordering::SeqCst);
        let clone = cold.clone();
        let task = tokio::spawn(async move { clone.admit_execution().await });
        wait(&w.entered).await;
        assert!(!task.is_finished());
        task.abort();
        assert!(matches!(task.await,Err(e)if e.is_cancelled()));
        w.release.store(true, Ordering::SeqCst);
        w.armed.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(30)).await;
        let n: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_finalizations WHERE reconciled_at IS NOT NULL",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(n, 1, "actual T4 committed before cancellation ACK");
        let out = cold.admit_execution().await;
        println!(
            "reviewer same controller after cancelled T4 ACK: {:?}",
            out.as_ref().map(|v| v.is_some())
        );
        let effect = cold.dispatch_next().await;
        println!("reviewer actual A dispatch after cancelled T4 ACK: {effect:?}");
        assert!(
            out.is_err() && effect.is_err(),
            "cancelled C T4 recovery must close State before permitting any unrelated A/B mutation"
        );
        w.finish().await;
        let restarted = f.dispatcher().await;
        assert!(restarted.admit_execution().await.unwrap().is_some());
        let dispatch_started = std::time::Instant::now();
        let dispatched = restarted.dispatch_next().await;
        let elapsed_ms = dispatch_started.elapsed().as_millis();
        let proven = matches!(dispatched, Ok(DispatchResult::Proven { .. }));
        let mut diagnostic = Value::Null;
        if !proven || std::env::var_os("M2_SKIP_DIAGNOSTICS_DIR").is_some() {
            eprintln!("C_COLD_T4_SINGLE_DISPATCH_RESULT {dispatched:?}; elapsed_ms={elapsed_ms}");
            diagnostic = match tokio::time::timeout(Duration::from_secs(2), async {
                let raw: String = sqlx::query_scalar("SELECT payload FROM native_outbox WHERE json_extract(payload,'$.v')=2 ORDER BY id LIMIT 1").fetch_one(&f.db.pool).await.unwrap();
                let source = native_step_state::terminal::InternalSourceV2::from_bytes(raw.as_bytes(), &format!("{:x}",Sha256::digest(raw.as_bytes()))).unwrap();
                let mut clock = native_step_state::schedule::ScheduleClient::connect(&f.store.config).await.unwrap();
                let data = inngest_service::internal_child::prepare_internal_child(&source,clock.server_time_ms().await.unwrap()).unwrap();
                super::super::additional::skipped_child_observation(&f,&source,data.witness()).await
            }).await {
                Ok(v) => v,
                Err(_) => json!({"diagnostic_timeout":true}),
            };
            let record = json!({"case":"cold_t4_dispatch","dispatch":format!("{dispatched:?}"),"elapsed_ms":elapsed_ms,"observation":diagnostic});
            eprintln!("C_COLD_T4_DISPATCH_DIAGNOSTIC {record}");
            if let Some(dir) = std::env::var_os("M2_SKIP_DIAGNOSTICS_DIR") {
                let dir = PathBuf::from(dir);
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(
                    dir.join(format!(
                        "cold-t4-{}-{}.json",
                        std::process::id(),
                        f.source.identity.run_id
                    )),
                    record.to_string(),
                )
                .unwrap();
            }
        }
        assert!(
            proven,
            "cold T4 admission expected single child dispatch Proven; got {dispatched:?}; elapsed_ms={elapsed_ms}; observation={diagnostic}"
        );
    }
}

mod cleanup_preparation {
    use super::*;
    #[tokio::test]
    async fn cancellation_after_confirmed_t2_before_cleanup_journal_must_close_controller() {
        let f = Fixture::start("internal-source").await;
        let proxy = Proxy::start(f.store.config.address, "t_cleanup_before_journal");
        let d = f.db.dispatcher(&proxy.config(&f.store)).await;
        let owner = f.claim(&d).await;
        let p = d.execute_owned_sdk(&owner, &f.config()).await.unwrap();
        d.continue_owned_sdk(p).await.unwrap();
        let owner = confirmed_owner(d.claim_next().await.unwrap());
        let p = d.execute_owned_sdk(&owner, &f.config()).await.unwrap();
        assert!(matches!(
            p.response().disposition,
            SdkDisposition::RunComplete(_)
        ));
        let writer = d.clone();
        let task = tokio::spawn(async move { writer.complete_owned_sdk(p).await });
        proxy.wait_reached().await;
        let n:i64=sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE match_evidence IS NOT NULL AND reconciled_at IS NULL").fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(n, 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        proxy.release.store(true, Ordering::SeqCst);
        let out = d.admit_execution().await;
        println!(
            "reviewer original controller after cancelled cleanup preparation: {:?}",
            out.as_ref().map(|v| v.is_some())
        );
        assert!(
            out.is_err(),
            "C cancellation after T2 must close same controller before releasing State"
        );
        assert!(d.dispatch_next().await.is_err());
        let restarted = f.dispatcher().await;
        assert!(matches!(
            restarted.recover_terminal().await.unwrap(),
            TerminalDispatchResult::Reconciled { .. }
        ));
        assert!(restarted.admit_execution().await.unwrap().is_some());
    }
}

// Seed from the writer's actual persisted transaction-time representation.
// Offset 0 and +1 protect equality and adjacent nonexpiry without test clocks.
#[tokio::test]
async fn reservation_at_transaction_time_and_next_millisecond_stays_deduplicated() {
    for offset in [0_i64, 1] {
        let f = Fixture::start("internal-source").await;
        let d = f.dispatcher().await;
        let p = completion(&f, &d).await;
        let function: String = sqlx::query_scalar("SELECT id FROM functions WHERE slug=?")
            .bind(f.sdk.descriptor()["functions"][1]["id"].as_str().unwrap())
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        // Installed SQL trigger creates DATA only; actual SDK/T1 supplies the
        // event and transaction's received_at. Full seven-field tuple/24h TTL.
        // Use bound SQL literals through SQLite quote(), including BLOB16 run.
        let row = sqlx::query("SELECT quote(?),quote(?),quote(?),quote(?)")
            .bind(&f.source.identity.account_id)
            .bind(&f.source.identity.env_id)
            .bind(&function)
            .bind(ulid(&f.source.identity.run_id).as_slice())
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        let literals: Vec<String> = (0..4).map(|i| row.get(i)).collect();
        let at = "(CAST(strftime('%s',NEW.received_at) AS INTEGER)*1000+CAST(substr(NEW.received_at,21,3) AS INTEGER))";
        let sql = format!(
            "CREATE TRIGGER seed_exact_reservation AFTER INSERT ON events WHEN NEW.event_name='inngest/function.finished' BEGIN INSERT INTO native_function_event_dedupe(account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms) VALUES({},{},{},NEW.event_id,{},{}+{}-86400000,{}+{}); END",
            literals[0], literals[1], literals[2], literals[3], at, offset, at, offset
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&f.db.pool)
            .await
            .unwrap();
        assert!(matches!(
            d.complete_owned_sdk(p).await.unwrap(),
            TerminalDispatchResult::Reconciled { .. }
        ));
        let raw: String = sqlx::query_scalar("SELECT match_evidence FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        let evidence: Value = serde_json::from_str(&raw).unwrap();
        let m = evidence["matches"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["function_id"] == function)
            .unwrap();
        assert_eq!(
            m["disposition"]["kind"], "deduplicated",
            "strict expiry at offset {offset}"
        );
        let reservation = &m["disposition"]["reservation"];
        let received:i64=sqlx::query_scalar("SELECT CAST(strftime('%s',received_at) AS INTEGER)*1000+CAST(substr(received_at,21,3) AS INTEGER) FROM events WHERE event_name='inngest/function.finished'").fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(reservation["expires_at_ms"], received + offset);
        assert_eq!(reservation["created_at_ms"], received + offset - 86400000);
        assert_eq!(
            reservation["run_id"],
            json!(ulid(&f.source.identity.run_id))
        );
        let children: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox WHERE json_extract(payload,'$.v')=2",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(children, 0);
        assert!(d.admit_execution().await.unwrap().is_some());
    }
}
