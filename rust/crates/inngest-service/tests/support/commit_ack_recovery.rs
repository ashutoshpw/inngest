//! Actual process death inside the linked SQLite COMMIT PROFILE callback.
//! Scope: Linux GNU, SQLx 0.9.0 / bundled SQLite 3.51.3, WAL; not power loss.
use super::*;
use inngest_service::operation_store::{OperationState, StoredOperation};
use native_step_state::operation_inspect::{OperationInspection, OperationInspector};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use std::{
    ffi::{CStr, c_char, c_int, c_uint, c_void},
    io::Write,
};

// ABI inspected in the locked libsqlite3-sys 0.37.0 sqlite3.h/c. These symbols
// come from SQLx's existing linked library; no extra library or dependency.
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
    fn sqlite3_free(memory: *mut c_void);
}
struct CommitBarrier {
    dir: PathBuf,
    target: usize,
    commits: usize,
    mutation: Option<(usize, String)>,
}
unsafe extern "C" fn profile(
    _: c_uint,
    context: *mut c_void,
    statement: *mut c_void,
    _: *mut c_void,
) -> c_int {
    // Never unwind across SQLite. An instrumentation error aborts the child and
    // is reported by the parent's bounded wait, never accepted as fault proof.
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: installed under lock_handle; context is retained for the entire child process.
        // SQLite invokes this synchronously on its sole connection worker.
        let barrier = unsafe { &mut *context.cast::<CommitBarrier>() };
        let sql = unsafe { CStr::from_ptr(sqlite3_sql(statement)) }.to_str().unwrap();
        let sql = sql.trim().trim_end_matches(';');
        if sql.starts_with("INSERT INTO native_operation_intents") || sql.starts_with("UPDATE native_operation_intents SET state") {
            let expanded = unsafe { sqlite3_expanded_sql(statement) };
            assert!(!expanded.is_null());
            let bound = unsafe { CStr::from_ptr(expanded) }.to_str().unwrap().to_owned();
            unsafe { sqlite3_free(expanded.cast()) };
            // Match the real bound operation kind/state, not read-transaction
            // commit ordinals. The independent reader verifies these effects.
            if sql.starts_with("INSERT") && bound.contains("'continue'") {
                barrier.mutation = Some((1, bound));
            } else if sql.starts_with("UPDATE") && bound.starts_with("UPDATE native_operation_intents SET state = 'proven'") {
                barrier.mutation = Some((2, bound));
            }
        }
        if sql == "ROLLBACK" { barrier.mutation = None; }
        if sql != "COMMIT" { return; }
        barrier.commits += 1;
        let mutation = barrier.mutation.take();
        let event = json!({"commit": mutation.as_ref().map(|(kind,_)| *kind),
            "sequence": barrier.commits, "mutation": mutation.as_ref().map(|(_,sql)|sql), "sql": sql,
            "thread": std::thread::current().name(), "pid": std::process::id()});
        let mut trace = std::fs::OpenOptions::new().create(true).append(true)
            .open(barrier.dir.join("commits.jsonl")).unwrap();
        writeln!(trace, "{event}").unwrap();
        if mutation.is_some_and(|(kind,_)| kind == barrier.target) {
            std::fs::write(barrier.dir.join("entered.json"), event.to_string()).unwrap();
            // This is SQLx's existing worker, still inside sqlite3_step/exec.
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            while !barrier.dir.join("release").exists() {
                assert!(std::time::Instant::now() < deadline, "parent failed to kill/reap parked worker");
                std::thread::sleep(Duration::from_millis(2));
            }
            std::fs::write(barrier.dir.join("exited"), b"PROFILE returning").unwrap();
        }
    })).unwrap_or_else(|_| std::process::abort());
    0
}
async fn wait_file(path: &Path, child: Option<&mut Child>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    let mut child = child;
    while !path.exists() {
        if let Some(child) = child.as_deref_mut() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "child exited before {}",
                path.display()
            );
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "deadline: {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[test]
fn sqlite_commit_child() {
    let Some(dir) = std::env::var_os("COMMIT_ACK_CHILD_DIR").map(PathBuf::from) else {
        return;
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(std::env::var_os("COMMIT_ACK_DB").unwrap())
                    .journal_mode(SqliteJournalMode::Wal)
                    .busy_timeout(Duration::from_secs(1)),
            )
            .await
            .unwrap();
        let version: String = sqlx::query_scalar("SELECT sqlite_version()")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            version, "3.51.3",
            "requalify callback timing for another engine"
        );
        let config = native_step_state::schedule::ScheduleStoreConfig {
            address: std::env::var("COMMIT_ACK_ADDRESS")
                .unwrap()
                .parse()
                .unwrap(),
            username: None,
            password: std::env::var("COMMIT_ACK_PASSWORD").unwrap(),
            uri: None,
        };
        let dispatcher = EffectDispatcher::connect(pool.clone(), &config)
            .await
            .unwrap();
        let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
        let key = std::fs::read(std::env::var_os("COMMIT_ACK_KEY").unwrap()).unwrap();
        let sdk = SdkExecutionConfig::new(&key, AddressPolicy::AllowLoopback).unwrap();
        let proposal = dispatcher.execute_owned_sdk(&owner, &sdk).await.unwrap();
        let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
            panic!("actual SDK StepRun required")
        };
        std::fs::write(
            dir.join("proposal.json"),
            json!({"id":opcode.id,
            "raw_data":opcode.data.as_deref().map(|data| data.get()),
            "rv":proposal.response().source.request_version, "expiry":owner.state().exp,
            "cur":owner.state().cur})
            .to_string(),
        )
        .unwrap();
        // Process-owned context cannot dangle if a child assertion unwinds while
        // SQLite is still parked. The disposable process reclaims it on exit.
        let barrier = Box::into_raw(Box::new(CommitBarrier {
            dir: dir.clone(),
            target: std::env::var("COMMIT_ACK_TARGET").unwrap().parse().unwrap(),
            commits: 0,
            mutation: None,
        }));
        // All startup/claim/mark/HTTP SQL is finished. Only ordinaryContinue's
        // ARM and reconciliation can commit on this known sole connection.
        {
            let mut connection = pool.acquire().await.unwrap();
            let mut locked = connection.lock_handle().await.unwrap();
            assert_eq!(
                unsafe {
                    sqlite3_trace_v2(
                        locked.as_raw_handle().as_ptr().cast(),
                        0x02,
                        Some(profile),
                        barrier.cast(),
                    )
                },
                0
            );
        }
        let writer = dispatcher.clone();
        let continuation = tokio::spawn(async move { writer.continue_owned_sdk(proposal).await });
        wait_file(&dir.join("entered.json"), None).await;
        // Poll an actual same-State owner path while SQL acknowledgement is
        // withheld. It cannot issue HTTP or pass the execution mutex early.
        assert!(
            tokio::time::timeout(
                Duration::from_millis(30),
                dispatcher.execute_owned_sdk(&owner, &sdk)
            )
            .await
            .is_err(),
            "owner path completed before confirmed SQL acknowledgement"
        );
        assert!(!continuation.is_finished());
        std::fs::write(dir.join("contender-blocked"), b"actual owner path polled").unwrap();
        let result = continuation.await.unwrap();
        std::fs::write(dir.join("ack"), format!("{result:?}")).unwrap();
        assert!(matches!(
            result,
            Ok(OperationDispatchResult::Confirmed { owner: None, .. })
        ));
        pool.close().await;
    });
}

fn start_child(fixture: &Fixture, proxy: &Proxy, dir: &Path, target: usize) -> Process {
    let result = dir.join("ack");
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "commit_ack_recovery::sqlite_commit_child",
            "--nocapture",
            "--test-threads=4",
        ])
        .env("COMMIT_ACK_CHILD_DIR", dir)
        .env("COMMIT_ACK_DB", &fixture.db.path)
        .env("COMMIT_ACK_ADDRESS", proxy.address.to_string())
        .env("COMMIT_ACK_PASSWORD", &fixture.store.config.password)
        .env(
            "COMMIT_ACK_KEY",
            fixture.sdk.dir.path().join("sdk/signing-key"),
        )
        .env("COMMIT_ACK_TARGET", target.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    Process { child, result }
}
fn assert_unacknowledged(child: &mut Process, dir: &Path, target: usize) {
    let entered: Value =
        serde_json::from_slice(&std::fs::read(dir.join("entered.json")).unwrap()).unwrap();
    assert_eq!(entered["commit"], target);
    assert_eq!(entered["pid"], child.child.id());
    assert!(
        entered["thread"]
            .as_str()
            .unwrap()
            .starts_with("sqlx-sqlite-worker-")
    );
    assert!(
        !dir.join("exited").exists(),
        "COMMIT PROFILE returned before intended process death"
    );
    assert!(
        !dir.join("ack").exists(),
        "service returned before intended process death"
    );
    assert!(child.child.try_wait().unwrap().is_none());
}
async fn prekill(fixture: &Fixture, child: &mut Process, dir: &Path, target: usize) {
    wait_file(&dir.join("contender-blocked"), Some(&mut child.child)).await;
    // Compiled runtime control reaches the real commit/owner path, then releases
    // the callback. It must fail assert_unacknowledged, not a dependency timeout.
    if std::env::var_os("COMMIT_ACK_RELEASE_CONTROL").is_some() {
        std::fs::write(dir.join("release"), b"negative control").unwrap();
        wait_file(&dir.join("ack"), Some(&mut child.child)).await;
    }
    assert_unacknowledged(child, dir, target);
    assert_eq!(fixture.sdk.post_count(), 1);
}
fn kill_reap(child: &mut Process, dir: &Path) {
    child.child.kill().unwrap();
    let status = child.child.wait().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        status.signal(),
        Some(9),
        "kill must prevent graceful callback/ack return"
    );
    assert!(!dir.join("exited").exists());
    assert!(!dir.join("ack").exists());
}
async fn stored(fixture: &Fixture) -> (StoredOperation, String, i64, Option<Vec<u8>>) {
    let (raw, digest, state, revision, evidence): (Vec<u8>, String, String, i64, Option<Vec<u8>>) =
        sqlx::query_as("SELECT operation_payload,operation_sha256,state,revision,evidence FROM native_operation_intents WHERE kind='continue'")
            .fetch_one(&fixture.db.pool).await.unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&raw)), digest);
    let operation = StoredOperation::from_bytes(&raw, &digest).unwrap();
    let (outbox_id, payload, schedule_hash): (i64, String, String) =
        sqlx::query_as("SELECT id,payload,prepared_sha256 FROM native_outbox")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(operation.envelope().source.source_payload, payload);
    assert_eq!(
        operation.envelope().source.source_sha256,
        format!("{:x}", Sha256::digest(payload.as_bytes()))
    );
    assert_eq!(operation.envelope().source.schedule_sha256, schedule_hash);
    assert_eq!(
        operation.envelope().source.authority,
        native_step_state::operation::SourceAuthority::Schedule { outbox_id }
    );
    assert_eq!(
        operation.envelope().source.run_id,
        ulid(&fixture.source.identity.run_id)
    );
    assert_eq!(payload.as_bytes(), fixture.source.to_bytes().unwrap());
    (operation, state, revision, evidence)
}
fn assert_proposal(operation: &StoredOperation, dir: &Path) -> Value {
    let proposal: Value =
        serde_json::from_slice(&std::fs::read(dir.join("proposal.json")).unwrap()).unwrap();
    let mutation: Value = serde_json::from_str(&operation.envelope().semantic.mutation).unwrap();
    assert_eq!(mutation["continuation"]["opcode_id"], proposal["id"]);
    assert_eq!(mutation["continuation"]["negotiated_rv"], proposal["rv"]);
    let expected_output = format!("{{\"data\":{}}}", proposal["raw_data"].as_str().unwrap());
    assert_eq!(
        operation.envelope().semantic.saved_output.as_deref(),
        Some(expected_output.as_str())
    );
    assert_eq!(
        operation.envelope().semantic.owner_expiry_ms,
        proposal["expiry"].as_i64()
    );
    proposal
}
async fn assert_wal(fixture: &Fixture) {
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(mode, "wal");
}
fn evidence(dir: &Path, name: &str, operation: &StoredOperation) {
    if let Some(out) = std::env::var_os("OWNED_SDK_EVIDENCE_DIR") {
        let out = PathBuf::from(out).join(name);
        std::fs::create_dir_all(&out).unwrap();
        for file in [
            "entered.json",
            "commits.jsonl",
            "proposal.json",
            "contender-blocked",
            "visibility.json",
        ] {
            std::fs::copy(dir.join(file), out.join(file)).unwrap();
        }
        std::fs::write(out.join("operation.json"), operation.as_bytes()).unwrap();
        std::fs::write(out.join("operation.sha256"), operation.sha256()).unwrap();
        std::fs::write(
            out.join("killed-before-ack"),
            b"independently read committed row; SIGKILL reaped; no PROFILE exit/ack",
        )
        .unwrap();
    }
}

#[tokio::test]
async fn arm_commit_ack_loss_inspects_waits_and_retires_without_send() {
    let fixture = Fixture::start("normal").await;
    assert_wal(&fixture).await;
    let dir = tempfile::tempdir().unwrap();
    let proxy = Proxy::start(fixture.store.config.address, "c_capture");
    let mut child = start_child(&fixture, &proxy, dir.path(), 1);
    wait_file(&dir.path().join("entered.json"), Some(&mut child.child)).await;
    // This pool is a separate connection/process from the parked SQLx worker.
    let (operation, state, revision, proof) = stored(&fixture).await;
    assert_eq!(
        (state.as_str(), revision, proof.as_ref()),
        ("pending", 0, None)
    );
    assert_proposal(&operation, dir.path());
    let original = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(original.operation(), &operation);
    assert_eq!(original.state(), OperationState::Pending);
    assert_eq!(original.supersedes(), None);
    assert!(
        !proxy.reached.load(Ordering::SeqCst),
        "native Continue EVAL before ARM acknowledgement"
    );
    fixture.no_finish().await;
    std::fs::write(
        dir.path().join("visibility.json"),
        json!({
            "observer_pid":std::process::id(), "worker_pid":child.child.id(),
            "state":state, "revision":revision, "evidence":proof,
            "operation_sha256":operation.sha256(), "source":operation.envelope().source,
            "continue_eval_seen":proxy.reached.load(Ordering::SeqCst),
            "profile_exited":dir.path().join("exited").exists(),
            "service_returned":dir.path().join("ack").exists()
        })
        .to_string(),
    )
    .unwrap();
    prekill(&fixture, &mut child, dir.path(), 1).await;
    kill_reap(&mut child, dir.path());
    evidence(dir.path(), "arm-commit-loss", &operation);
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    assert!(
        matches!(inspector.inspect_operation(&operation).await.unwrap(), OperationInspection::Wait { until_ms } if until_ms == operation.envelope().send_deadline_ms)
    );
    let restarted = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    for _ in 0..2 {
        assert!(matches!(
            restarted.recover_operation().await.unwrap(),
            OperationDispatchResult::Waiting
        ));
        assert_eq!(
            inngest_service::operation_store::pending_operations(&fixture.db.pool)
                .await
                .unwrap(),
            vec![original.clone()]
        );
    }
    wait_expiry(&fixture.store, operation.envelope().send_deadline_ms).await;
    assert!(
        matches!(inspector.inspect_operation(&operation).await.unwrap(), OperationInspection::UnchangedExpired(ref proof) if proof.operation() == &operation)
    );
    // Current Continue's immutable send fence can equal owner expiry; there
    // need not be an intermediate expired-send/live-owner interval.
    wait_expiry(
        &fixture.store,
        operation.envelope().semantic.owner_expiry_ms.unwrap(),
    )
    .await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as("SELECT kind,state,supersedes FROM native_operation_intents WHERE kind IN ('continue','scavenge') ORDER BY rowid")
        .fetch_all(&fixture.db.pool).await.unwrap();
    assert_eq!(
        rows,
        vec![
            ("continue".into(), "superseded".into(), None),
            (
                "scavenge".into(),
                "proven".into(),
                Some(operation.envelope().operation_id.clone())
            )
        ]
    );
    let (after, _, revision, _) = stored(&fixture).await;
    assert_eq!(after, operation);
    assert_eq!(revision, 1);
    let (raw, hash): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload,operation_sha256 FROM native_operation_intents WHERE kind='scavenge'")
        .fetch_one(&fixture.db.pool).await.unwrap();
    let retirement = StoredOperation::from_bytes(&raw, &hash).unwrap();
    assert!(retirement.envelope().semantic.saved_output.is_none());
    assert!(retirement.envelope().semantic.prepared_successor.is_none());
    assert!(
        !proxy.reached.load(Ordering::SeqCst),
        "existing/equal row granted Continue send"
    );
    fixture.no_finish().await;
    // No exactly-once assertion: the external SDK step preceded any checkpoint.
    fixture.app.close().await;
}

#[tokio::test]
async fn reconcile_commit_ack_loss_reopens_projection_and_replays_real_checkpoint() {
    let mut fixture = Fixture::start("normal").await;
    assert_wal(&fixture).await;
    let dir = tempfile::tempdir().unwrap();
    let proxy = Proxy::start(fixture.store.config.address, "c_capture");
    let mut child = start_child(&fixture, &proxy, dir.path(), 2);
    wait_file(&dir.path().join("entered.json"), Some(&mut child.child)).await;
    let (operation, state, revision, proof) = stored(&fixture).await;
    assert_eq!((state.as_str(), revision), ("proven", 1));
    assert!(proof.as_ref().is_some_and(|bytes| !bytes.is_empty()));
    let proposal = assert_proposal(&operation, dir.path());
    let captured = proxy.captured.lock().unwrap().clone().unwrap();
    assert_eq!(captured[0], b"EVAL");
    assert_eq!(captured[34], operation.as_bytes());
    assert_eq!(captured[35], operation.sha256().as_bytes());
    let projection: (String, Option<String>) =
        sqlx::query_as("SELECT status,blocked_reason FROM native_run_status")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(projection, ("running".into(), None));
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(native) =
        inspector.inspect_operation(&operation).await.unwrap()
    else {
        panic!("independently inspected native receipt required")
    };
    assert_eq!(native.operation(), &operation);
    let sql_evidence: Value = serde_json::from_slice(proof.as_ref().unwrap()).unwrap();
    assert_eq!(sql_evidence["inspection"], "proven");
    assert_eq!(sql_evidence["operation_sha256"], operation.sha256());
    assert_eq!(
        sql_evidence["result"],
        serde_json::to_value(native.result()).unwrap()
    );
    let continuation = native.result().continuation.as_ref().unwrap();
    assert!(continuation.go_effects);
    assert_eq!(continuation.successor, "new");
    let run = &fixture.source.identity.run_id;
    let mut connection = fixture.store.connection().await;
    let key = format!("{{estate:{run}}}:native:run:{run}");
    let receipt: Vec<u8> = redis::cmd("HGET")
        .arg(&key)
        .arg(format!("op:{}", operation.envelope().operation_id))
        .query_async(&mut connection)
        .await
        .unwrap();
    let receipt: Value = serde_json::from_slice(&receipt).unwrap();
    assert_eq!(receipt["id"], operation.envelope().operation_id);
    assert_eq!(receipt["digest"], operation.sha256());
    assert_eq!(receipt["kind"], "continue");
    let actions = format!(
        "{{estate:{run}}}:actions:{}:{run}",
        fixture.source.identity.function_id
    );
    let action: String = redis::cmd("HGET")
        .arg(&actions)
        .arg(proposal["id"].as_str().unwrap())
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        Some(action.as_str()),
        operation.envelope().semantic.saved_output.as_deref()
    );
    let stack: Vec<String> = redis::cmd("LRANGE")
        .arg(format!("{{estate:{run}}}:stack:{run}"))
        .arg(0)
        .arg(-1)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(stack, vec![proposal["id"].as_str().unwrap()]);
    let mutation: Value = serde_json::from_str(&operation.envelope().semantic.mutation).unwrap();
    assert_eq!(
        native.result().state.cur,
        mutation["continuation"]["successor_id"]
    );
    let successor: String = redis::cmd("HGET")
        .arg("{queue}:queue:item")
        .arg(&native.result().state.cur)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        Some(successor.as_str()),
        operation.envelope().semantic.prepared_successor.as_deref()
    );
    std::fs::write(
        dir.path().join("visibility.json"),
        json!({
            "observer_pid":std::process::id(), "worker_pid":child.child.id(),
            "state":state, "revision":revision, "sql_evidence":sql_evidence,
            "projection":projection, "operation_sha256":operation.sha256(),
            "source":operation.envelope().source, "receipt":receipt,
            "checkpoint":action, "stack":stack, "successor":successor,
            "profile_exited":dir.path().join("exited").exists(),
            "service_returned":dir.path().join("ack").exists()
        })
        .to_string(),
    )
    .unwrap();
    prekill(&fixture, &mut child, dir.path(), 2).await;
    kill_reap(&mut child, dir.path());
    evidence(dir.path(), "reconcile-commit-loss", &operation);
    let restarted = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Idle
    ));
    let owner = fixture.claim(&restarted).await;
    assert_ne!(owner.state().cur, proposal["cur"]);
    let port = url::Url::parse(&fixture.source.function.step_uri)
        .unwrap()
        .port()
        .unwrap();
    fixture.sdk.restart(port).await;
    let replay = restarted
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        replay.response().disposition,
        SdkDisposition::RunComplete(_)
    ));
    let (after, state, revision, after_proof) = stored(&fixture).await;
    assert_eq!(after, operation);
    assert_eq!((state.as_str(), revision), ("proven", 1));
    assert_eq!(after_proof, proof);
    assert_eq!(fixture.sdk.post_count(), 2);
    let journal =
        std::fs::read_to_string(fixture.sdk.dir.path().join("sdk/journal.jsonl")).unwrap();
    assert_eq!(
        journal
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|entry| entry["kind"] == "step-call")
            .count(),
        1
    );
    let after_stack: Vec<String> = redis::cmd("LRANGE")
        .arg(format!("{{estate:{run}}}:stack:{run}"))
        .arg(0)
        .arg(-1)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(after_stack, stack);
    let action_count: i64 = redis::cmd("HLEN")
        .arg(&actions)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        action_count, 1,
        "replay must not duplicate the durable checkpoint"
    );
    let after_receipt: Vec<u8> = redis::cmd("HGET")
        .arg(&key)
        .arg(format!("op:{}", operation.envelope().operation_id))
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&after_receipt).unwrap(),
        receipt
    );
    let finishes: i64 = sqlx::query_scalar("SELECT count(*) FROM function_finishes")
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(finishes, 0, "RunComplete remains a sealed proposal, not T2");
    drop(replay);
    fixture.app.close().await;
}
