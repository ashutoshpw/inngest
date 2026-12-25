//! Real COMMIT-before-ack process death; derived from task17's retained PROFILE
//! mechanism. Linux GNU / linked SQLite 3.51.3 / WAL, not power-loss proof.
use super::*;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use std::{
    ffi::{CStr, c_char, c_int, c_uint, c_void},
    io::Write,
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
    fn sqlite3_free(memory: *mut c_void);
}
struct Barrier {
    dir: PathBuf,
    target: String,
    receipt: bool,
    journal: bool,
}
unsafe extern "C" fn profile(
    _: c_uint,
    ctx: *mut c_void,
    stmt: *mut c_void,
    _: *mut c_void,
) -> c_int {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(||{
  let b=unsafe{&mut *ctx.cast::<Barrier>()};let text=unsafe{CStr::from_ptr(sqlite3_sql(stmt))}.to_str().unwrap().trim().trim_end_matches(';');
  if text.starts_with("INSERT INTO native_finalizations") || text.starts_with("UPDATE native_finalizations SET reconciled_at") || text.starts_with("UPDATE native_operation_intents SET state"){
   let ptr=unsafe{sqlite3_expanded_sql(stmt)};let sql=unsafe{CStr::from_ptr(ptr)}.to_str().unwrap().to_owned();unsafe{sqlite3_free(ptr.cast());}
   if b.target=="T2" && sql.starts_with("INSERT INTO native_finalizations") || b.target=="T4" && sql.starts_with("UPDATE native_finalizations SET reconciled_at"){b.receipt=true;}
   if sql.starts_with("UPDATE native_operation_intents SET state = 'proven'") && (b.target=="T2" && sql.contains("kind = 'terminal_intent'") || b.target=="T4" && sql.contains("kind = 'finalize_cleanup'")){b.journal=true;}
   let mut f=std::fs::OpenOptions::new().append(true).create(true).open(b.dir.join("sql.jsonl")).unwrap();writeln!(f,"{}",json!({"sql":sql,"target":b.target})).unwrap();
  }
  if text=="ROLLBACK"{b.receipt=false;b.journal=false;}
  if text!="COMMIT"{return;}
  if b.receipt && b.journal{
   let event=json!({"target":b.target,"pid":std::process::id(),"thread":std::thread::current().name(),"commit":"COMMIT","receipt_and_original_journal":true});
   std::fs::write(b.dir.join("entered.json"),event.to_string()).unwrap();
   let end=std::time::Instant::now()+Duration::from_secs(15);
   while !b.dir.join("release").exists(){assert!(std::time::Instant::now()<end,"parent must kill parked child");std::thread::sleep(Duration::from_millis(2));}
   std::fs::write(b.dir.join("exited"),b"PROFILE returned").unwrap();
  }
  b.receipt=false;b.journal=false;
 })).unwrap_or_else(|_|std::process::abort());
    0
}
pub(super) async fn wait_file(path: &Path, mut child: Option<&mut Child>) {
    let end = tokio::time::Instant::now() + Duration::from_secs(12);
    while !path.exists() {
        if let Some(c) = child.as_deref_mut() {
            assert!(
                c.try_wait().unwrap().is_none(),
                "child exited before {}",
                path.display()
            );
        }
        assert!(
            tokio::time::Instant::now() < end,
            "missing {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}
#[test]
fn terminal_commit_child() {
    let Some(dir) = std::env::var_os("TERMINAL_COMMIT_DIR").map(PathBuf::from) else {
        return;
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(std::env::var_os("TERMINAL_COMMIT_DB").unwrap())
                    .journal_mode(SqliteJournalMode::Wal)
                    .busy_timeout(Duration::from_millis(200)),
            )
            .await
            .unwrap();
        let version: String = sqlx::query_scalar("SELECT sqlite_version()")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, "3.51.3");
        let config = native_step_state::schedule::ScheduleStoreConfig {
            address: std::env::var("TERMINAL_COMMIT_ADDRESS")
                .unwrap()
                .parse()
                .unwrap(),
            username: None,
            password: std::env::var("TERMINAL_COMMIT_PASSWORD").unwrap(),
            uri: None,
        };
        let d = EffectDispatcher::connect(pool.clone(), &config)
            .await
            .unwrap();
        let key = std::fs::read(std::env::var_os("TERMINAL_COMMIT_KEY").unwrap()).unwrap();
        let sdk = SdkExecutionConfig::new(&key, AddressPolicy::AllowLoopback).unwrap();
        let owner = confirmed_owner(d.claim_next().await.unwrap());
        let proposal = d.execute_owned_sdk(&owner, &sdk).await.unwrap();
        assert!(matches!(
            proposal.response().disposition,
            SdkDisposition::StepRun(_)
        ));
        assert!(matches!(
            d.continue_owned_sdk(proposal).await.unwrap(),
            OperationDispatchResult::Confirmed { owner: None, .. }
        ));
        let owner = confirmed_owner(d.claim_next().await.unwrap());
        let proposal = d.execute_owned_sdk(&owner, &sdk).await.unwrap();
        assert!(matches!(
            proposal.response().disposition,
            SdkDisposition::RunComplete(_)
        ));
        let barrier = Box::into_raw(Box::new(Barrier {
            dir: dir.clone(),
            target: std::env::var("TERMINAL_COMMIT_TARGET").unwrap(),
            receipt: false,
            journal: false,
        }));
        {
            let mut c = pool.acquire().await.unwrap();
            let mut handle = c.lock_handle().await.unwrap();
            assert_eq!(
                unsafe {
                    sqlite3_trace_v2(
                        handle.as_raw_handle().as_ptr().cast(),
                        0x02,
                        Some(profile),
                        barrier.cast(),
                    )
                },
                0
            );
        }
        let writer = d.clone();
        let task = tokio::spawn(async move {
            let result = writer.complete_owned_sdk(proposal).await;
            if result.is_err() {
                assert!(writer.admit_execution().await.is_err());
                std::fs::write(
                    std::env::var_os("TERMINAL_COMMIT_DIR")
                        .map(PathBuf::from)
                        .unwrap()
                        .join("memory-closed"),
                    b"closed",
                )
                .unwrap();
            }
            std::fs::write(
                std::env::var_os("TERMINAL_COMMIT_DIR")
                    .map(PathBuf::from)
                    .unwrap()
                    .join("ack"),
                format!("{result:?}"),
            )
            .unwrap();
            result
        });
        wait_file(&dir.join("entered.json"), None).await;
        assert!(
            !task.is_finished(),
            "actual C commit await must remain unacknowledged"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(30), d.execute_owned_sdk(&owner, &sdk))
                .await
                .is_err(),
            "same State remains held before C acknowledgement"
        );
        std::fs::write(dir.join("same-state-blocked"), b"held").unwrap();
        let _ = task.await;
    });
}
// Authoring gate: real COMMIT VM halt precedes SQLx worker reply. Dropping an
// already acknowledged Rust result cannot prove this failure. Independent WAL
// visibility plus SIGKILL before callback return owns the two C transaction risks.
#[tokio::test]
async fn real_t2_and_t4_commit_before_ack_sigkill_with_independent_wal_visibility() {
    for target in ["T2", "T4"] {
        let f = Fixture::start("internal-source").await;
        let dir = tempfile::tempdir().unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "terminal_completion::process_faults::terminal_commit_child",
                "--nocapture",
                "--test-threads=4",
            ])
            .env("TERMINAL_COMMIT_DIR", dir.path())
            .env("TERMINAL_COMMIT_DB", &f.db.path)
            .env(
                "TERMINAL_COMMIT_ADDRESS",
                f.store.config.address.to_string(),
            )
            .env("TERMINAL_COMMIT_PASSWORD", &f.store.config.password)
            .env(
                "TERMINAL_COMMIT_KEY",
                f.sdk.dir.path().join("sdk/signing-key"),
            )
            .env("TERMINAL_COMMIT_TARGET", target)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut child = Process {
            child,
            result: dir.path().join("ack"),
        };
        wait_file(
            &dir.path().join("same-state-blocked"),
            Some(&mut child.child),
        )
        .await;
        let entered: Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("entered.json")).unwrap())
                .unwrap();
        assert_eq!(entered["target"], target);
        assert_eq!(entered["pid"], child.child.id());
        assert!(
            entered["thread"]
                .as_str()
                .unwrap()
                .starts_with("sqlx-sqlite-worker-")
        );
        assert!(!dir.path().join("exited").exists());
        assert!(!dir.path().join("ack").exists());
        // A separate pool sees the file WAL while the original SQLx worker is parked.
        let independent = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&f.db.path)
                    .journal_mode(SqliteJournalMode::Wal),
            )
            .await
            .unwrap();
        let (payload, evidence, reconciled): (String, String, Option<String>) =
            sqlx::query_as("SELECT payload,match_evidence,reconciled_at FROM native_finalizations")
                .fetch_one(&independent)
                .await
                .unwrap();
        let terminal: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(terminal["status"], "Completed");
        assert!(!evidence.is_empty());
        assert_eq!(reconciled.is_some(), target == "T4");
        let (state, revision): (String, i64) = sqlx::query_as(
            "SELECT state,revision FROM native_operation_intents WHERE kind='terminal_intent'",
        )
        .fetch_one(&independent)
        .await
        .unwrap();
        assert_eq!((state, revision), ("proven".into(), 1));
        let finishes: i64 = sqlx::query_scalar("SELECT count(*) FROM function_finishes")
            .fetch_one(&independent)
            .await
            .unwrap();
        assert_eq!(finishes, 1);
        if target == "T2" {
            let cleanup: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM native_operation_intents WHERE kind='finalize_cleanup'",
            )
            .fetch_one(&independent)
            .await
            .unwrap();
            assert_eq!(cleanup, 0, "T2 token must not escape before COMMIT ack");
        } else {
            let (state, revision): (String, i64) = sqlx::query_as(
                "SELECT state,revision FROM native_operation_intents WHERE kind='finalize_cleanup'",
            )
            .fetch_one(&independent)
            .await
            .unwrap();
            assert_eq!((state, revision), ("proven".into(), 1));
        }
        let visibility = json!({"phase":target,"receipt_sha256":format!("{:x}",Sha256::digest(payload.as_bytes())),"evidence_sha256":format!("{:x}",Sha256::digest(evidence.as_bytes())),"reconciled_at":reconciled,"finish_count":finishes,"profile_returned":false,"acknowledged":false,"independent_file_wal":true});
        if let Some(root) = std::env::var_os("TERMINAL_EVIDENCE_DIR") {
            let out = PathBuf::from(root).join(target);
            std::fs::create_dir_all(&out).unwrap();
            for file in ["entered.json", "sql.jsonl", "same-state-blocked"] {
                std::fs::copy(dir.path().join(file), out.join(file)).unwrap();
            }
            std::fs::write(out.join("visibility.json"), visibility.to_string()).unwrap();
        }
        child.child.kill().unwrap();
        let status = child.child.wait().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9));
        assert!(!dir.path().join("exited").exists());
        assert!(!dir.path().join("ack").exists());
        independent.close().await;
        let cold = f.dispatcher().await;
        let result = cold.recover_terminal().await.unwrap();
        assert!(
            matches!(
                result,
                TerminalDispatchResult::Idle | TerminalDispatchResult::Reconciled { .. }
            ),
            "{target}: {result:?}"
        );
        let (actual, actual_evidence, at): (String, String, Option<String>) =
            sqlx::query_as("SELECT payload,match_evidence,reconciled_at FROM native_finalizations")
                .fetch_one(&f.db.pool)
                .await
                .unwrap();
        assert_eq!(actual, payload);
        assert_eq!(actual_evidence, evidence);
        assert!(at.is_some());
        if target == "T4" {
            assert_eq!(at, reconciled);
        }
        assert_eq!(f.sdk.post_count(), 2, "C cold recovery must not repeat SDK");
        assert!(cold.admit_execution().await.unwrap().is_some());
    }
}

// Authoring gate: actual process death at separate transport boundaries, before
// T2, after confirmed T2/before cleanup journal, and after cleanup/before T4.
// This is distinct from SQL COMMIT-before-ACK and retains actual EVAL bytes.
#[tokio::test]
async fn process_death_before_after_t2_and_before_t4_recovers_without_sdk() {
    for (phase, mode) in [
        ("before_t2", "t_terminal_after_apply"),
        ("after_t2", "t_cleanup_before_journal"),
        ("before_t4", "t_cleanup_after_apply"),
    ] {
        let f = Fixture::start("internal-source").await;
        let proxy = Proxy::start(f.store.config.address, mode);
        let dir = tempfile::tempdir().unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "terminal_completion::process_faults::terminal_commit_child",
                "--nocapture",
                "--test-threads=4",
            ])
            .env("TERMINAL_COMMIT_DIR", dir.path())
            .env("TERMINAL_COMMIT_DB", &f.db.path)
            .env("TERMINAL_COMMIT_ADDRESS", proxy.address.to_string())
            .env("TERMINAL_COMMIT_PASSWORD", &f.store.config.password)
            .env(
                "TERMINAL_COMMIT_KEY",
                f.sdk.dir.path().join("sdk/signing-key"),
            )
            .env("TERMINAL_COMMIT_TARGET", "transport")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut child = Process {
            child,
            result: dir.path().join("ack"),
        };
        proxy.wait_reached().await;
        if mode.ends_with("after_apply") {
            let end = tokio::time::Instant::now() + Duration::from_millis(500);
            while !proxy.after_prepare_time.load(Ordering::SeqCst) {
                assert!(tokio::time::Instant::now() < end);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        assert!(!dir.path().join("ack").exists());
        let receipts = count(&f, "native_finalizations").await;
        assert_eq!(receipts, i64::from(phase != "before_t2"));
        let pending_kind: Option<String> =
            sqlx::query_scalar("SELECT kind FROM native_operation_intents WHERE state='pending'")
                .fetch_optional(&f.db.pool)
                .await
                .unwrap();
        assert_eq!(
            pending_kind.as_deref(),
            if phase == "before_t2" {
                Some("terminal_intent")
            } else if phase == "before_t4" {
                Some("finalize_cleanup")
            } else {
                None
            }
        );
        child.child.kill().unwrap();
        let status = child.child.wait().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9));
        proxy.release.store(true, Ordering::SeqCst);
        let cold = f.dispatcher().await;
        if phase == "after_t2" {
            assert!(
                cold.admit_execution().await.unwrap().is_none(),
                "unreconciled receipt alone must block unrelated A/B admission"
            );
        }
        let out = cold.recover_terminal().await.unwrap();
        assert!(
            matches!(
                out,
                TerminalDispatchResult::Reconciled { .. } | TerminalDispatchResult::Idle
            ),
            "{phase}: {out:?}"
        );
        assert_eq!(f.sdk.post_count(), 2);
        assert_eq!(count(&f, "function_finishes").await, 1);
        let at: Option<String> =
            sqlx::query_scalar("SELECT reconciled_at FROM native_finalizations")
                .fetch_one(&f.db.pool)
                .await
                .unwrap();
        assert!(at.is_some());
        assert!(cold.admit_execution().await.unwrap().is_some());
    }
}

pub(super) fn transport_child(f: &Fixture, proxy: &Proxy, dir: &Path) -> Process {
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "terminal_completion::process_faults::terminal_commit_child",
            "--nocapture",
            "--test-threads=4",
        ])
        .env("TERMINAL_COMMIT_DIR", dir)
        .env("TERMINAL_COMMIT_DB", &f.db.path)
        .env("TERMINAL_COMMIT_ADDRESS", proxy.address.to_string())
        .env("TERMINAL_COMMIT_PASSWORD", &f.store.config.password)
        .env(
            "TERMINAL_COMMIT_KEY",
            f.sdk.dir.path().join("sdk/signing-key"),
        )
        .env("TERMINAL_COMMIT_TARGET", "transport")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    Process {
        child,
        result: dir.join("ack"),
    }
}
