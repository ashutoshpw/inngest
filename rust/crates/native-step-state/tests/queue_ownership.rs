//! Owner-boundary proof: authenticated isolated Valkey with actual native scripts.
//! Existing preparation/schedule tests cannot exercise tuple races or lost queue
//! replies. Fixtures below are literal Go key/effect facts, never native helpers.
use native_step_state::{operation::*, operation_inspect::*, queue::*, schedule::*};
use redis::Commands;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};
struct Store {
    child: Child,
    dir: tempfile::TempDir,
    config: ScheduleStoreConfig,
}
impl Store {
    fn new() -> Self {
        Self::with_config("")
    }
    fn with_config(extra: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let password = uuid::Uuid::new_v4().to_string();
        fs::write(dir.path().join("valkey.conf"),format!("bind 127.0.0.1\nport {}\nprotected-mode yes\nrequirepass {}\nsave \"\"\nappendonly yes\nappendfsync always\ndir {}\nlogfile {}\n{}",address.port(),password,dir.path().display(),dir.path().join("valkey.log").display(),extra)).unwrap();
        let bin = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
            });
        let child = Command::new(bin)
            .arg(dir.path().join("valkey.conf"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("set NATIVE_SCHEDULE_VALKEY to a local Valkey 8.0.11 binary");
        let store = Self {
            child,
            dir,
            config: ScheduleStoreConfig {
                address,
                password,
                username: None,
                uri: None,
            },
        };
        let start = Instant::now();
        while store.connection_result().is_err() {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "isolated Valkey failed to start"
            );
            thread::sleep(Duration::from_millis(10));
        }
        store
    }
    fn connection_result(&self) -> redis::RedisResult<redis::Connection> {
        let mut settings = redis::RedisConnectionInfo::default()
            .set_password(&self.config.password)
            .set_skip_set_lib_name();
        if let Some(user) = &self.config.username {
            settings = settings.set_username(user);
        }
        use redis::IntoConnectionInfo;
        let info = (
            self.config.address.ip().to_string(),
            self.config.address.port(),
        )
            .into_connection_info()?
            .set_redis_settings(settings);
        redis::Client::open(info)?.get_connection()
    }
    fn connection(&self) -> redis::Connection {
        self.connection_result().unwrap()
    }
    fn policy(&self) -> DiskPolicy {
        DiskPolicy(self.dir.path().join("blocked.json"))
    }
}
impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
struct DiskPolicy(PathBuf);
impl BlockingPolicy for DiskPolicy {
    async fn is_blocked(&mut self, _run: &str, _queue: &str) -> Result<bool, ScheduleError> {
        Ok(self.0.exists())
    }
    async fn block(
        &mut self,
        run: &str,
        queue: &str,
        reason: UnknownReason,
    ) -> Result<(), ScheduleError> {
        fs::write(
            &self.0,
            serde_json::to_vec(&json!({"run":run,"queue":queue,"reason":format!("{reason:?}")}))
                .unwrap(),
        )
        .map_err(|_| ScheduleError::Blocked)
    }
}
fn source() -> ScheduleSourceV1 {
    ScheduleSourceV1::from_bytes(&serde_json::to_vec(&json!({"v":1,"identity":{"runId":"01HF7YAT000000000000000001","functionId":"00000000-0000-0000-0000-000000000001","accountId":"00000000-0000-4000-a000-000000000000","envId":"00000000-0000-4000-b000-000000000000","appId":"00000000-0000-4000-c000-000000000000"},"internal_event_id":"01HF7YAT000000000000000002","function":{"version":1,"name":"test","slug":"test/function","step_id":"step","step_name":"step","step_uri":"http://127.0.0.1:9999/step","retries":3},"event":{"id":"external/<>&\u{2028}-id","name":"test/schedule","data":{"html":"<>&/\u{2028}","integer":9007199254740993_u64,"small":1e-7,"large":1e21,"whole":1.0},"ts":1700000000000_i64,"user":{}},"received_at_ms":1700000000000_i64,"scheduled_at_ms":1700000000000_i64})).unwrap()).unwrap()
}
fn witness() -> PreparedScheduleV1 {
    prepare(&source(), 1_700_000_000_100).unwrap()
}
fn frame(reader: &mut impl BufRead) -> io::Result<Vec<u8>> {
    let mut first = Vec::new();
    if reader.read_until(b'\n', &mut first)? == 0 {
        return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    if first.first() == Some(&b'*') {
        let count = std::str::from_utf8(&first[1..first.len() - 2])
            .unwrap()
            .parse::<i64>()
            .unwrap();
        for _ in 0..count {
            first.extend(frame(reader)?);
        }
    } else if first.first() == Some(&b'$') {
        let len = std::str::from_utf8(&first[1..first.len() - 2])
            .unwrap()
            .parse::<i64>()
            .unwrap();
        if len >= 0 {
            let pos = first.len();
            first.resize(pos + len as usize + 2, 0);
            reader.read_exact(&mut first[pos..])?;
        }
    }
    Ok(first)
}
fn request_parts(raw: &[u8]) -> Vec<Vec<u8>> {
    let mut r = BufReader::new(raw);
    let mut line = String::new();
    r.read_line(&mut line).unwrap();
    let n = line[1..].trim().parse::<usize>().unwrap();
    let mut parts = vec![];
    for _ in 0..n {
        line.clear();
        r.read_line(&mut line).unwrap();
        let len = line[1..].trim().parse::<usize>().unwrap();
        let mut p = vec![0; len + 2];
        r.read_exact(&mut p).unwrap();
        p.truncate(len);
        parts.push(p);
    }
    parts
}
fn request_bytes(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        write!(&mut out, "${}\r\n", p.len()).unwrap();
        out.extend(p);
        out.extend(b"\r\n");
    }
    out
}
// Literal source facts from redis_state/key_generator.go, queue.go:lease/
// ExtendLease, queue_op.go:Requeue and lua/queue/{lease,extendLease,requeue}.
// In particular the scavenger entrypoint is concurrency:sorted (not the role
// lease key queue:scavenger); pointer seconds retain fractional milliseconds.
const GO_KEYS: &str = r#"{
"items":"{queue}:queue:item",
"partitions":"{queue}:partition:item",
"ready":"{queue}:queue:sorted:00000000-0000-0000-0000-000000000001",
"scavenger":"{queue}:concurrency:sorted",
"partition_scavenger":"{queue}:scavenger:00000000-0000-0000-0000-000000000001:sorted",
"global":"{queue}:partition:sorted",
"accounts":"{queue}:accounts:sorted",
"account_partitions":"{queue}:accounts:00000000-0000-4000-a000-000000000000:partition:sorted",
"run_index":"{queue}:idx:run:01HF7YAT000000000000000001",
"status":"{queue}:queue:status:00000000-0000-0000-0000-000000000001:start",
"native":"{estate:01HF7YAT000000000000000001}:native:run:01HF7YAT000000000000000001",
"metadata":"{estate:01HF7YAT000000000000000001}:metadata:01HF7YAT000000000000000001"
}"#;
const FN: &str = "00000000-0000-0000-0000-000000000001";
const ACCOUNT: &str = "00000000-0000-4000-a000-000000000000";
fn key(name: &str) -> String {
    serde_json::from_str::<Value>(GO_KEYS).unwrap()[name]
        .as_str()
        .unwrap()
        .to_owned()
}
fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}
fn snap(c: &mut redis::Connection) -> BTreeMap<String, Value> {
    let keys: Vec<String> = c.keys("*").unwrap();
    keys.into_iter()
        .map(|key| {
            let t: String = redis::cmd("TYPE").arg(&key).query(c).unwrap();
            let value = match t.as_str() {
                "hash" => json!(c.hgetall::<_, BTreeMap<String, String>>(&key).unwrap()),
                "string" => json!(c.get::<_, String>(&key).unwrap()),
                "zset" => json!(
                    c.zrange_withscores::<_, Vec<(String, f64)>>(&key, 0, -1)
                        .unwrap()
                ),
                "list" => json!(c.lrange::<_, Vec<String>>(&key, 0, -1).unwrap()),
                "set" => {
                    let mut values: Vec<String> = c.smembers(&key).unwrap();
                    values.sort();
                    json!(values)
                }
                _ => panic!("unexpected fixture type"),
            };
            (key, value)
        })
        .collect()
}
async fn seed(store: &Store) -> PreparedScheduleV1 {
    let w = witness();
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let envelope = ClaimEnvelope::new(
        uuid::Uuid::new_v4().to_string(),
        client.server_time_ms().await.unwrap() + 30000,
    )
    .unwrap();
    assert_eq!(
        client.apply(&w, &envelope, &mut store.policy()).await,
        ScheduleOutcome::Applied
    );
    fs::write(store.dir.path().join("schedule.json"), w.as_bytes()).unwrap();
    w
}
async fn replay_schedule(store: &Store, w: &PreparedScheduleV1) {
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let envelope = ClaimEnvelope::new(
        uuid::Uuid::new_v4().to_string(),
        client.server_time_ms().await.unwrap() + 30000,
    )
    .unwrap();
    let before = snap(&mut store.connection());
    assert_eq!(
        client.apply(w, &envelope, &mut store.policy()).await,
        ScheduleOutcome::Already {
            phase: "scheduled".into()
        }
    );
    assert_eq!(
        before,
        snap(&mut store.connection()),
        "schedule replay rewrote progressed state"
    );
    assert!(!store.policy().0.exists());
}
fn validated(store: &Store) -> ValidatedSource {
    let bytes = fs::read(store.dir.path().join("schedule.json")).unwrap();
    let sha = format!("{:x}", Sha256::digest(&bytes));
    let witness = PreparedScheduleV1::from_bytes(&bytes, &sha).unwrap();
    let payload = String::from_utf8(source().to_bytes().unwrap()).unwrap();
    let facts = SourceFacts {
        authority: SourceAuthority::Schedule { outbox_id: 1 },
        run_id: [1, 139, 207, 229, 104, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
        source_sha256: format!("{:x}", Sha256::digest(payload.as_bytes())),
        source_payload: payload,
        schedule_sha256: sha,
    };
    ValidatedSource::new(facts, &witness).unwrap()
}
async fn prepared_claim(
    candidate: QueueCandidate,
    store: &Store,
    client: &mut QueueClient,
) -> PreparedQueueOperation {
    client
        .prepare_claim(&validated(store), candidate)
        .await
        .unwrap()
}
async fn prepared_scavenge(
    candidate: QueueCandidate,
    store: &Store,
    client: &mut QueueClient,
) -> PreparedQueueOperation {
    client
        .prepare_scavenge(&validated(store), candidate)
        .await
        .unwrap()
}
async fn claim(
    store: &Store,
    client: &mut QueueClient,
) -> (PreparedQueueOperation, QueueOutcome, OwnerLease) {
    let candidates = client.scan(ScanMode::Ready).await.unwrap();
    assert_eq!(candidates.len(), 1);
    let request = prepared_claim(candidates.into_iter().next().unwrap(), store, client).await;
    let outcome = client.apply(&request, &mut store.policy()).await;
    assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
    let owner = request.owner(&outcome).unwrap();
    (request, outcome, owner)
}
fn item(c: &mut redis::Connection, id: &str) -> Value {
    serde_json::from_str(&c.hget::<_, _, String>(key("items"), id).unwrap()).unwrap()
}
fn score(c: &mut redis::Connection, index: &str, member: &str) -> Option<f64> {
    c.zscore(key(index), member).unwrap()
}

#[test]
fn real_ownership_lifecycle_go_indexes_replay_and_both_renew_scavenge_orders() {
    let store = Store::new();
    let runtime = rt();
    runtime.block_on(async {
        let w=seed(&store).await;
        let mut client=QueueClient::connect(&store.config).await.unwrap();
        let (request,result,owner)=claim(&store,&mut client).await;
        let history_fields = owner.history_item_fields().expect("claim snapshots history fields");
        let state=owner.state();
        assert_eq!(state.epoch,1);
        let mut c=store.connection();
        let leased=item(&mut c,w.item_id());
        assert_eq!(leased["genID"],1); assert_eq!(leased["data"]["atts"],0);
        assert_eq!(history_fields.0, leased["data"]["atts"].as_i64().unwrap());
        assert_eq!(
            history_fields.1,
            Some(uuid::Uuid::parse_str(leased["data"]["groupID"].as_str().unwrap()).unwrap().to_string())
        );
        assert_eq!(leased["leaseID"],state.lease);
        assert_eq!(score(&mut c,"ready",w.item_id()),None);
        assert_eq!(score(&mut c,"partition_scavenger",w.item_id()),Some(state.exp as f64));
        assert_eq!(score(&mut c,"scavenger",FN),Some(state.exp as f64));
        let before=snap(&mut c);
        assert!(matches!(client.apply(&request,&mut store.policy()).await,QueueOutcome::Already(ref r) if matches!(&result,QueueOutcome::Applied(a) if a==r)));
        assert_eq!(before,snap(&mut c));
        assert!(client.authorize_http(&owner,&mut store.policy()).await.unwrap());
        replay_schedule(&store,&w).await;

        let start=client.prepare_mark_started(&owner).await.unwrap();
        let started=client.apply(&start,&mut store.policy()).await;
        assert!(matches!(started,QueueOutcome::Applied(_)),"{started:?}");
        let started_owner = start.owner(&started).unwrap();
        assert_eq!(started_owner.history_item_fields(), Some(history_fields.clone()));
        let original_sat: String=c.hget(key("metadata"),"sat").unwrap();
        assert!(original_sat.parse::<i64>().unwrap()>0);
        let metadata_before: BTreeMap<String,String>=c.hgetall(key("metadata")).unwrap();
        replay_schedule(&store,&w).await;

        // Capture the actual old lease before renewal. Renewal wins first;
        // this scavenger snapshot is refused despite a later deadline.
        assert!(client.scan(ScanMode::Expired).await.unwrap().is_empty());
        let renewal=client.prepare_renew(&owner).await.unwrap();
        let renewed=client.apply(&renewal,&mut store.policy()).await;
        assert!(matches!(renewed,QueueOutcome::Applied(_)),"{renewed:?}");
        let next=renewal.owner(&renewed).unwrap();
        assert_eq!(next.history_item_fields(), Some(history_fields));
        assert_ne!(next.state().tok,state.tok); assert_ne!(next.state().lease,state.lease);
        assert_eq!(next.state().epoch,1);
        assert!(!client.authorize_http(&owner,&mut store.policy()).await.unwrap());
        assert!(client.authorize_http(&next,&mut store.policy()).await.unwrap());
        assert!(matches!(client.prepare_mark_started(&owner).await, Err(PrepareError::Rejected(PreparationRejection::Stale))));
        assert!(client.scan(ScanMode::Expired).await.unwrap().is_empty());
        replay_schedule(&store,&w).await;

        // Real server expiry, not a manufactured owner receipt or host clock.
        let wait=(next.state().exp-client.server_time_ms().await.unwrap()+20).max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        assert!(!client.authorize_http(&next,&mut store.policy()).await.unwrap());
        assert_eq!(client.apply(&renewal,&mut store.policy()).await,QueueOutcome::Already(match renewed { QueueOutcome::Applied(r)=>r,_=>unreachable!() }));
        let expired=client.scan(ScanMode::Expired).await.unwrap(); assert_eq!(expired.len(),1);
        let scavenge=prepared_scavenge(expired.into_iter().next().unwrap(), &store, &mut client).await;
        let requeued=client.apply(&scavenge,&mut store.policy()).await;
        assert!(matches!(requeued,QueueOutcome::Applied(_)),"{requeued:?}");
        assert!(matches!(client.prepare_renew(&next).await, Err(PrepareError::Rejected(PreparationRejection::Stale | PreparationRejection::Deadline))));
        let requeued_item=item(&mut c,w.item_id());
        assert_eq!(requeued_item["genID"],2); assert_eq!(requeued_item["sc"],1);
        assert_eq!(requeued_item["data"]["atts"],0,"scavenging consumed user attempt");
        assert!(requeued_item.get("leaseID").is_none()); assert!(requeued_item.get("pt").is_none());
        let at=requeued_item["at"].as_i64().unwrap();
        assert_eq!(requeued_item["wt"],at); assert_eq!(requeued_item["eat"],at);
        assert_eq!(score(&mut c,"ready",w.item_id()),Some(at as f64));
        assert_eq!(score(&mut c,"run_index",w.item_id()),Some(at as f64));
        assert_eq!(score(&mut c,"status",w.item_id()),Some(at as f64));
        for (index,member) in [("global",FN),("account_partitions",FN),("accounts",ACCOUNT)] { assert_eq!(score(&mut c,index,member),Some(at as f64/1000.0)); }
        assert_eq!(score(&mut c,"partition_scavenger",w.item_id()),None);
        assert_eq!(score(&mut c,"scavenger",FN),None);
        replay_schedule(&store,&w).await;
        let (_,_,takeover)=claim(&store,&mut client).await;
        assert_eq!(takeover.state().epoch,2);
        let preserve_request=client.prepare_mark_started(&takeover).await.unwrap();
        let preserve=client.apply(&preserve_request,&mut store.policy()).await;
        assert!(matches!(preserve,QueueOutcome::Applied(_)));
        assert_eq!(metadata_before,c.hgetall::<_,BTreeMap<String,String>>(key("metadata")).unwrap(),"first started time or unrelated metadata changed");
        replay_schedule(&store,&w).await;
        let before=snap(&mut c);
        assert!(matches!(client.apply(&request,&mut store.policy()).await,QueueOutcome::Already(_)));
        assert!(!client.authorize_http(&owner,&mut store.policy()).await.unwrap());
        assert_eq!(before,snap(&mut c));
    });
}
#[derive(Clone)]
enum Fault {
    DropAck,
    MalformedReply,
    MalformedCleanupBinding,
    PostWriteAt(&'static str),
    Hold(std::sync::Arc<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>),
    DifferentDigest,
    AlterExpected(&'static str, Value),
}
struct Relay {
    address: SocketAddr,
    sent: std::sync::mpsc::Receiver<Vec<u8>>,
    reply: std::sync::mpsc::Receiver<Vec<u8>>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Relay {
    fn new(upstream: SocketAddr, fault: Fault) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (tx, reply) = std::sync::mpsc::channel();
        let (sent_tx, sent) = std::sync::mpsc::channel();
        let thread = thread::spawn(move || {
            let (mut down, _) = listener.accept().unwrap();
            down.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut input = BufReader::new(down.try_clone().unwrap());
            let mut up = TcpStream::connect(upstream).unwrap();
            up.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut responses = BufReader::new(up.try_clone().unwrap());
            while let Ok(mut raw) = frame(&mut input) {
                let mut parts = request_parts(&raw);
                let eval = parts[0] == b"EVAL";
                if eval {
                    match &fault {
                        Fault::PostWriteAt(_) => {
                            let script = String::from_utf8(parts[1].clone()).unwrap();
                            let marker = match &fault {
                                Fault::PostWriteAt(marker) => *marker,
                                _ => "redis.call('HSET',KEYS[2],itemid,newraw)",
                            };
                            assert!(script.contains(marker));
                            parts[1] = script
                                .replacen(
                                    marker,
                                    &format!("{marker}\nerror('unexpected postwrite fault')"),
                                    1,
                                )
                                .into_bytes();
                            raw = request_bytes(&parts);
                        }
                        Fault::AlterExpected(field, value) => {
                            let mut witness: Value = serde_json::from_slice(&parts[16]).unwrap();
                            let mut mutation: Value = serde_json::from_str(
                                witness["semantic"]["mutation"].as_str().unwrap(),
                            )
                            .unwrap();
                            mutation["expected"][field] = value.clone();
                            witness["semantic"]["expected_owner"] =
                                json!(mutation["expected"].to_string());
                            witness["semantic"]["mutation"] = json!(mutation.to_string());
                            parts[16] = serde_json::to_vec(&witness).unwrap();
                            raw = request_bytes(&parts);
                        }
                        Fault::MalformedCleanupBinding => {
                            let key_count = std::str::from_utf8(&parts[2])
                                .unwrap()
                                .parse::<usize>()
                                .unwrap();
                            let index = 3 + key_count;
                            let mut envelope: Value =
                                serde_json::from_slice(&parts[index]).unwrap();
                            let mut mutation: Value = serde_json::from_str(
                                envelope["semantic"]["mutation"].as_str().unwrap(),
                            )
                            .unwrap();
                            let binding_raw =
                                format!("{} ", mutation["cleanup"]["binding"].as_str().unwrap());
                            mutation["cleanup"]["binding"] = json!(binding_raw);
                            mutation["cleanup"]["sha256"] =
                                json!(format!("{:x}", Sha256::digest(binding_raw.as_bytes())));
                            envelope["semantic"]["mutation"] = json!(mutation.to_string());
                            parts[index] = serde_json::to_vec(&envelope).unwrap();
                            raw = request_bytes(&parts);
                        }
                        Fault::DifferentDigest => {
                            parts[17] = vec![b'0'; 64];
                            raw = request_bytes(&parts);
                        }
                        Fault::Hold(release) => {
                            release
                                .lock()
                                .unwrap()
                                .recv_timeout(Duration::from_secs(45))
                                .unwrap();
                        }
                        Fault::DropAck | Fault::MalformedReply => {}
                    }
                }
                if eval {
                    sent_tx.send(raw.clone()).unwrap();
                }
                up.write_all(&raw).unwrap();
                let response = frame(&mut responses).unwrap();
                if eval {
                    tx.send(response.clone()).unwrap();
                    if matches!(fault, Fault::DropAck) {
                        break;
                    }
                    if matches!(fault, Fault::MalformedReply) {
                        let _ = down.write_all(b"*1\r\n$5\r\nBOGUS\r\n");
                        break;
                    }
                }
                let _ = down.write_all(&response);
                if eval {
                    break;
                }
            }
        });
        Self {
            address,
            sent,
            reply,
            thread: Some(thread),
        }
    }
    async fn client(&self, store: &Store) -> QueueClient {
        QueueClient::connect(&ScheduleStoreConfig {
            address: self.address,
            username: None,
            password: store.config.password.clone(),
            uri: None,
        })
        .await
        .unwrap()
    }
    fn sent(&self) -> Vec<Vec<u8>> {
        request_parts(&self.sent.recv_timeout(Duration::from_secs(5)).unwrap())
    }
    fn observed(&self) -> Vec<u8> {
        self.reply.recv_timeout(Duration::from_secs(5)).unwrap()
    }
}
impl Drop for Relay {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

#[test]
fn lost_claim_and_renew_replies_reconcile_exact_operations_without_granting_old_authority() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
        let competing = prepared_claim(candidate.clone(), &store, &mut client).await;
        let request = prepared_claim(candidate, &store, &mut client).await;
        let relay = Relay::new(store.config.address, Fault::DropAck);
        let mut lost = relay.client(&store).await;
        assert_eq!(
            lost.apply(&request, &mut store.policy()).await,
            QueueOutcome::Unknown {
                reason: UnknownReason::Transport
            }
        );
        assert!(String::from_utf8_lossy(&relay.observed()).contains("APPLIED"));
        let sent = relay.sent();
        assert_eq!(sent[16], request.as_bytes());
        assert_eq!(sent[17], request.digest().as_bytes());
        let loaded =
            StoredOperation::from_bytes(&sent[16], std::str::from_utf8(&sent[17]).unwrap())
                .unwrap();
        let before_read = dumps(&mut store.connection());
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        let proof = match inspector.inspect_operation(&loaded).await.unwrap() {
            OperationInspection::Proven(p) => p,
            _ => panic!("lost ACK was not positively proven"),
        };
        assert_eq!(proof.operation(), request.stored());
        assert!(proof.observed_at_ms() < request.stored().envelope().send_deadline_ms);
        let receipt: Value = serde_json::from_str(
            &store
                .connection()
                .hget::<_, _, String>(key("native"), format!("op:{}", request.id()))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            receipt["digest"],
            format!("{:x}", Sha256::digest(&sent[16]))
        );
        assert_eq!(before_read, dumps(&mut store.connection()));
        assert_eq!(
            lost.apply(&request, &mut store.policy()).await,
            QueueOutcome::NotSent,
            "unknown socket was reused"
        );
        assert!(
            !store.policy().0.exists(),
            "transport uncertainty was falsely called partial script error"
        );
        let before = snap(&mut store.connection());
        assert_eq!(
            client.apply(&competing, &mut store.policy()).await,
            QueueOutcome::Stale
        );
        assert_eq!(before, snap(&mut store.connection()));
        let reconciled = client.apply(&request, &mut store.policy()).await;
        assert!(
            matches!(reconciled, QueueOutcome::Already(_)),
            "{reconciled:?}"
        );
        assert_eq!(before, snap(&mut store.connection()));
        let owner = request.owner(&reconciled).unwrap();
        let conflicting = Relay::new(store.config.address, Fault::DifferentDigest);
        let mut conflict_client = conflicting.client(&store).await;
        let before = snap(&mut store.connection());
        assert_eq!(
            conflict_client.apply(&request, &mut store.policy()).await,
            QueueOutcome::Conflict
        );
        conflicting.observed();
        assert_eq!(before, snap(&mut store.connection()));
        assert!(
            client
                .authorize_http(&owner, &mut store.policy())
                .await
                .unwrap()
        );
        let renewal = client.prepare_renew(&owner).await.unwrap();
        let relay = Relay::new(store.config.address, Fault::DropAck);
        let mut lost = relay.client(&store).await;
        assert_eq!(
            lost.apply(&renewal, &mut store.policy()).await,
            QueueOutcome::Unknown {
                reason: UnknownReason::Transport
            }
        );
        assert!(String::from_utf8_lossy(&relay.observed()).contains("APPLIED"));
        assert!(
            !client
                .authorize_http(&owner, &mut store.policy())
                .await
                .unwrap()
        );
        let reconciled = client.apply(&renewal, &mut store.policy()).await;
        assert!(matches!(reconciled, QueueOutcome::Already(_)));
        let current = renewal.owner(&reconciled).unwrap();
        assert!(
            client
                .authorize_http(&current, &mut store.policy())
                .await
                .unwrap()
        );
        assert_ne!(owner.state().tok, current.state().tok);
        let before = dumps(&mut store.connection());
        assert!(matches!(
            inspector.inspect_operation(request.stored()).await.unwrap(),
            OperationInspection::Proven(_)
        ));
        assert!(matches!(
            inspector.inspect_operation(renewal.stored()).await.unwrap(),
            OperationInspection::Proven(_)
        ));
        assert_eq!(before, dumps(&mut store.connection()));
    });
}

#[test]
fn every_live_owner_tuple_field_is_required_before_metadata_mutation() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, owner) = claim(&store, &mut client).await;
        for (field, value) in [
            ("epoch", json!(2)),
            ("tok", json!(uuid::Uuid::new_v4().to_string())),
            ("lease", json!("01HF7YAT000000000000000099")),
            ("exp", json!(owner.state().exp - 1)),
            ("cur", json!("different")),
            ("phase", json!("finalizing")),
        ] {
            let before = snap(&mut store.connection());
            let relay = Relay::new(store.config.address, Fault::AlterExpected(field, value));
            let mut adversary = relay.client(&store).await;
            let result = adversary
                .apply(
                    &client.prepare_mark_started(&owner).await.unwrap(),
                    &mut store.policy(),
                )
                .await;
            assert!(
                matches!(result, QueueOutcome::Stale | QueueOutcome::Preflight),
                "{field}: {result:?}"
            );
            relay.observed();
            assert_eq!(
                before,
                snap(&mut store.connection()),
                "{field} bypassed tuple fence"
            );
        }
    });
}

#[test]
fn all_accessed_key_types_and_partition_decode_fail_before_first_write() {
    // Production claims supply explicit keys. Literal fixture facts ensure
    // wrong optional/index types cannot be hidden behind an enqueue-only test.
    for name in [
        "items",
        "partitions",
        "ready",
        "scavenger",
        "partition_scavenger",
        "global",
        "accounts",
        "account_partitions",
        "run_index",
        "status",
        "native",
        "metadata",
        "peek",
        "bad_partition",
        "fractional_partition",
        "exponent_partition",
        "leadingzero_partition",
        "duplicate_partition",
    ] {
        let store = Store::new();
        rt().block_on(async {
            let w = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let candidate=client.scan(ScanMode::Ready).await.unwrap().remove(0);
            let request=prepared_claim(candidate.clone(),&store,&mut client).await;
            let mut c = store.connection();
            if name == "bad_partition" {
                let _: usize = c.hset(key("partitions"), FN, "{").unwrap();
            } else if name.ends_with("_partition") {
                let force = match name { "fractional_partition" => "1.0", "exponent_partition" => "1e0", "leadingzero_partition" => "01", _ => "0" };
                let duplicate = if name == "duplicate_partition" { r#", "la\u0073t": 0"# } else { "" };
                let raw = format!(r#"{{"id":"{FN}","wid":"{FN}","aID":"{ACCOUNT}","last":0,"forceAtMS":{force}{duplicate}}}"#);
                let _: usize = c.hset(key("partitions"), FN, raw).unwrap();
            } else {
                let k = if name == "peek" {
                    format!("{{queue}}:queue:item:peek:{}", w.item_id())
                } else {
                    key(name)
                };
                let _: usize = c.del(&k).unwrap();
                if name == "peek" {
                    let _: usize = c.hset(&k, "wrong", "type").unwrap();
                } else {
                    let _: () = c.set(&k, "wrong-type").unwrap();
                }
            }
            let before = snap(&mut c);
            if name.ends_with("_partition") {
                let prepared=client.prepare_claim(&validated(&store),candidate).await;
                if matches!(name,"fractional_partition"|"exponent_partition"|"duplicate_partition"|"leadingzero_partition") {
                    assert!(matches!(prepared,Err(PrepareError::Rejected(PreparationRejection::Preflight))),"{name}");
                } else {
                    assert!(matches!(prepared,Err(PrepareError::Rejected(PreparationRejection::InvariantHalt))),"{name}");
                }
                assert_eq!(before,snap(&mut c),"lexical preparation wrote effects: {name}");
            }
            let outcome=client.apply(&request,&mut store.policy()).await;
            assert_eq!(outcome,QueueOutcome::InvariantHalt,"{name}");
            assert_eq!(before,snap(&mut c),"{name} had partial effects");
            assert!(store.policy().0.exists());
            assert_eq!(client.apply(&request,&mut store.policy()).await,QueueOutcome::Blocked);

        });
    }
}

#[test]
fn postwrite_error_is_unknown_and_persistent_shared_policy_stops_fresh_clients() {
    for marker in [
        "redis.call('HSET',KEYS[2],itemid,newraw)",
        "redis.call('ZREM',KEYS[4],itemid)",
        "redis.call('ZADD',KEYS[6],next.exp,itemid)",
        "redis.call('HSET',KEYS[13],'sat',decimal(started))",
    ] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            let w = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let is_started = marker.contains("KEYS[13]");
            let request = if is_started {
                let (_, _, owner) = claim(&store, &mut client).await;
                client.prepare_mark_started(&owner).await.unwrap()
            } else {
                prepared_claim(
                    client.scan(ScanMode::Ready).await.unwrap().remove(0),
                    &store,
                    &mut client,
                )
                .await
            };
            let before = snap(&mut store.connection());
            let relay = Relay::new(store.config.address, Fault::PostWriteAt(marker));
            let mut faulty = relay.client(&store).await;
            assert_eq!(
                faulty.apply(&request, &mut store.policy()).await,
                QueueOutcome::Unknown {
                    reason: UnknownReason::ScriptError
                }
            );
            assert!(
                String::from_utf8_lossy(&relay.observed()).contains("unexpected postwrite fault")
            );
            let after = snap(&mut store.connection());
            assert_ne!(before, after, "test fault did not reach a real write");
            assert!(
                item(&mut store.connection(), w.item_id())
                    .get("leaseID")
                    .is_some()
            );
            let epoch: String = store.connection().hget(key("native"), "epoch").unwrap();
            assert_eq!(
                epoch,
                if is_started { "1" } else { "0" },
                "fixture accidentally wrote a complete operation"
            );
            let receipt: Option<String> = store
                .connection()
                .hget(key("native"), format!("op:{}", request.id()))
                .unwrap();
            assert!(receipt.is_none());
            let before_inspect = dumps(&mut store.connection());
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(
                matches!(
                    inspector.inspect_operation(request.stored()).await.unwrap(),
                    OperationInspection::Uncertain
                ),
                "{marker}"
            );
            assert_eq!(before_inspect, dumps(&mut store.connection()));
            if marker.contains("ZREM") || marker.contains("ZADD") {
                assert!(client.scan(ScanMode::Ready).await.unwrap().is_empty());
                assert!(client.scan(ScanMode::Expired).await.unwrap().is_empty());
            }

            let mut fresh = QueueClient::connect(&store.config).await.unwrap();
            assert_eq!(
                fresh.apply(&request, &mut store.policy()).await,
                QueueOutcome::Blocked
            );
            assert_eq!(after, snap(&mut store.connection()));
            let mut schedule = ScheduleClient::connect(&store.config).await.unwrap();
            let envelope = ClaimEnvelope::new(
                uuid::Uuid::new_v4().to_string(),
                schedule.server_time_ms().await.unwrap() + 30000,
            )
            .unwrap();
            assert_eq!(
                schedule.apply(&w, &envelope, &mut store.policy()).await,
                ScheduleOutcome::Blocked
            );
        });
    }
}

#[test]
fn native_scan_skips_foreign_ready_and_expired_work_without_mutation_and_is_bounded() {
    let store = Store::new();
    rt().block_on(async {
        let w = seed(&store).await;
        let mut c = store.connection();
        let raw: String = c.hget(key("items"), w.item_id()).unwrap();
        let mut foreign: Value = serde_json::from_str(&raw).unwrap();
        foreign["data"]["identifier"]["runID"] = json!("01HF7YAT000000000000000099");
        let now: i64 = {
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            client.server_time_ms().await.unwrap()
        };
        for i in 0..40 {
            let id = format!("foreign{i:02}");
            foreign["id"] = json!(id);
            let _: usize = c
                .hset(key("items"), &id, serde_json::to_string(&foreign).unwrap())
                .unwrap();
            let _: usize = c.zadd(key("ready"), &id, 1).unwrap();
            let _: usize = c.zadd(key("partition_scavenger"), &id, 1).unwrap();
        }
        let _: usize = c.zadd(key("scavenger"), FN, now - 1).unwrap();
        let before = snap(&mut c);
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        assert!(
            client.scan(ScanMode::Ready).await.unwrap().is_empty(),
            "scan traversed beyond 32-item budget"
        );
        assert!(client.scan(ScanMode::Expired).await.unwrap().is_empty());
        assert_eq!(before, snap(&mut c));
        let _: usize = c
            .hset(key("items"), "foreign00", "x".repeat(262145))
            .unwrap();
        let oversized = snap(&mut c);
        assert!(matches!(
            client.scan(ScanMode::Ready).await,
            Err(ScheduleError::InvalidWitness)
        ));
        assert_eq!(oversized, snap(&mut c));
    });
}

#[test]
fn a_ready_scan_pages_past_more_than_one_batch_of_empty_partitions() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut c = store.connection();
        // 40 due partitions with no items sort ahead of the real one and used
        // to fill the single partition page, hiding it.
        for i in 0..40 {
            let stale = format!("00000000-0000-4000-8000-0000000000{i:02}");
            let _: usize = c.zadd(key("global"), &stale, 1).unwrap();
        }
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        assert_eq!(client.scan(ScanMode::Ready).await.unwrap().len(), 1);
    });
}

#[test]
fn schedule_replay_requires_real_lineage_and_fresh_mutation_requires_matching_effects() {
    for corruption in ["digest", "state", "missing", "item_effects"] {
        let store = Store::new();
        rt().block_on(async {
            let w = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (request, _, owner) = claim(&store, &mut client).await;
            let next = client.prepare_renew(&owner).await.unwrap();
            replay_schedule(&store, &w).await;
            let mut c = store.connection();
            let field = format!("op:{}", request.id());
            if corruption == "missing" {
                let _: usize = c.hdel(key("native"), &field).unwrap();
            } else if corruption == "item_effects" {
                let _: usize = c.zadd(key("ready"), w.item_id(), 1).unwrap();
            } else {
                let raw: String = c.hget(key("native"), &field).unwrap();
                let mut receipt: Value = serde_json::from_str(&raw).unwrap();
                if corruption == "digest" {
                    receipt["digest"] = json!("not-a-digest");
                } else {
                    receipt["result"]["state"]["epoch"] = json!(77);
                }
                let _: usize = c
                    .hset(
                        key("native"),
                        &field,
                        serde_json::to_string(&receipt).unwrap(),
                    )
                    .unwrap();
            }
            let before = snap(&mut c);
            if corruption == "item_effects" {
                assert_eq!(
                    client.apply(&next, &mut store.policy()).await,
                    QueueOutcome::InvariantHalt
                );
            } else {
                let mut schedule = ScheduleClient::connect(&store.config).await.unwrap();
                let envelope = ClaimEnvelope::new(
                    uuid::Uuid::new_v4().to_string(),
                    schedule.server_time_ms().await.unwrap() + 30000,
                )
                .unwrap();
                assert_eq!(
                    schedule.apply(&w, &envelope, &mut store.policy()).await,
                    ScheduleOutcome::InvariantHalt,
                    "{corruption}"
                );
            }
            assert_eq!(before, snap(&mut c));
            assert!(store.policy().0.exists());
        });
    }
}
#[test]
fn discovered_snapshot_cannot_claim_missing_foreign_future_or_replaced_initial_lineage() {
    for changed in [
        "missing_native",
        "foreign_native",
        "future_score",
        "initial_lineage",
        "bad_started",
    ] {
        let store = Store::new();
        rt().block_on(async {
            let w = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let request = prepared_claim(
                client.scan(ScanMode::Ready).await.unwrap().remove(0),
                &store,
                &mut client,
            )
            .await;
            let mut c = store.connection();
            let expected = match changed {
                "missing_native" => {
                    let _: usize = c.del(key("native")).unwrap();
                    QueueOutcome::NoRecord
                }
                "foreign_native" => {
                    let _: usize = c
                        .hset(key("native"), "app", uuid::Uuid::new_v4().to_string())
                        .unwrap();
                    QueueOutcome::Foreign
                }
                "future_score" => {
                    let _: usize = c
                        .zadd(
                            key("ready"),
                            w.item_id(),
                            client.server_time_ms().await.unwrap() + 60000,
                        )
                        .unwrap();
                    QueueOutcome::InvariantHalt
                }
                "bad_started" => {
                    let _: usize = c.hset(key("metadata"), "sat", "1").unwrap();
                    QueueOutcome::InvariantHalt
                }
                "initial_lineage" => {
                    let _: usize = c
                        .hset(
                            key("native"),
                            "item_sha1",
                            "0000000000000000000000000000000000000000",
                        )
                        .unwrap();
                    QueueOutcome::InvariantHalt
                }
                _ => unreachable!(),
            };
            let before = snap(&mut c);
            assert_eq!(
                client.apply(&request, &mut store.policy()).await,
                expected,
                "{changed}"
            );
            assert_eq!(before, snap(&mut c));
        });
    }
}

#[test]
fn mark_started_uses_go_empty_field_rules_and_preserves_request_metadata() {
    for original in [
        None,
        Some(""),
        Some("0"),
        Some("0.0"),
        Some("preserve-real-start"),
    ] {
        let store = Store::new();
        rt().block_on(async {
            seed(&store).await;
            let mut c = store.connection();
            match original {
                Some("preserve-real-start") => {}
                Some(value) => {
                    let _: usize = c.hset(key("metadata"), "sat", value).unwrap();
                }
                None => {
                    let _: usize = c.hdel(key("metadata"), "sat").unwrap();
                }
            }
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, _, mut owner) = claim(&store, &mut client).await;
            let mut preserved = None;
            if original == Some("preserve-real-start") {
                let first = client.prepare_mark_started(&owner).await.unwrap();
                let outcome = client.apply(&first, &mut store.policy()).await;
                owner = first.owner(&outcome).unwrap();
                preserved = Some(c.hget::<_, _, String>(key("metadata"), "sat").unwrap());
            }
            let mut before: BTreeMap<String, String> = c.hgetall(key("metadata")).unwrap();
            before.remove("sat");
            let request = client.prepare_mark_started(&owner).await.unwrap();
            let result = client.apply(&request, &mut store.policy()).await;
            assert!(
                matches!(result, QueueOutcome::Applied(_)),
                "{original:?}: {result:?}"
            );
            let mut after: BTreeMap<String, String> = c.hgetall(key("metadata")).unwrap();
            let sat = after.remove("sat").unwrap();
            assert!(sat.parse::<i64>().unwrap() > 0);
            if let Some(preserved) = preserved {
                assert_eq!(sat, preserved);
            }
            assert_eq!(after, before);
            let snapshot = snap(&mut c);
            assert!(matches!(
                client.apply(&request, &mut store.policy()).await,
                QueueOutcome::Already(_)
            ));
            assert_eq!(snapshot, snap(&mut c));
        });
    }
}

// Fresh operations must reconcile against the latest real committed result,
// rather than turning unreceipted item/metadata changes into a new receipt.
#[test]
fn fresh_operations_and_http_refuse_unreceipted_effects_and_persist_the_block() {
    let mut failures = vec![];
    for (kind, change) in [
        ("renew", "attempt"),
        ("mark_started", "version"),
        ("renew", "lexical_generation"),
        ("mark_started", "first_start"),
        ("scavenge", "attempt"),
        ("renew", "generation"),
        ("renew", "started_after_start"),
        ("authorize", "attempt"),
        ("renew", "metadata_version"),
        ("mark_started", "metadata_event"),
        ("authorize", "metadata_events"),
    ] {
        let store = Store::new();
        rt().block_on(async {
            let w = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, _, mut owner) = claim(&store, &mut client).await;
            if change == "started_after_start" {
                let start = client.prepare_mark_started(&owner).await.unwrap();
                let result = client.apply(&start, &mut store.policy()).await;
                owner = start.owner(&result).unwrap();
            }
            let request = match kind {
                "scavenge" => {
                    let wait = (owner.state().exp - client.server_time_ms().await.unwrap() + 20)
                        .max(0) as u64;
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                    prepared_scavenge(
                        client.scan(ScanMode::Expired).await.unwrap().remove(0),
                        &store,
                        &mut client,
                    )
                    .await
                }
                "mark_started" => client.prepare_mark_started(&owner).await.unwrap(),
                _ => client.prepare_renew(&owner).await.unwrap(),
            };
            let mut c = store.connection();
            let raw: String = c.hget(key("items"), w.item_id()).unwrap();
            if matches!(change, "first_start" | "started_after_start") {
                let _: usize = c.hset(key("metadata"), "sat", "1700000000001").unwrap();
            } else if change.starts_with("metadata_") {
                let raw: String = c.hget(key("metadata"), "id").unwrap();
                let mut ident: Value = serde_json::from_str(&raw).unwrap();
                match change {
                    "metadata_version" => ident["wv"] = json!(2),
                    "metadata_event" => ident["evtID"] = json!("01HF7YAT000000000000000003"),
                    "metadata_events" => ident["eventIDs"] = json!(["01HF7YAT000000000000000003"]),
                    _ => unreachable!(),
                }
                let _: usize = c.hset(key("metadata"), "id", ident.to_string()).unwrap();
            } else {
                let mutated = if change == "lexical_generation" {
                    // Actual Go QueueItem decoder rejects 1.0 for genID; cjson
                    // alone loses this spelling, so compare the raw effect hash.
                    raw.replacen("\"genID\":1", "\"genID\":1.0", 1)
                } else {
                    let mut value: Value = serde_json::from_str(&raw).unwrap();
                    match change {
                        "attempt" => value["data"]["atts"] = json!(7),
                        "version" => value["data"]["identifier"]["wv"] = json!(2),
                        "generation" => value["genID"] = json!(99),
                        _ => unreachable!(),
                    }
                    value.to_string()
                };
                assert_ne!(mutated, raw);
                let _: usize = c.hset(key("items"), w.item_id(), mutated).unwrap();
            }
            let before = snap(&mut c);
            if kind == "authorize" {
                let result = client.authorize_http(&owner, &mut store.policy()).await;
                if result != Err(ScheduleError::Blocked) {
                    failures.push(format!("{kind}/{change}: {result:?}"));
                }
            } else {
                let result = client.apply(&request, &mut store.policy()).await;
                if result != QueueOutcome::InvariantHalt {
                    failures.push(format!("{kind}/{change}: {result:?}"));
                }
            }
            if before != snap(&mut c) {
                failures.push(format!("{kind}/{change}: unexpected store writes"));
            }
            if !store.policy().0.exists() {
                failures.push(format!("{kind}/{change}: missing durable block"));
            } else {
                // Fresh connection/policy instance must observe persisted halt.
                let mut fresh = QueueClient::connect(&store.config).await.unwrap();
                assert!(
                    !fresh
                        .authorize_http(&owner, &mut store.policy())
                        .await
                        .unwrap()
                );
                assert_eq!(
                    fresh.apply(&request, &mut store.policy()).await,
                    QueueOutcome::Blocked
                );
            }
        });
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn latest_result_accepts_normalized_empty_start_and_preserves_historical_replay() {
    for empty in [None, Some(""), Some("0"), Some("0.0")] {
        let store = Store::new();
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (old, old_result, owner) = claim(&store, &mut client).await;
            let mut c = store.connection();
            if let Some(value) = empty {
                let _: usize = c.hset(key("metadata"), "sat", value).unwrap();
            } else {
                let _: usize = c.hdel(key("metadata"), "sat").unwrap();
            }
            assert!(
                client
                    .authorize_http(&owner, &mut store.policy())
                    .await
                    .unwrap()
            );
            let start = client.prepare_mark_started(&owner).await.unwrap();
            let started = client.apply(&start, &mut store.policy()).await;
            let current = start.owner(&started).unwrap();
            assert!(
                client
                    .authorize_http(&current, &mut store.policy())
                    .await
                    .unwrap()
            );
            let before = snap(&mut c);
            let expected = match old_result {
                QueueOutcome::Applied(r) => QueueOutcome::Already(r),
                _ => unreachable!(),
            };
            assert_eq!(client.apply(&old, &mut store.policy()).await, expected);
            assert_eq!(before, snap(&mut c));
            let renewal = client.prepare_renew(&current).await.unwrap();
            assert!(matches!(
                client.apply(&renewal, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            assert!(!store.policy().0.exists());
        });
    }
}

// Byte-for-byte store evidence includes every key's Redis serialization. Direct
// malformed metadata setup is test input; schedule/claim/operations stay public.
fn dumps(c: &mut redis::Connection) -> BTreeMap<String, Vec<u8>> {
    let keys: Vec<String> = c.keys("*").unwrap();
    keys.into_iter()
        .map(|key| {
            let raw = redis::cmd("DUMP").arg(&key).query(c).unwrap();
            (key, raw)
        })
        .collect()
}
fn metadata_identifier_cases() -> Vec<Value> {
    serde_json::from_str::<Value>(include_str!(
        "fixtures/queue-metadata-identifier-go-v1.json"
    ))
    .unwrap()["cases"]
        .as_array()
        .unwrap()
        .clone()
}

#[test]
fn metadata_identifier_tokens_refuse_authority_and_mutations_without_changing_store() {
    let mut failures = vec![];
    for case in metadata_identifier_cases()
        .into_iter()
        .filter(|c| c["admitted"] == false)
    {
        for operation in ["authorize", "renew", "mark_started"] {
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            rt().block_on(async {
                seed(&store).await;
                let mut client = QueueClient::connect(&store.config).await.unwrap();
                let (_, _, owner) = claim(&store, &mut client).await;
                let request = if operation == "mark_started" {
                    client.prepare_mark_started(&owner).await.unwrap()
                } else {
                    client.prepare_renew(&owner).await.unwrap()
                };
                let mut c = store.connection();
                let raw = case["raw"].as_str().unwrap();
                let _: usize = c.hset(key("metadata"), "id", raw).unwrap();
                let before = dumps(&mut c);
                let refused = if operation == "authorize" {
                    let result = client.authorize_http(&owner, &mut store.policy()).await;
                    if result != Err(ScheduleError::Blocked) {
                        failures.push(format!("{}/{operation}: {result:?}", case["name"]));
                    }
                    result == Err(ScheduleError::Blocked)
                } else {
                    let result = client.apply(&request, &mut store.policy()).await;
                    if result != QueueOutcome::InvariantHalt {
                        failures.push(format!("{}/{operation}: {result:?}", case["name"]));
                    }
                    result == QueueOutcome::InvariantHalt
                };
                if before != dumps(&mut c) {
                    failures.push(format!("{}/{operation}: changed DUMP", case["name"]));
                }
                if !store.policy().0.exists() {
                    failures.push(format!(
                        "{}/{operation}: missing durable block",
                        case["name"]
                    ));
                }
                if refused && store.policy().0.exists() {
                    let mut fresh = QueueClient::connect(&store.config).await.unwrap();
                    assert!(
                        !fresh
                            .authorize_http(&owner, &mut store.policy())
                            .await
                            .unwrap()
                    );
                    assert_eq!(
                        fresh.apply(&request, &mut store.policy()).await,
                        QueueOutcome::Blocked
                    );
                    assert_eq!(before, dumps(&mut c));
                }
            });
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn go_valid_metadata_integer_controls_preserve_bytes_start_renew_and_history() {
    for case in metadata_identifier_cases()
        .into_iter()
        .filter(|c| c["admitted"] == true)
    {
        assert_eq!(case["go_valid"], true, "{}", case["name"]);
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (claim_request, claim_result, owner) = claim(&store, &mut client).await;
            let mut c = store.connection();
            let raw = case["raw"].as_str().unwrap();
            let _: usize = c.hset(key("metadata"), "id", raw).unwrap();
            if case["name"] == "key_string_delimiters" {
                let before = dumps(&mut c);
                assert_eq!(
                    client.authorize_http(&owner, &mut store.policy()).await,
                    Err(ScheduleError::Blocked)
                );
                assert_eq!(before, dumps(&mut c));
                return;
            }
            assert!(
                client
                    .authorize_http(&owner, &mut store.policy())
                    .await
                    .unwrap(),
                "{}",
                case["name"]
            );
            let start = client.prepare_mark_started(&owner).await.unwrap();
            let started = client.apply(&start, &mut store.policy()).await;
            let current = start
                .owner(&started)
                .unwrap_or_else(|| panic!("{}: {started:?}", case["name"]));
            assert!(matches!(started, QueueOutcome::Applied(ref r) if r.started_at_ms > 0));
            let renewal = client.prepare_renew(&current).await.unwrap();
            let renewed = client.apply(&renewal, &mut store.policy()).await;
            let current = renewal.owner(&renewed).unwrap();
            assert!(
                client
                    .authorize_http(&current, &mut store.policy())
                    .await
                    .unwrap()
            );
            let before = dumps(&mut c);
            assert_eq!(
                client.apply(&claim_request, &mut store.policy()).await,
                match claim_result {
                    QueueOutcome::Applied(r) => QueueOutcome::Already(r),
                    _ => unreachable!(),
                }
            );
            assert_eq!(
                client.apply(&start, &mut store.policy()).await,
                match started {
                    QueueOutcome::Applied(r) => QueueOutcome::Already(r),
                    _ => unreachable!(),
                }
            );
            assert_eq!(before, dumps(&mut c));
            assert_eq!(c.hget::<_, _, String>(key("metadata"), "id").unwrap(), raw);
            assert!(!store.policy().0.exists());
        });
    }
}

#[test]
fn mark_started_receipt_requires_positive_started_time_for_current_and_historical_proof() {
    for operation in ["authorize", "renew", "history"] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, _, owner) = claim(&store, &mut client).await;
            let start = client.prepare_mark_started(&owner).await.unwrap();
            let started = client.apply(&start, &mut store.policy()).await;
            let owner = start.owner(&started).unwrap();
            let renewal = client.prepare_renew(&owner).await.unwrap();
            if operation == "history" {
                assert!(matches!(
                    client.apply(&renewal, &mut store.policy()).await,
                    QueueOutcome::Applied(_)
                ));
            } else {
                assert!(
                    client
                        .authorize_http(&owner, &mut store.policy())
                        .await
                        .unwrap()
                );
            }
            let mut c = store.connection();
            let before = dumps(&mut c);
            assert_eq!(
                client.apply(&start, &mut store.policy()).await,
                match started {
                    QueueOutcome::Applied(r) => QueueOutcome::Already(r),
                    _ => unreachable!(),
                }
            );
            assert_eq!(before, dumps(&mut c));
            assert!(!store.policy().0.exists());
            let field = format!("op:{}", start.id());
            let raw: String = c.hget(key("native"), &field).unwrap();
            let mut receipt: Value = serde_json::from_str(&raw).unwrap();
            assert!(receipt["result"]["started_at_ms"].as_i64().unwrap() > 0);
            receipt["result"]["started_at_ms"] = json!(0);
            let _: usize = c.hset(key("native"), &field, receipt.to_string()).unwrap();
            if operation != "history" {
                // Consistent zero effects cannot make an impossible mark_started
                // proof valid. Otherwise a fresh operation can bless that zero.
                let _: usize = c.hset(key("metadata"), "sat", "0").unwrap();
            }
            let before = dumps(&mut c);
            if operation == "authorize" {
                assert_eq!(
                    client.authorize_http(&owner, &mut store.policy()).await,
                    Err(ScheduleError::Blocked)
                );
            } else {
                let request = if operation == "history" {
                    &start
                } else {
                    &renewal
                };
                assert_eq!(
                    client.apply(request, &mut store.policy()).await,
                    QueueOutcome::InvariantHalt
                );
            }
            assert_eq!(before, dumps(&mut c));
            assert!(store.policy().0.exists());
            let mut fresh = QueueClient::connect(&store.config).await.unwrap();
            assert_eq!(
                fresh.apply(&renewal, &mut store.policy()).await,
                QueueOutcome::Blocked
            );
            assert_eq!(before, dumps(&mut c));
        });
    }
}

// This owner tests the observation catalog, which the earlier ownership-effect
// matrix cannot exercise: missing a dependency could falsely prove no effects.
#[test]
fn atomic_preparation_and_inspection_preserve_bytes_and_cover_all_mutation_dependencies() {
    for changed in [
        "none",
        "latest_receipt",
        "item",
        "partition",
        "id",
        "sat",
        "rv",
        "die",
        "hasAI",
        "owner_absence",
        "last_absence",
        "events_sha1",
        "ready",
        "scavenger",
        "partition_scavenger",
        "global",
        "accounts",
        "account_partitions",
        "run_index",
        "status",
        "ready_head",
        "scav_head",
        "account_head",
        "run_cardinality",
        "peek",
    ] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            let w=seed(&store).await;
            let mut client=QueueClient::connect(&store.config).await.unwrap();
            let candidate=client.scan(ScanMode::Ready).await.unwrap().remove(0);
            let mut c=store.connection();
            let before=dumps(&mut c);
            let request=if changed=="latest_receipt" {
                let initial=client.prepare_claim(&validated(&store),candidate).await.unwrap();
                let outcome=client.apply(&initial,&mut store.policy()).await;
                let owner=initial.owner(&outcome).unwrap();
                let before=dumps(&mut c);
                let request=client.prepare_renew(&owner).await.unwrap();
                assert_eq!(before,dumps(&mut c),"owner preparation wrote bytes");
                request
            } else {
                let request=client.prepare_claim(&validated(&store),candidate).await.unwrap();
                assert_eq!(before,dumps(&mut c),"preparation wrote store bytes");request
            };
            let prestate:Value=serde_json::from_str(&request.stored().envelope().prestate).unwrap();
            assert_eq!(prestate[4],c.hget::<_,_,String>(key("items"),w.item_id()).unwrap());
            assert_eq!(prestate[5],c.hget::<_,_,String>(key("partitions"),FN).unwrap());
            match changed {
                "none"=>{},
                "latest_receipt"=>{let id:String=c.hget(key("native"),"last_op").unwrap();let field=format!("op:{id}");let raw:String=c.hget(key("native"),&field).unwrap();let _:usize=c.hset(key("native"),field,format!("{raw} ")).unwrap();},
                "item"|"partition"=>{
                    let (k,f)=if changed=="item" {(key("items"),w.item_id())}else{(key("partitions"),FN)};
                    let raw:String=c.hget(&k,f).unwrap();let _:usize=c.hset(k,f,format!("{raw} ")).unwrap();
                },
                "id"=>{let raw:String=c.hget(key("metadata"),"id").unwrap();let mut id:Value=serde_json::from_str(&raw).unwrap();id["key"]=json!("changed-key");let _:usize=c.hset(key("metadata"),"id",id.to_string()).unwrap();},
                "sat"|"rv"|"die"|"hasAI"=>{let v=match changed {"sat"=>"", "rv"=>"0", _=>"true"};let _:usize=c.hset(key("metadata"),changed,v).unwrap();},
                "owner_absence"=>{let _:usize=c.hset(key("native"),"tok","").unwrap();},
                "last_absence"=>{let _:usize=c.hset(key("native"),"last_op","").unwrap();},
                "events_sha1"=>{let _:usize=c.hset(key("native"),"events_sha1","0000000000000000000000000000000000000000").unwrap();},
                "ready_head"|"scav_head"|"account_head"|"run_cardinality"=>{
                    let k=match changed {"ready_head"=>"ready","scav_head"=>"partition_scavenger","account_head"=>"account_partitions",_=>"run_index"};
                    let _:usize=c.zadd(key(k),"other-member",1).unwrap();
                },
                "peek"=>{let _:()=c.set(format!("{{queue}}:queue:item:peek:{}",w.item_id()),"").unwrap();},
                name=>{let member=match name {"global"|"account_partitions"|"scavenger"=>FN,"accounts"=>ACCOUNT,_=>w.item_id()};let _:usize=c.zadd(key(name),member,3).unwrap();},
            }
            let before=dumps(&mut c);
            let mut inspector=OperationInspector::connect(&store.config).await.unwrap();
            let result=inspector.inspect_operation(request.stored()).await.unwrap();
            if changed=="none" {assert!(matches!(result,OperationInspection::Wait { until_ms } if until_ms==request.stored().envelope().send_deadline_ms));}
            else {assert!(matches!(result,OperationInspection::Uncertain),"unobserved dependency: {changed}: {result:?}");}
            assert_eq!(before,dumps(&mut c),"inspection wrote bytes: {changed}");
        });
    }
}

#[test]
fn peek_uses_absolute_expiry_and_source_key_drift_is_not_native_authority() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let w = seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
        let mut c = store.connection();
        let peek = format!("{{queue}}:queue:item:peek:{}", w.item_id());
        let _: () = redis::cmd("SET")
            .arg(&peek)
            .arg("original")
            .arg("PXAT")
            .arg(client.server_time_ms().await.unwrap() + 60_000)
            .query(&mut c)
            .unwrap();
        let request = client
            .prepare_claim(&validated(&store), candidate.clone())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        assert!(
            matches!(
                inspector.inspect_operation(request.stored()).await.unwrap(),
                OperationInspection::Wait { .. }
            ),
            "decreasing PTTL leaked into prestate"
        );
        let _: bool = redis::cmd("PEXPIREAT")
            .arg(&peek)
            .arg(client.server_time_ms().await.unwrap() + 90_000)
            .query(&mut c)
            .unwrap();
        assert!(matches!(
            inspector.inspect_operation(request.stored()).await.unwrap(),
            OperationInspection::Uncertain
        ));
        let raw: String = c.hget(key("metadata"), "id").unwrap();
        let mut md: Value = serde_json::from_str(&raw).unwrap();
        md["key"] = json!("foreign-key");
        let _: usize = c.hset(key("metadata"), "id", md.to_string()).unwrap();
        let before = dumps(&mut c);
        assert!(matches!(
            client.prepare_claim(&validated(&store), candidate).await,
            Err(PrepareError::Rejected(PreparationRejection::InvariantHalt))
        ));
        assert_eq!(before, dumps(&mut c));
    });
}

#[test]
fn delayed_send_immutable_deadline_and_carry_replacement_are_bound_to_actual_prestate() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
        let old = client
            .prepare_claim(&validated(&store), candidate.clone())
            .await
            .unwrap();
        let competing = client
            .prepare_claim(&validated(&store), candidate.clone())
            .await
            .unwrap();
        let (release, held) = std::sync::mpsc::channel();
        let relay = Relay::new(
            store.config.address,
            Fault::Hold(std::sync::Arc::new(std::sync::Mutex::new(held))),
        );
        let mut delayed = relay.client(&store).await;
        assert_eq!(
            delayed.apply(&old, &mut store.policy()).await,
            QueueOutcome::Unknown {
                reason: UnknownReason::Transport
            }
        );
        let before = dumps(&mut store.connection());
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        assert!(matches!(
            inspector.inspect_operation(old.stored()).await.unwrap(),
            OperationInspection::Wait { .. }
        ));
        let wait =
            (old.stored().envelope().send_deadline_ms - client.server_time_ms().await.unwrap() + 5)
                .max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
            OperationInspection::UnchangedExpired(p) => p,
            other => panic!("{other:?}"),
        };
        assert_eq!(before, dumps(&mut store.connection()));
        assert!(
            client.prepare_carry(&competing, proof).await.is_err(),
            "proof was rebound to a different operation"
        );
        let proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
            OperationInspection::UnchangedExpired(p) => p,
            _ => unreachable!(),
        };
        let stale_proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
            OperationInspection::UnchangedExpired(p) => p,
            _ => unreachable!(),
        };
        let carry = client.prepare_carry(&old, proof).await.unwrap();
        let new = carry.operation();
        assert_ne!(old.id(), new.id());
        assert_eq!(
            old.stored().envelope().prestate,
            new.stored().envelope().prestate
        );
        assert_eq!(
            old.stored().envelope().semantic,
            new.stored().envelope().semantic
        );
        assert_eq!(
            old.stored().envelope().source,
            new.stored().envelope().source
        );
        assert_eq!(carry.predecessor(), old.stored());
        assert!(
            new.stored().envelope().send_deadline_ms > old.stored().envelope().send_deadline_ms
        );
        assert!(
            matches!(
                client.prepare_claim(&validated(&store), candidate).await,
                Err(PrepareError::Rejected(PreparationRejection::Deadline))
            ),
            "old scanner hint refreshed authority"
        );
        release.send(()).unwrap();
        assert!(String::from_utf8_lossy(&relay.observed()).contains("DEADLINE"));
        let sent = relay.sent();
        assert_eq!(sent[16], old.as_bytes());
        assert_eq!(
            before,
            dumps(&mut store.connection()),
            "delayed expired command wrote effects"
        );
        assert!(matches!(
            client.apply(new, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        assert!(matches!(
            inspector.inspect_operation(new.stored()).await.unwrap(),
            OperationInspection::Proven(_)
        ));
        assert!(
            client.prepare_carry(&old, stale_proof).await.is_err(),
            "stale unchanged proof bypassed a new observation"
        );
        assert!(
            matches!(
                inspector.inspect_operation(old.stored()).await.unwrap(),
                OperationInspection::Uncertain
            ),
            "old result was transplanted to replacement"
        );
    });
}

#[test]
fn expired_owner_intent_retires_only_through_linked_eligible_scavenge() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, owner) = claim(&store, &mut client).await;
        let old = client.prepare_renew(&owner).await.unwrap();
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        assert!(matches!(
            inspector.inspect_operation(old.stored()).await.unwrap(),
            OperationInspection::Wait { .. }
        ));
        assert!(client.scan(ScanMode::Expired).await.unwrap().is_empty());
        let wait = (owner.state().exp - client.server_time_ms().await.unwrap() + 5).max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
            OperationInspection::UnchangedExpired(p) => p,
            _ => unreachable!(),
        };
        assert!(
            client.prepare_carry(&old, proof).await.is_err(),
            "owner-bound result was carried onto new authority"
        );
        let proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
            OperationInspection::UnchangedExpired(p) => p,
            _ => unreachable!(),
        };
        let replacement = client.prepare_retirement(&old, proof).await.unwrap();
        assert_eq!(replacement.predecessor(), old.stored());
        assert_eq!(
            replacement.operation().stored().envelope().kind,
            OperationKind::Scavenge
        );
        assert_eq!(
            replacement.operation().stored().envelope().source,
            old.stored().envelope().source
        );
        assert_eq!(
            replacement.operation().stored().envelope().prestate,
            old.stored().envelope().prestate
        );
        assert!(replacement.observed_at_ms() >= owner.state().exp);
        let result = client
            .apply(replacement.operation(), &mut store.policy())
            .await;
        assert!(matches!(result, QueueOutcome::Applied(_)), "{result:?}");
        assert!(
            old.owner(&result).is_none(),
            "scavenge result transplanted into abandoned renew"
        );
        let (_, _, new_owner) = claim(&store, &mut client).await;
        assert_eq!(new_owner.state().epoch, owner.state().epoch + 1);
        assert_ne!(new_owner.state().tok, owner.state().tok);
        assert!(
            !client
                .authorize_http(&owner, &mut store.policy())
                .await
                .unwrap()
        );
        let before = dumps(&mut store.connection());
        assert!(matches!(
            inspector.inspect_operation(old.stored()).await.unwrap(),
            OperationInspection::Uncertain
        ));
        assert_eq!(before, dumps(&mut store.connection()));
    });
}

#[test]
fn native_preparation_and_inspection_work_with_eval_and_writes_denied_by_real_acl() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let password = uuid::Uuid::new_v4().to_string();
        let mut admin = store.connection();
        let _: () = redis::cmd("ACL")
            .arg("SETUSER")
            .arg("observer")
            .arg("on")
            .arg(format!(">{password}"))
            .arg("~*")
            .arg("+@all")
            .arg("-@write")
            .arg("-eval")
            .arg("-evalsha")
            .query(&mut admin)
            .unwrap();
        let config = ScheduleStoreConfig {
            address: store.config.address,
            password,
            username: Some("observer".into()),
            uri: None,
        };
        let mut observer = QueueClient::connect(&config).await.unwrap();
        let candidate = observer.scan(ScanMode::Ready).await.unwrap().remove(0);
        let before = dumps(&mut admin);
        let operation = observer
            .prepare_claim(&validated(&store), candidate)
            .await
            .unwrap();
        let mut inspector = OperationInspector::connect(&config).await.unwrap();
        assert!(matches!(
            inspector
                .inspect_operation(operation.stored())
                .await
                .unwrap(),
            OperationInspection::Wait { .. }
        ));
        assert_eq!(before, dumps(&mut admin));
        let mut writer = QueueClient::connect(&store.config).await.unwrap();
        assert!(matches!(
            writer.apply(&operation, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let before = dumps(&mut admin);
        assert!(matches!(
            inspector
                .inspect_operation(operation.stored())
                .await
                .unwrap(),
            OperationInspection::Proven(_)
        ));
        assert_eq!(before, dumps(&mut admin));
        // The account is truly unable to use EVAL or HSET. These direct probes
        // make an accidental EVAL substitution fail for the intended boundary.
        let _: () = redis::cmd("AUTH")
            .arg("observer")
            .arg(&config.password)
            .query(&mut admin)
            .unwrap();
        let eval: redis::RedisResult<i64> =
            redis::cmd("EVAL").arg("return 1").arg(0).query(&mut admin);
        let error = eval.unwrap_err();
        assert_eq!(error.code(), Some("NOPERM"), "{error}");
        let write: redis::RedisResult<usize> = admin.hset("forbidden", "field", "value");
        let error = write.unwrap_err();
        assert_eq!(error.code(), Some("NOPERM"), "{error}");
    });
}

#[test]
fn bootstrap_refuses_metadata_advanced_before_the_first_owner_without_effects() {
    for (field, value) in [
        ("sat", "1700000000001"),
        ("rv", "0"),
        ("die", "true"),
        ("hasAI", "true"),
    ] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let mut c = store.connection();
            let _: usize = c.hset(key("metadata"), field, value).unwrap();
            let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
            let before = dumps(&mut c);
            assert!(
                matches!(
                    client.prepare_claim(&validated(&store), candidate).await,
                    Err(PrepareError::Rejected(PreparationRejection::InvariantHalt))
                ),
                "{field}"
            );
            assert_eq!(before, dumps(&mut c));
        });
    }
}

#[test]
fn operation_receipt_result_must_match_immutable_generation_and_started_prestate() {
    let mut failures = vec![];
    for field in ["generation", "started_at_ms"] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (request, _, _) = claim(&store, &mut client).await;
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(matches!(
                inspector.inspect_operation(request.stored()).await.unwrap(),
                OperationInspection::Proven(_)
            ));
            let mut c = store.connection();
            let key = key("native");
            let receipt_field = format!("op:{}", request.id());
            let raw: String = c.hget(&key, &receipt_field).unwrap();
            let mut receipt: Value = serde_json::from_str(&raw).unwrap();
            receipt["result"][field] = if field == "generation" {
                json!(2)
            } else {
                json!(1700000000001_i64)
            };
            let _: usize = c.hset(&key, &receipt_field, receipt.to_string()).unwrap();
            let before = dumps(&mut c);
            if !matches!(
                inspector.inspect_operation(request.stored()).await.unwrap(),
                OperationInspection::Uncertain
            ) {
                failures.push(format!("{field}/proof accepted an impossible result"));
            }
            assert_eq!(before, dumps(&mut c));
            if client.apply(&request, &mut store.policy()).await != QueueOutcome::InvariantHalt {
                failures.push(format!("{field}/replay accepted an impossible result"));
            }
        });
    }
    assert!(failures.is_empty(), "{}", failures.join("; "));
}

// Independent Go score literals exercise the valid distinction hidden by the
// original run-time == scheduled-time fixture. All prestate is factory-observed.
#[test]
fn review_repair_bootstrap_binds_published_go_fifo_score_instead_of_item_at() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/ownership-bootstrap-score-v1.json")).unwrap();
    let mut failures = vec![];
    for case in oracle["cases"].as_array().unwrap() {
        for corrupt in [false, true] {
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            rt().block_on(async {
                let mut src = source();
                assert_eq!(src.identity.run_id, oracle["run_id"].as_str().unwrap());
                src.received_at_ms = case["received_at_ms"].as_i64().unwrap();
                src.scheduled_at_ms = case["scheduled_at_ms"].as_i64().unwrap();
                let w = prepare(&src, case["prepared_at_ms"].as_i64().unwrap()).unwrap();
                let mut schedule = ScheduleClient::connect(&store.config).await.unwrap();
                let envelope = ClaimEnvelope::new(
                    uuid::Uuid::new_v4().to_string(),
                    schedule.server_time_ms().await.unwrap() + 30000,
                )
                .unwrap();
                assert_eq!(
                    schedule.apply(&w, &envelope, &mut store.policy()).await,
                    ScheduleOutcome::Applied
                );
                let witness: Value = serde_json::from_slice(w.as_bytes()).unwrap();
                let initial: Value = serde_json::from_str(w.queue_item()).unwrap();
                let expected = case["expected_score_ms"].as_i64().unwrap();
                assert_eq!(initial["at"], case["expected_at_ms"]);
                assert_eq!(witness["queue_args"][2], expected.to_string());
                let mut c = store.connection();
                for name in ["ready", "run_index", "status"] {
                    assert_eq!(score(&mut c, name, w.item_id()), Some(expected as f64));
                    if corrupt {
                        let _: usize = c.zadd(key(name), w.item_id(), expected + 7).unwrap();
                    }
                }
                let payload = String::from_utf8(src.to_bytes().unwrap()).unwrap();
                let vs = ValidatedSource::new(
                    SourceFacts {
                        authority: SourceAuthority::Schedule { outbox_id: 1 },
                        run_id: [1, 139, 207, 229, 104, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
                        source_sha256: format!("{:x}", Sha256::digest(payload.as_bytes())),
                        source_payload: payload,
                        schedule_sha256: w.digest().to_owned(),
                    },
                    &w,
                )
                .unwrap();
                let mut q = QueueClient::connect(&store.config).await.unwrap();
                let candidate = q.scan(ScanMode::Ready).await.unwrap().remove(0);
                let before = dumps(&mut c);
                let prepared = q.prepare_claim(&vs, candidate).await;
                assert_eq!(before, dumps(&mut c));
                if corrupt {
                    if !matches!(
                        prepared,
                        Err(PrepareError::Rejected(PreparationRejection::InvariantHalt))
                    ) {
                        failures.push(format!(
                            "{}: mutually equal but non-witness scores admitted",
                            case["name"]
                        ));
                    }
                } else {
                    match prepared {
                        Ok(op) => assert!(matches!(
                            q.apply(&op, &mut store.policy()).await,
                            QueueOutcome::Applied(_)
                        )),
                        Err(e) => failures.push(format!(
                            "{}: published score {expected} != item.at {} was refused: {e:?}",
                            case["name"], initial["at"]
                        )),
                    }
                }
            });
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("; "));
}

// Actual generated receipts first survive legitimate ownership progress. Only
// then is one historical output corrupted; no positive proof is manufactured.
#[test]
fn review_repair_historical_mark_hash_and_claim_renew_entropy_bind_immutable_inputs() {
    let mut failures = vec![];
    for case in [
        "mark_zero_hash",
        "mark_other_hash",
        "claim_entropy",
        "renew_entropy",
    ] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (first, _, mut owner) = claim(&store, &mut q).await;
            let target = if case.starts_with("mark") {
                let op = q.prepare_mark_started(&owner).await.unwrap();
                let result = q.apply(&op, &mut store.policy()).await;
                owner = op.owner(&result).unwrap();
                op
            } else if case == "renew_entropy" {
                let op = q.prepare_renew(&owner).await.unwrap();
                let result = q.apply(&op, &mut store.policy()).await;
                owner = op.owner(&result).unwrap();
                op
            } else {
                first
            };
            let advance = q.prepare_renew(&owner).await.unwrap();
            assert!(matches!(
                q.apply(&advance, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let mut c = store.connection();
            assert_ne!(
                c.hget::<_, _, String>(key("native"), "last_op").unwrap(),
                target.id()
            );
            let before = dumps(&mut c);
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(matches!(
                inspector.inspect_operation(target.stored()).await.unwrap(),
                OperationInspection::Proven(_)
            ));
            let historical = q.apply(&target, &mut store.policy()).await;
            assert!(matches!(historical, QueueOutcome::Already(_)));
            assert!(target.owner(&historical).is_some());
            assert!(!q.authorize_http(&owner, &mut store.policy()).await.unwrap());
            assert_eq!(
                before,
                dumps(&mut c),
                "good historical proof wrote mutable state"
            );
            let field = format!("op:{}", target.id());
            let raw: String = c.hget(key("native"), &field).unwrap();
            let mut receipt: Value = serde_json::from_str(&raw).unwrap();
            if case.starts_with("mark") {
                let replacement = if case == "mark_zero_hash" {
                    "0".repeat(40)
                } else {
                    "f".repeat(40)
                };
                assert_ne!(receipt["result"]["item_sha1"], replacement);
                receipt["result"]["item_sha1"] = json!(replacement);
            } else {
                let lease = receipt["result"]["state"]["lease"].as_str().unwrap();
                let changed = if lease.ends_with('0') { '1' } else { '0' };
                receipt["result"]["state"]["lease"] = json!(format!("{}{changed}", &lease[..25]));
            }
            let corrupt_result: OperationResult =
                serde_json::from_value(receipt["result"].clone()).unwrap();
            if target
                .owner(&QueueOutcome::Already(corrupt_result))
                .is_some()
            {
                failures.push(format!(
                    "{case}: Rust accepted impossible historical result"
                ));
            }
            let _: usize = c.hset(key("native"), &field, receipt.to_string()).unwrap();
            let before = dumps(&mut c);
            if !matches!(
                inspector.inspect_operation(target.stored()).await.unwrap(),
                OperationInspection::Uncertain
            ) {
                failures.push(format!(
                    "{case}: inspector accepted impossible historical result"
                ));
            }
            assert_eq!(before, dumps(&mut c));
            if q.apply(&target, &mut store.policy()).await != QueueOutcome::InvariantHalt {
                failures.push(format!(
                    "{case}: replay accepted impossible historical result"
                ));
            }
            assert_eq!(before, dumps(&mut c));
        });
    }
    assert!(failures.is_empty(), "{}", failures.join("; "));
}

// Temporal evidence must describe a possible execution of the real writer.
// Positive proofs below always start with actual generated receipts, followed
// by actual progress. Only negative probes replace historical temporal output.
async fn temporal_history_probes(
    store: &Store,
    q: &mut QueueClient,
    target: &PreparedQueueOperation,
    probes: &[(&str, i64)],
    failures: &mut Vec<String>,
) {
    let mut c = store.connection();
    assert_ne!(
        c.hget::<_, _, String>(key("native"), "last_op").unwrap(),
        target.id()
    );
    let field = format!("op:{}", target.id());
    let original: String = c.hget(key("native"), &field).unwrap();
    let receipt: Value = serde_json::from_str(&original).unwrap();
    eprintln!(
        "temporal original kind={:?} deadline={} receipt={original}",
        target.stored().envelope().kind,
        target.stored().envelope().send_deadline_ms
    );
    let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
    let before = dumps(&mut c);
    let proof = match inspector.inspect_operation(target.stored()).await.unwrap() {
        OperationInspection::Proven(proof) => proof,
        other => panic!("generated historical receipt lost proof: {other:?}"),
    };
    assert_eq!(proof.operation(), target.stored());
    let historical = QueueOutcome::Already(proof.result().clone());
    assert_eq!(q.apply(target, &mut store.policy()).await, historical);
    assert!(target.owner(&historical).is_some());
    assert_eq!(before, dumps(&mut c));
    for &(name, time) in probes {
        let mut changed = receipt.clone();
        if target.stored().envelope().kind == OperationKind::MarkStarted {
            changed["result"]["started_at_ms"] = json!(time);
        } else {
            // Retain every entropy character; prefix/time disagreement must not
            // be the reason these impossible timestamps are refused.
            let lease = receipt["result"]["state"]["lease"].as_str().unwrap();
            let mut prefix = [b'0'; 10];
            let mut value = time;
            for ch in prefix.iter_mut().rev() {
                *ch = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"[(value % 32) as usize];
                value /= 32;
            }
            changed["result"]["state"]["exp"] = json!(time);
            changed["result"]["state"]["lease"] = json!(format!(
                "{}{}",
                String::from_utf8(prefix.to_vec()).unwrap(),
                &lease[10..]
            ));
        }
        let corrupt: OperationResult = serde_json::from_value(changed["result"].clone()).unwrap();
        if target.owner(&QueueOutcome::Already(corrupt)).is_some() {
            failures.push(format!(
                "{name}: Rust accepted impossible temporal result {time}"
            ));
        }
        let _: usize = c.hset(key("native"), &field, changed.to_string()).unwrap();
        let before = dumps(&mut c);
        // Uncertain rather than a Rust InvalidReply also proves the actual Lua
        // inspector refused the receipt independently of Rust validation.
        if !matches!(
            inspector.inspect_operation(target.stored()).await.unwrap(),
            OperationInspection::Uncertain
        ) {
            failures.push(format!(
                "{name}: inspector accepted impossible temporal result {time}"
            ));
        }
        assert_eq!(before, dumps(&mut c), "{name}: inspector wrote");
        let mut policy = DiskPolicy(store.dir.path().join(format!("temporal-{name}.json")));
        if q.apply(target, &mut policy).await != QueueOutcome::InvariantHalt {
            failures.push(format!(
                "{name}: replay accepted impossible temporal result {time}"
            ));
        }
        assert_eq!(before, dumps(&mut c), "{name}: replay wrote");
        let _: usize = c.hset(key("native"), &field, &original).unwrap();
    }
    let before = dumps(&mut c);
    assert!(matches!(
        inspector.inspect_operation(target.stored()).await.unwrap(),
        OperationInspection::Proven(_)
    ));
    assert_eq!(q.apply(target, &mut store.policy()).await, historical);
    assert_eq!(before, dumps(&mut c), "restored real receipt wrote");
    if failures.is_empty() {
        temporal_rust_endpoints(target, proof.result());
    }
}

#[test]
fn temporal_history_claim_and_renew_refuse_impossible_issuance() {
    let mut failures = vec![];
    for kind in [OperationKind::Claim, OperationKind::Renew] {
        for deadline_variant in ["factory", "shorter", "longer_claim", "profile_end_claim"] {
            if kind == OperationKind::Renew && deadline_variant.ends_with("_claim") {
                continue;
            }
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            rt().block_on(async {
                seed(&store).await;
                let mut q = QueueClient::connect(&store.config).await.unwrap();
                let candidate = q.scan(ScanMode::Ready).await.unwrap().remove(0);
                let initial = prepared_claim(candidate, &store, &mut q).await;
                let target = if kind == OperationKind::Renew {
                    let outcome = q.apply(&initial, &mut store.policy()).await;
                    q.prepare_renew(&initial.owner(&outcome).unwrap())
                        .await
                        .unwrap()
                } else {
                    initial
                };
                // Catalog reload admits deadlines distinct from factory output.
                // Generate receipts through the unchanged real writer for each.
                let mut e = target.stored().envelope().clone();
                if deadline_variant == "shorter" {
                    e.send_deadline_ms -= 5000;
                }
                if deadline_variant == "longer_claim" {
                    e.send_deadline_ms += 60000;
                }
                if deadline_variant == "profile_end_claim" {
                    e.send_deadline_ms = 4_102_444_800_000;
                }
                let stored = StoredOperation::new(e).unwrap();
                let target =
                    PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256()).unwrap();
                let outcome = q.apply(&target, &mut store.policy()).await;
                assert!(
                    matches!(outcome, QueueOutcome::Applied(_)),
                    "{deadline_variant}: {outcome:?}"
                );
                let owner = target.owner(&outcome).unwrap();
                if deadline_variant.ends_with("_claim") {
                    assert!(
                        owner.state().exp < target.stored().envelope().send_deadline_ms,
                        "a reloadable claim deadline does not recover scan TIME"
                    );
                }
                let advance = q.prepare_renew(&owner).await.unwrap();
                assert!(matches!(
                    q.apply(&advance, &mut store.policy()).await,
                    QueueOutcome::Applied(_)
                ));
                let deadline = target.stored().envelope().send_deadline_ms;
                let mut probes = vec![
                    ("expiry_one", 1),
                    ("below_clock_profile", 315_532_800_000 + 30000 - 1),
                ];
                if deadline_variant != "profile_end_claim" {
                    probes.extend([
                        ("at_exclusive_expiry_end", deadline + 30000),
                        ("past_exclusive_expiry_end", deadline + 30001),
                    ]);
                }
                if kind == OperationKind::Claim {
                    // Claim admits by the captured ready score (Go Lease).
                    let p: Value =
                        serde_json::from_str(&target.stored().envelope().prestate).unwrap();
                    let due = p[7][0].as_str().unwrap().parse::<i64>().unwrap();
                    probes.push(("before_captured_due_time", due + 30000 - 1));
                }
                if kind == OperationKind::Renew {
                    probes.push((
                        "before_owner_issuance",
                        target.stored().envelope().semantic.owner_expiry_ms.unwrap() - 1,
                    ));
                }
                temporal_history_probes(&store, &mut q, &target, &probes, &mut failures).await;
            });
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("; "));
}

#[test]
fn temporal_history_first_start_refuses_time_before_captured_owner_issuance() {
    let mut failures = vec![];
    for deadline_variant in ["factory", "shorter"] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (_, _, owner) = claim(&store, &mut q).await;
            let target = q.prepare_mark_started(&owner).await.unwrap();
            let mut e = target.stored().envelope().clone();
            if deadline_variant == "shorter" {
                e.send_deadline_ms -= 5000;
            }
            let stored = StoredOperation::new(e).unwrap();
            let target =
                PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256()).unwrap();
            let outcome = q.apply(&target, &mut store.policy()).await;
            assert!(matches!(outcome, QueueOutcome::Applied(_)));
            let advance = q
                .prepare_renew(&target.owner(&outcome).unwrap())
                .await
                .unwrap();
            assert!(matches!(
                q.apply(&advance, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let deadline = target.stored().envelope().send_deadline_ms;
            temporal_history_probes(
                &store,
                &mut q,
                &target,
                &[
                    ("early_profile_time", 315_532_800_001),
                    ("before_owner_issuance", owner.state().exp - 30000 - 1),
                    ("at_exclusive_start_end", deadline),
                    ("past_exclusive_start_end", deadline + 1),
                ],
                &mut failures,
            )
            .await;
        });
    }
    assert!(failures.is_empty(), "{}", failures.join("; "));
}

// Endpoint candidates exercise only Rust's result-validation boundary. They
// never enter Redis or become a positive OperationProof. All inspector/replay
// positives in this file use unmodified receipts from actual writer execution.
fn temporal_rust_endpoints(target: &PreparedQueueOperation, original: &OperationResult) {
    let e = target.stored().envelope();
    let mutation: Value = serde_json::from_str(&e.semantic.mutation).unwrap();
    let prestate: Value = serde_json::from_str(&e.prestate).unwrap();
    let time_min = 315_532_800_000_i64;
    let time_max = 4_102_444_800_000_i64;
    let owner_issued = mutation["expected"]["exp"].as_i64().unwrap() - 30000;
    let (lower, upper) = match e.kind {
        // Claim admits by the captured ready score alone (Go Lease).
        OperationKind::Claim => (
            time_min.max(prestate[7][0].as_str().unwrap().parse::<i64>().unwrap()) + 30000,
            time_max.min(e.send_deadline_ms + 29999),
        ),
        OperationKind::Renew => (
            time_min.max(owner_issued) + 30000,
            time_max.min(e.send_deadline_ms + 29999),
        ),
        OperationKind::MarkStarted => (
            time_min.max(owner_issued),
            (time_max - 30000).min(e.send_deadline_ms - 1),
        ),
        _ => unreachable!(),
    };
    assert!(lower <= upper);
    for (name, time, admitted) in [
        ("below_lower", lower - 1, false),
        ("inclusive_lower", lower, true),
        ("inclusive_last_millisecond", upper, true),
        ("exclusive_end", upper + 1, false),
    ] {
        let mut candidate = original.clone();
        if e.kind == OperationKind::MarkStarted {
            candidate.started_at_ms = time;
        } else {
            candidate.state.exp = time;
            let mut prefix = [b'0'; 10];
            let mut value = time;
            for ch in prefix.iter_mut().rev() {
                *ch = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"[(value % 32) as usize];
                value /= 32;
            }
            candidate.state.lease = format!(
                "{}{}",
                String::from_utf8(prefix.to_vec()).unwrap(),
                &original.state.lease[10..]
            );
        }
        assert_eq!(
            target.owner(&QueueOutcome::Already(candidate)).is_some(),
            admitted,
            "{:?}/{name}/{time}",
            e.kind
        );
    }
}

#[test]
fn temporal_history_preserves_start_before_renewal_and_survives_expiry_takeover() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut q = QueueClient::connect(&store.config).await.unwrap();
        let (first, first_result, owner) = claim(&store, &mut q).await;
        let start = q.prepare_mark_started(&owner).await.unwrap();
        let started = q.apply(&start, &mut store.policy()).await;
        let owner = start.owner(&started).unwrap();
        let sat = match &started {
            QueueOutcome::Applied(r) => r.started_at_ms,
            _ => unreachable!(),
        };
        // Cross a real clock millisecond before renewing. The subsequent
        // mark_started must preserve sat even though sat < owner issuance.
        while q.server_time_ms().await.unwrap() <= sat {
            tokio::task::yield_now().await;
        }
        let renew = q.prepare_renew(&owner).await.unwrap();
        let renewed = q.apply(&renew, &mut store.policy()).await;
        let owner = renew.owner(&renewed).unwrap();
        assert!(sat < owner.state().exp - 30000);
        let preserved = q.prepare_mark_started(&owner).await.unwrap();
        let preserved_result = q.apply(&preserved, &mut store.policy()).await;
        assert!(matches!(&preserved_result, QueueOutcome::Applied(r) if r.started_at_ms == sat));
        let owner = preserved.owner(&preserved_result).unwrap();
        let remaining = owner.state().exp - q.server_time_ms().await.unwrap();
        tokio::time::sleep(Duration::from_millis((remaining + 5).max(0) as u64)).await;
        let expired = q.scan(ScanMode::Expired).await.unwrap().remove(0);
        let scavenge = prepared_scavenge(expired, &store, &mut q).await;
        let scavenged = q.apply(&scavenge, &mut store.policy()).await;
        assert!(matches!(scavenged, QueueOutcome::Applied(_)));
        let (_, _, takeover) = claim(&store, &mut q).await;
        assert_eq!(takeover.state().epoch, 2);
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        let before = dumps(&mut store.connection());
        for (op, outcome) in [
            (&first, first_result),
            (&start, started),
            (&renew, renewed),
            (&preserved, preserved_result),
            (&scavenge, scavenged),
        ] {
            let expected = match outcome {
                QueueOutcome::Applied(r) => r,
                _ => unreachable!(),
            };
            let proof = match inspector.inspect_operation(op.stored()).await.unwrap() {
                OperationInspection::Proven(proof) => proof,
                other => panic!("history after takeover: {other:?}"),
            };
            assert_eq!(proof.operation(), op.stored());
            assert_eq!(proof.result(), &expected);
            assert_eq!(
                q.apply(op, &mut store.policy()).await,
                QueueOutcome::Already(expected)
            );
        }
        assert!(!q.authorize_http(&owner, &mut store.policy()).await.unwrap());
        assert!(
            q.authorize_http(&takeover, &mut store.policy())
                .await
                .unwrap()
        );
        assert_eq!(before, dumps(&mut store.connection()));
    });
}

mod continuation;

mod terminal_intent;

mod internal_source;
#[path = "queue_ownership/model.rs"]
mod model;
mod retry;
