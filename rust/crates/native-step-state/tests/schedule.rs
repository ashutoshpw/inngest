//! Contract owner: real authenticated Valkey process. No external store or Docker.
//! Regression cases cover partial state/enqueue, deadline takeover, permanent
//! receipts, foreign keys, and unknown replies; pure preparation cannot prove these.
use native_step_state::schedule::*;
use redis::Commands;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

// Tests stay synchronous while the production transport uses total async deadlines.
struct ScheduleClient {
    inner: native_step_state::schedule::ScheduleClient,
    runtime: tokio::runtime::Runtime,
}
impl ScheduleClient {
    fn connect(config: &ScheduleStoreConfig) -> Result<Self, ScheduleError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let inner =
            runtime.block_on(native_step_state::schedule::ScheduleClient::connect(config))?;
        Ok(Self { inner, runtime })
    }
    fn server_time_ms(&mut self) -> Result<i64, ScheduleError> {
        self.runtime.block_on(self.inner.server_time_ms())
    }
    fn apply(
        &mut self,
        w: &PreparedScheduleV1,
        e: &ClaimEnvelope,
        p: &mut impl BlockingPolicy,
    ) -> ScheduleOutcome {
        self.runtime.block_on(self.inner.apply(w, e, p))
    }
    fn apply_versioned(
        &mut self,
        w: &VersionedPreparedScheduleV1,
        e: &ClaimEnvelope,
        p: &mut impl BlockingPolicy,
    ) -> ScheduleOutcome {
        self.runtime.block_on(self.inner.apply_versioned(w, e, p))
    }
}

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
    fn client(&self) -> ScheduleClient {
        ScheduleClient::connect(&self.config).unwrap()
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

fn versioned_single_source() -> (Vec<u8>, VersionedScheduleSource) {
    let bytes = include_bytes!("fixtures/terminal-v1/internal-source-v2.json").to_vec();
    let source = VersionedScheduleSource::from_bytes(&bytes).unwrap();
    (bytes, source)
}

fn redis_cluster_slot(key: &str) -> u16 {
    let bytes = key.as_bytes();
    let hash_tag = bytes
        .iter()
        .position(|byte| *byte == b'{')
        .and_then(|start| {
            let rest = &bytes[start + 1..];
            rest.iter()
                .position(|byte| *byte == b'}')
                .filter(|end| *end > 0)
                .map(|end| &rest[..end])
        })
        .unwrap_or(bytes);

    let mut crc = 0_u16;
    for byte in hash_tag {
        crc ^= u16::from(*byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 == 0 {
                crc << 1
            } else {
                (crc << 1) ^ 0x1021
            };
        }
    }
    crc % 16_384
}

#[test]
fn prepared_schedule_eval_spans_distinct_cluster_slots() {
    // Redis hashes all 33 keys in one script; this is a known limitation, not
    // cluster support. Keep the topology gate closed until this operation is
    // split or every script key is deliberately brought into one slot.
    assert_eq!(redis_cluster_slot("foo"), 12_182);
    let prepared = witness();
    assert_eq!(
        prepared.keys().len(),
        11,
        "state/witness key inventory changed"
    );
    assert_eq!(
        prepared.queue_keys().len(),
        22,
        "queue key inventory changed"
    );

    let state_slots: BTreeSet<_> = prepared
        .keys()
        .iter()
        .map(|key| redis_cluster_slot(key))
        .collect();
    let queue_slots: BTreeSet<_> = prepared
        .queue_keys()
        .iter()
        .map(|key| redis_cluster_slot(key))
        .collect();
    assert_eq!(state_slots.len(), 1, "run-state keys should share a slot");
    assert_eq!(queue_slots.len(), 1, "queue keys should share a slot");
    assert_ne!(
        state_slots, queue_slots,
        "state and queue tags unexpectedly co-located"
    );

    let all_slots: BTreeSet<_> = prepared
        .keys()
        .iter()
        .chain(prepared.queue_keys())
        .map(|key| redis_cluster_slot(key))
        .collect();
    assert_eq!(all_slots.len(), 2);
}

#[test]
fn optional_flow_snapshot_preserves_old_source_bytes_and_roundtrips_new_values() {
    let legacy = source();
    let legacy_bytes = legacy.to_bytes().unwrap();
    assert!(!String::from_utf8_lossy(&legacy_bytes).contains("constraints"));
    let reparsed = ScheduleSourceV1::from_bytes(&legacy_bytes).unwrap();
    assert_eq!(reparsed.to_bytes().unwrap(), legacy_bytes);

    let mut snapshotted = legacy;
    snapshotted.constraints = Some(native_step_state::schedule::ScheduleConstraintsV1 {
        buckets: vec![native_step_state::schedule::ScheduleConcurrencyV1 {
            key: "e:00000000-0000-4000-b000-000000000000:example".into(),
            hash: "expression-hash".into(),
            limit: 3,
        }],
        throttle: Some(native_step_state::schedule::ScheduleThrottleV1 {
            key: "throttle-key".into(),
            limit: 4,
            burst: 1,
            period: 10,
            key_expression_hash: "throttle-expression-hash".into(),
        }),
    });
    let bytes = snapshotted.to_bytes().unwrap();
    let reparsed = ScheduleSourceV1::from_bytes(&bytes).unwrap();
    assert_eq!(reparsed.to_bytes().unwrap(), bytes);
    assert_eq!(reparsed.constraints, snapshotted.constraints);
}
fn envelope(client: &mut ScheduleClient) -> ClaimEnvelope {
    ClaimEnvelope::new(
        uuid::Uuid::new_v4().to_string(),
        client.server_time_ms().unwrap() + 30_000,
    )
    .unwrap()
}
fn raw_apply(
    c: &mut redis::Connection,
    w: &PreparedScheduleV1,
    bytes: &[u8],
    digest: &str,
    deadline: i64,
) -> Vec<String> {
    let mut cmd = redis::cmd("EVAL");
    cmd.arg(SCHEDULE_LUA)
        .arg(w.keys().len() + w.queue_keys().len());
    for k in w.keys().iter().chain(w.queue_keys()) {
        cmd.arg(k);
    }
    cmd.arg(bytes)
        .arg(digest)
        .arg(uuid::Uuid::new_v4().to_string())
        .arg(deadline);
    cmd.query(c).unwrap()
}
fn snapshot(c: &mut redis::Connection) -> BTreeMap<String, Vec<u8>> {
    let keys: Vec<String> = redis::cmd("KEYS").arg("*").query(c).unwrap();
    keys.into_iter()
        .map(|k| {
            let dump: Vec<u8> = redis::cmd("DUMP").arg(&k).query(c).unwrap();
            (k, dump)
        })
        .collect()
}
fn normalized(s: &str, w: &PreparedScheduleV1) -> String {
    let v: Value = serde_json::from_slice(w.as_bytes()).unwrap();
    let g = &v["generated"];
    s.replace(
        g["group"].as_str().unwrap(),
        "00000000-0000-4000-d000-000000000000",
    )
    .replace(g["run_span"].as_str().unwrap(), "RUNSPAN000000001")
    .replace(g["discovery_span"].as_str().unwrap(), "DISCOVERYSPAN0001")
    .replace(
        g["trace"].as_str().unwrap(),
        "TRACE0000000000000000000000000001",
    )
}

#[test]
fn go_literal_state_and_queue_bytes_are_the_persisted_witness() {
    let store = Store::new();
    let mut c = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();
    let w = witness();
    let loaded = PreparedScheduleV1::from_bytes(w.as_bytes(), w.digest()).unwrap();
    assert_eq!(loaded.as_bytes(), w.as_bytes());
    assert_eq!(loaded.digest(), w.digest());
    let mut corrupt = w.as_bytes().to_vec();
    corrupt[0] ^= 1;
    assert!(PreparedScheduleV1::from_bytes(&corrupt, w.digest()).is_err());
    let env = envelope(&mut client);
    assert_eq!(
        client.apply(&loaded, &env, &mut policy),
        ScheduleOutcome::Applied
    );
    let events: String = c.get(&w.keys()[1]).unwrap();
    let meta: BTreeMap<String, String> = c.hgetall(&w.keys()[3]).unwrap();
    let item: String = c.hget(&w.queue_keys()[0], w.item_id()).unwrap();
    assert_eq!(events, w.events());
    assert_eq!(meta, *w.metadata());
    assert_eq!(item, w.queue_item());
    let expected: Value =
        serde_json::from_str(include_str!("fixtures/schedule-go-v1.json")).unwrap();
    assert_eq!(events, expected["events"].as_str().unwrap());
    assert_eq!(normalized(&item, &w), expected["item"].as_str().unwrap());
    let partition: String = c
        .hget(&w.queue_keys()[1], source().identity.function_id)
        .unwrap();
    assert_eq!(partition, expected["partition"].as_str().unwrap());
    // Go's actual new.lua is the independent owner of cjson id/context bytes.
    // No state/queue production writes use this reference script.
    let mut go_meta = expected["metadata"].clone();
    let generated: Value = serde_json::from_slice(w.as_bytes()).unwrap();
    let g = &generated["generated"];
    let replaced = serde_json::to_string(&go_meta)
        .unwrap()
        .replace("RUNSPAN000000001", g["run_span"].as_str().unwrap())
        .replace("DISCOVERYSPAN0001", g["discovery_span"].as_str().unwrap())
        .replace(
            "TRACE0000000000000000000000000001",
            g["trace"].as_str().unwrap(),
        );
    go_meta = serde_json::from_str(&replaced).unwrap();
    // Preserve Go Identifier's declaration order: its raw JSON fixture is embedded
    // into metadata.id before new.lua performs its cjson encode/decode roundtrip.
    let id_go = expected["identifier_go"].as_str().unwrap();
    let meta_raw = serde_json::to_string(&go_meta).unwrap();
    let id_sorted = serde_json::to_string(&go_meta["id"]).unwrap();
    let meta_raw = meta_raw.replace(&format!("\"id\":{id_sorted}"), &format!("\"id\":{id_go}"));
    let new_lua = include_str!("../../../../pkg/execution/state/redis_state/lua/new.lua");
    let result: i64 = redis::cmd("EVAL")
        .arg(new_lua)
        .arg(5)
        .arg("oracle:events")
        .arg("oracle:metadata")
        .arg("oracle:actions")
        .arg("oracle:stack")
        .arg("oracle:inputs")
        .arg(&events)
        .arg(meta_raw)
        .arg("")
        .arg("")
        .query(&mut c)
        .unwrap();
    assert_eq!(result, 0);
    let oracle_meta: BTreeMap<String, String> = c.hgetall("oracle:metadata").unwrap();
    assert_eq!(meta, oracle_meta);
    for idx in [6, 20, 21] {
        let score: i64 = c.zscore(&w.queue_keys()[idx], w.item_id()).unwrap();
        assert_eq!(score, expected["score"].as_i64().unwrap());
    }
    assert!(w.queue_keys()[21].ends_with(":start"));
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Already {
            phase: "scheduled".into()
        }
    );
    if let Ok(dir) = std::env::var("NATIVE_SCHEDULE_EVIDENCE_DIR") {
        fs::create_dir_all(&dir).unwrap();
        fs::write(PathBuf::from(&dir).join("witness.json"), w.as_bytes()).unwrap();
        fs::write(PathBuf::from(dir).join("readback.json"),serde_json::to_vec_pretty(&json!({"witness_sha256":w.digest(),"source_sha256":w.source_digest(),"metadata":meta,"events":events,"item":item,"oracle_metadata":oracle_meta})).unwrap()).unwrap();
    }
}

#[test]
fn versioned_schedule_apply_retries_public_and_v2_witnesses_on_valkey() {
    let store = Store::new();
    let mut c = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();

    let public_bytes = source().to_bytes().unwrap();
    let public_source = VersionedScheduleSource::from_bytes(&public_bytes).unwrap();
    let public = prepare_source_versioned(&public_source, 1_700_000_000_100).unwrap();
    let public_claim = envelope(&mut client);
    assert_eq!(
        client.apply_versioned(&public, &public_claim, &mut policy),
        ScheduleOutcome::Applied
    );
    assert_eq!(
        client.apply_versioned(&public, &public_claim, &mut policy),
        ScheduleOutcome::Already {
            phase: "scheduled".into()
        }
    );

    let (source_bytes, source) = versioned_single_source();
    let prepared = prepare_source_versioned(&source, 1_700_000_002_000).unwrap();
    let loaded =
        PreparedScheduleV1::from_bytes_versioned(prepared.as_bytes(), prepared.digest()).unwrap();
    let source_value: Value = serde_json::from_slice(&source_bytes).unwrap();
    let witness_value: Value = serde_json::from_slice(loaded.as_bytes()).unwrap();

    assert_eq!(loaded.as_bytes(), prepared.as_bytes());
    assert_eq!(loaded.digest(), prepared.digest());
    assert_eq!(loaded.source_digest(), source.source_digest().unwrap());
    assert_eq!(
        serde_json::to_value(loaded.identity()).unwrap(),
        serde_json::to_value(source.identity()).unwrap()
    );
    assert_eq!(witness_value["source"], source_value);
    assert_eq!(witness_value["source_sha256"], loaded.source_digest());

    let claim = envelope(&mut client);
    assert_eq!(
        client.apply_versioned(&loaded, &claim, &mut policy),
        ScheduleOutcome::Applied
    );
    let events: String = c.get(&loaded.keys()[1]).unwrap();
    let item: String = c.hget(&loaded.queue_keys()[0], loaded.item_id()).unwrap();
    assert_eq!(events, loaded.events());
    assert_eq!(item, loaded.queue_item());
    assert_eq!(
        client.apply_versioned(&loaded, &claim, &mut policy),
        ScheduleOutcome::Already {
            phase: "scheduled".into()
        }
    );
}

#[test]
fn permanent_finished_and_skipped_receipts_prevent_resurrection() {
    let store = Store::new();
    let mut c = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();
    let w = witness();
    let env = envelope(&mut client);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Applied
    );
    let _: () = c.hset(&w.keys()[0], "phase", "finished").unwrap();
    for key in &w.keys()[1..] {
        let _: () = c.del(key).unwrap();
    }
    let _: () = c.hdel(&w.queue_keys()[0], w.item_id()).unwrap();
    for idx in [6, 20, 21] {
        let _: () = c.zrem(&w.queue_keys()[idx], w.item_id()).unwrap();
    }
    // Simulated completed Go dequeue marker and external dedupe expiry. Receipts
    // have no TTL, and are deliberately kept after all ephemeral keys disappear.
    let _: () = c.set_ex(&w.queue_keys()[5], "", 3600).unwrap();
    let now = client.server_time_ms().unwrap();
    let _: () = redis::cmd("PEXPIREAT")
        .arg(&w.queue_keys()[5])
        .arg(now - 1)
        .query(&mut c)
        .unwrap();
    let _: () = c.set_ex("external-dedupe-fixture", "old", 86400).unwrap();
    let _: () = redis::cmd("PEXPIREAT")
        .arg("external-dedupe-fixture")
        .arg(now - 1)
        .query(&mut c)
        .unwrap();
    assert_eq!(c.ttl::<_, i64>(&w.keys()[0]).unwrap(), -1);
    let before = snapshot(&mut c);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Already {
            phase: "finished".into()
        }
    );
    assert_eq!(snapshot(&mut c), before);
    let mut s = source();
    s.identity.run_id = "01HF7YAT000000000000000003".into();
    let other = prepare(&s, 1_700_000_000_100).unwrap();
    let _: () = c.set_ex(&other.queue_keys()[5], "foreign", 3600).unwrap();
    assert_eq!(
        client.apply(&other, &env, &mut policy),
        ScheduleOutcome::DuplicateItem
    );
    let _: () = c.del(&other.queue_keys()[5]).unwrap();
    let before = snapshot(&mut c);
    assert_eq!(
        client.apply(&other, &env, &mut policy),
        ScheduleOutcome::Already {
            phase: "skipped".into()
        }
    );
    assert_eq!(snapshot(&mut c), before);
    assert!(!c.exists::<_, bool>(&other.keys()[1]).unwrap());
    let different = prepare(&s, 1_700_000_000_101).unwrap();
    assert_eq!(
        client.apply(&different, &env, &mut policy),
        ScheduleOutcome::Conflict
    );
    assert_eq!(snapshot(&mut c), before);
    let stale = raw_apply(&mut c, &w, w.as_bytes(), w.digest(), now - 1);
    assert_eq!(stale, ["STALE"]);
    assert_eq!(snapshot(&mut c), before);
}

#[test]
fn foreign_keys_and_all_preflight_failures_leave_existing_store_unchanged() {
    // Each branch has its own actual obstacle and independently snapshots DUMP
    // bytes, so an unrelated foreign-state rejection cannot mask preflight bugs.
    for case in 0..26 {
        let store = Store::new();
        let mut c = store.connection();
        let mut client = store.client();
        let mut policy = store.policy();
        let w = witness();
        let env = envelope(&mut client);
        let mut altered: Value = serde_json::from_slice(w.as_bytes()).unwrap();
        let expected = match case {
            0 => {
                let _: () = c.set(&w.keys()[1], "foreign-state").unwrap();
                "FOREIGN"
            }
            1 => {
                let _: () = c.set(&w.keys()[5], "wrong-foreign-type").unwrap();
                "FOREIGN"
            }
            2 => {
                let _: () = c.set(&w.queue_keys()[0], "wrong-type").unwrap();
                "PREFLIGHT"
            }
            3 => {
                let _: () = c.set(&w.queue_keys()[1], "wrong-type").unwrap();
                "PREFLIGHT"
            }
            4 => {
                let _: () = c.set(&w.queue_keys()[2], "wrong-type").unwrap();
                "PREFLIGHT"
            }
            5 => {
                let _: () = c
                    .hset(
                        &w.queue_keys()[1],
                        &source().identity.function_id,
                        "{broken",
                    )
                    .unwrap();
                "PREFLIGHT"
            }
            6 => {
                let _: () = c
                    .hset(
                        &w.queue_keys()[1],
                        &source().identity.function_id,
                        r#"{"id":"foreign","forceAtMS":"NaN"}"#,
                    )
                    .unwrap();
                "PREFLIGHT"
            }
            7 => {
                altered["queue_args"][0] = json!("{broken");
                "PREFLIGHT"
            }
            8 => {
                altered["queue_args"][2] = json!("NaN");
                "PREFLIGHT"
            }
            9 => {
                altered["queue_args"][2] = json!("9007199254740992");
                "PREFLIGHT"
            }
            10 => {
                altered["metadata"]["state_size"] = json!("-1");
                "PREFLIGHT"
            }
            11 => {
                altered["metadata"]["step_count"] = json!("1.5");
                "PREFLIGHT"
            }
            12 => {
                altered["queue_args"][5] = json!("[]");
                "PREFLIGHT"
            }
            13 => {
                altered["keys"][3] = json!("foreign:key");
                "PREFLIGHT"
            }
            14 => {
                let _: () = c.set(&w.queue_keys()[20], "wrong-index-type").unwrap();
                "PREFLIGHT"
            }
            15 => {
                let _: () = c
                    .zadd(&w.queue_keys()[4], "bad-score", f64::INFINITY)
                    .unwrap();
                "PREFLIGHT"
            }
            16 => {
                altered["events"] = json!("[]");
                "PREFLIGHT"
            }
            17 => {
                altered["queue_args"][3] = json!("0");
                "PREFLIGHT"
            }
            18..=23 => {
                let idx = [3, 4, 6, 21, 8, 18][case - 18];
                if idx == 18 {
                    let _: () = c.hset(&w.queue_keys()[idx], "wrong", "type").unwrap();
                } else {
                    let _: () = c.set(&w.queue_keys()[idx], "wrong-type").unwrap();
                }
                "PREFLIGHT"
            }
            24 => {
                let _: () = c.hset(&w.queue_keys()[5], "foreign", "wrong-type").unwrap();
                "PREFLIGHT"
            }
            _ => {
                altered["metadata"]["id"] = json!("{broken");
                "PREFLIGHT"
            }
        };
        let before = snapshot(&mut c);
        if case <= 6 || case == 14 || case == 15 || (18..=24).contains(&case) {
            let out = client.apply(&w, &env, &mut policy);
            assert_eq!(
                out,
                if expected == "FOREIGN" {
                    ScheduleOutcome::Foreign
                } else {
                    ScheduleOutcome::Preflight
                },
                "case {case}"
            );
        } else {
            let out = raw_apply(
                &mut c,
                &w,
                &serde_json::to_vec(&altered).unwrap(),
                w.digest(),
                client.server_time_ms().unwrap() + 30_000,
            );
            assert_eq!(out, [expected], "case {case}");
        }
        assert_eq!(snapshot(&mut c), before, "case {case}");
    }
}

#[derive(Clone, Copy)]
enum Fault {
    DropAck,
    DribbleAck,
    Delay,
    PostWriteError,
}
// Minimal RESP2 relay at the real TCP boundary: observe the upstream reply
// independently, then lose it or inject an unexpected error after a real write.
// No test-only production switches or transport wrappers are exported.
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
struct Relay {
    address: SocketAddr,
    result: std::sync::mpsc::Receiver<Vec<u8>>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Relay {
    fn new(upstream: SocketAddr, fault: Fault) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (tx, result) = std::sync::mpsc::channel();
        let thread = thread::spawn(move || {
            let (down, _) = listener.accept().unwrap();
            down.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut input = BufReader::new(down.try_clone().unwrap());
            let mut down = down;
            let mut up = TcpStream::connect(upstream).unwrap();
            up.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut replies = BufReader::new(up.try_clone().unwrap());
            while let Ok(mut raw) = frame(&mut input) {
                let mut parts = request_parts(&raw);
                let eval = parts[0] == b"EVAL";
                if eval {
                    match fault {
                        Fault::Delay => thread::sleep(Duration::from_millis(2300)),
                        Fault::PostWriteError => {
                            let script = String::from_utf8(parts[1].clone()).unwrap();
                            let marker = "redis.call('SET',KEYS[2],w.events)";
                            assert!(script.contains(marker));
                            parts[1]=script.replace(marker,&format!("{marker}\nerror('injected unexpected error after state write')")).into_bytes();
                            raw = request_bytes(&parts);
                        }
                        _ => {}
                    }
                }
                up.write_all(&raw).unwrap();
                let reply = frame(&mut replies).unwrap();
                if eval {
                    tx.send(reply.clone()).unwrap();
                    if matches!(fault, Fault::DropAck | Fault::Delay) {
                        break;
                    }
                }
                if eval && matches!(fault, Fault::DribbleAck) {
                    for byte in &reply {
                        if down.write_all(&[*byte]).is_err() {
                            break;
                        }
                        thread::sleep(Duration::from_millis(100));
                    }
                    break;
                }
                down.write_all(&reply).unwrap();
                if eval {
                    break;
                }
            }
        });
        Self {
            address,
            result,
            thread: Some(thread),
        }
    }
    fn client(&self, store: &Store) -> ScheduleClient {
        ScheduleClient::connect(&ScheduleStoreConfig {
            address: self.address,
            username: None,
            password: store.config.password.clone(),
            uri: None,
        })
        .unwrap()
    }
    fn reply(&self) -> Vec<u8> {
        self.result.recv_timeout(Duration::from_secs(5)).unwrap()
    }
}
impl Drop for Relay {
    fn drop(&mut self) {
        if let Some(t) = self.thread.take() {
            t.join().unwrap();
        }
    }
}

#[test]
fn lost_ack_is_unknown_but_observed_commit_reconciles_same_persisted_witness() {
    let store = Store::new();
    let w = witness();
    let mut policy = store.policy();
    let path = store.dir.path().join("prepared.json");
    fs::write(&path, w.as_bytes()).unwrap();
    let digest = w.digest().to_owned();
    let relay = Relay::new(store.config.address, Fault::DropAck);
    let mut client = relay.client(&store);
    let env = envelope(&mut client);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Unknown {
            reason: UnknownReason::Transport
        }
    );
    assert_eq!(relay.reply(), b"*1\r\n$7\r\nAPPLIED\r\n");
    if let Ok(dir) = std::env::var("NATIVE_SCHEDULE_EVIDENCE_DIR") {
        fs::create_dir_all(&dir).unwrap();
        fs::write(PathBuf::from(dir).join("lost-ack.json"),serde_json::to_vec_pretty(&json!({"caller":"Unknown/Transport","upstream":"APPLIED","witness_sha256":w.digest(),"retry":"ALREADY/scheduled"})).unwrap()).unwrap();
    }
    let mut c = store.connection();
    assert_eq!(c.get::<_, String>(&w.keys()[1]).unwrap(), w.events());
    let before = snapshot(&mut c);
    // A fresh owner reloads bytes; it does not call prepare again.
    let loaded = PreparedScheduleV1::from_bytes(&fs::read(path).unwrap(), &digest).unwrap();
    let mut client = store.client();
    assert_eq!(
        client.apply(&loaded, &env, &mut policy),
        ScheduleOutcome::Already {
            phase: "scheduled".into()
        }
    );
    assert_eq!(snapshot(&mut c), before);
}

#[test]
fn sent_command_delayed_past_claim_deadline_cannot_write_after_seen_expiry() {
    let store = Store::new();
    let w = witness();
    let mut policy = store.policy();
    let mut c = store.connection();
    let _: () = c.pset_ex(&w.queue_keys()[5], "old-seen", 100).unwrap();
    let relay = Relay::new(store.config.address, Fault::Delay);
    let mut client = relay.client(&store);
    let env = ClaimEnvelope::new(
        uuid::Uuid::new_v4().to_string(),
        client.server_time_ms().unwrap() + 2100,
    )
    .unwrap();
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Unknown {
            reason: UnknownReason::Transport
        }
    );
    assert_eq!(relay.reply(), b"*1\r\n$5\r\nSTALE\r\n");
    assert!(snapshot(&mut c).is_empty());
    if let Ok(dir) = std::env::var("NATIVE_SCHEDULE_EVIDENCE_DIR") {
        fs::create_dir_all(&dir).unwrap();
        fs::write(PathBuf::from(dir).join("delayed-command.json"),serde_json::to_vec_pretty(&json!({"caller":"Unknown/Transport","upstream":"STALE","delayed_ms":2300,"claim_remaining_ms_at_send":2100,"keys_after":0})).unwrap()).unwrap();
    }
}

#[test]
fn postwrite_script_error_is_partial_unknown_and_restart_persistently_blocks_queue() {
    let store = Store::new();
    let w = witness();
    let mut policy = store.policy();
    let relay = Relay::new(store.config.address, Fault::PostWriteError);
    let mut client = relay.client(&store);
    let env = envelope(&mut client);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Unknown {
            reason: UnknownReason::ScriptError
        }
    );
    let reply = String::from_utf8(relay.reply()).unwrap();
    assert!(reply.contains("injected unexpected error after state write"));
    let mut c = store.connection();
    assert_eq!(c.get::<_, String>(&w.keys()[1]).unwrap(), w.events());
    assert!(
        !c.hexists::<_, _, bool>(&w.queue_keys()[0], w.item_id())
            .unwrap()
    );
    assert!(!c.exists::<_, bool>(&w.keys()[0]).unwrap());
    let before = snapshot(&mut c);
    drop(client);
    drop(policy);
    let mut fresh = store.client();
    let mut restarted = store.policy();
    assert_eq!(
        fresh.apply(&w, &env, &mut restarted),
        ScheduleOutcome::Blocked
    );
    assert_eq!(snapshot(&mut c), before);
    let incident: Value = serde_json::from_slice(&fs::read(&restarted.0).unwrap()).unwrap();
    assert_eq!(incident["run"], w.keys()[0]);
    assert_eq!(incident["queue"], w.queue_keys()[0]);
    if let Ok(dir) = std::env::var("NATIVE_SCHEDULE_EVIDENCE_DIR") {
        fs::create_dir_all(&dir).unwrap();
        fs::write(PathBuf::from(dir).join("partial-error.json"),serde_json::to_vec_pretty(&json!({"upstream_error":reply,"events_present":true,"queue_item_present":false,"receipt_present":false,"durable_block":incident})).unwrap()).unwrap();
    }
}

#[test]
fn atomic_visibility_and_command_scoping_use_the_real_store() {
    let store = Store::new();
    let mut c = store.connection();
    let w = witness();
    let password = uuid::Uuid::new_v4().to_string();
    let _: () = redis::cmd("ACL")
        .arg("SETUSER")
        .arg("schedule")
        .arg("on")
        .arg(format!(">{password}"))
        .arg("~{estate:*}*")
        .arg("~{queue}:*")
        .arg("-@all")
        .arg("+auth")
        .arg("+info")
        .arg("+ping")
        .arg("+role")
        .arg("+time")
        .arg("+eval")
        .arg("+type")
        .arg("+exists")
        .arg("+hmget")
        .arg("+hget")
        .arg("+hexists")
        .arg("+hset")
        .arg("+hsetnx")
        .arg("+get")
        .arg("+set")
        .arg("+zscore")
        .arg("+zrange")
        .arg("+zadd")
        .query(&mut c)
        .unwrap();
    let mut client = ScheduleClient::connect(&ScheduleStoreConfig {
        address: store.config.address,
        username: Some("schedule".into()),
        password,
        uri: None,
    })
    .unwrap();
    let env = envelope(&mut client);
    let done = Arc::new(AtomicBool::new(false));
    let seen_before = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&seen_before);
    let reader_done = Arc::clone(&done);
    let keys = w.keys().to_vec();
    let queue = w.queue_keys()[0].clone();
    let item = w.item_id().to_owned();
    let mut observer = store.connection();
    let reader = thread::spawn(move || {
        let mut count = 0;
        loop {
            let state:Vec<i64>=redis::cmd("EVAL").arg("return {redis.call('EXISTS',KEYS[1]),redis.call('EXISTS',KEYS[2]),redis.call('EXISTS',KEYS[3]),redis.call('HEXISTS',KEYS[4],ARGV[1])}").arg(4).arg(&keys[0]).arg(&keys[1]).arg(&keys[3]).arg(&queue).arg(&item).query(&mut observer).unwrap();
            assert!(
                state == [0, 0, 0, 0] || state == [1, 1, 1, 1],
                "partial schedule visible: {state:?}"
            );
            if state == [0, 0, 0, 0] {
                observed.store(true, Ordering::Release);
            }
            count += 1;
            if reader_done.load(Ordering::Acquire) && state == [1, 1, 1, 1] {
                break;
            }
        }
        count
    });
    let start = Instant::now();
    while !seen_before.load(Ordering::Acquire) {
        assert!(start.elapsed() < Duration::from_secs(2));
        thread::yield_now();
    }
    let mut policy = store.policy();
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Applied
    );
    done.store(true, Ordering::Release);
    assert!(reader.join().unwrap() >= 2);
    // The production client/script cannot scan keys or touch another prefix.
    let result: String = redis::cmd("ACL")
        .arg("DRYRUN")
        .arg("schedule")
        .arg("KEYS")
        .arg("*")
        .query(&mut c)
        .unwrap();
    assert!(result.contains("no permissions"), "{result}");
    let result: String = redis::cmd("ACL")
        .arg("DRYRUN")
        .arg("schedule")
        .arg("SET")
        .arg("outside:scope")
        .arg("x")
        .query(&mut c)
        .unwrap();
    assert!(result.contains("no permissions"), "{result}");
}

#[test]
fn future_queue_time_is_fixed_and_unsupported_source_has_no_witness() {
    let mut source = source();
    source.event.ts = 1_700_000_010_000;
    source.scheduled_at_ms = source.event.ts;
    let w = prepare(&source, 1_700_000_000_100).unwrap();
    let item: Value = serde_json::from_str(w.queue_item()).unwrap();
    assert_eq!(item["at"], 1_700_000_010_000_i64);
    assert_eq!(item["wt"], 1_700_000_010_000_i64);
    assert_eq!(item["eat"], 1_700_000_000_100_i64);
    let store = Store::new();
    let mut client = store.client();
    let mut policy = store.policy();
    let env = envelope(&mut client);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Applied
    );
    let mut c = store.connection();
    let score: i64 = c.zscore(&w.queue_keys()[6], w.item_id()).unwrap();
    assert_eq!(score, 1_700_000_010_000_i64);
    let loaded = PreparedScheduleV1::from_bytes(w.as_bytes(), w.digest()).unwrap();
    assert_eq!(loaded.queue_item(), w.queue_item());
    assert_eq!(
        client.apply(&loaded, &env, &mut policy),
        ScheduleOutcome::Already {
            phase: "scheduled".into()
        }
    );
    for bad in [0, 1, 2, 3] {
        let mut s = source.clone();
        match bad {
            0 => s.v = 2,
            1 => s.function.step_uri = "file:///tmp/worker".into(),
            2 => s.event.name = "InNgEsT/internal".into(),
            _ => s.function.retries = 21,
        }
        assert!(prepare(&s, 1_700_000_000_100).is_err());
    }
}

#[test]
fn cluster_and_bad_auth_are_refused_before_effects() {
    let store = Store::new();
    let mut c = store.connection();
    assert!(
        ScheduleClient::connect(&ScheduleStoreConfig {
            address: store.config.address,
            username: None,
            password: "bad-password".into(),
            uri: None,
        })
        .is_err()
    );
    assert!(snapshot(&mut c).is_empty());
    let cluster = Store::with_config("cluster-enabled yes\ncluster-config-file nodes.conf\n");
    let mut c = cluster.connection();
    assert!(matches!(
        ScheduleClient::connect(&cluster.config),
        Err(ScheduleError::InvalidTopology)
    ));
    let size: i64 = redis::cmd("DBSIZE").query(&mut c).unwrap();
    assert_eq!(size, 0);
}

#[test]
fn item_collision_preserves_foreign_bytes_and_receipt_corruption_halts() {
    let store = Store::new();
    let mut c = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();
    let w = witness();
    let env = envelope(&mut client);
    let foreign = r#"{"id":"foreign","data":{"identifier":{"runID":"different"}}}"#;
    let _: () = c.hset(&w.queue_keys()[0], w.item_id(), foreign).unwrap();
    let before = snapshot(&mut c);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::DuplicateItem
    );
    let mut after = snapshot(&mut c);
    assert!(after.remove(&w.keys()[0]).is_some());
    assert_eq!(after, before);
    // Independent native receipt damage is an invariant halt, not permission to
    // reapply, and must invoke the same persistent run/shared-queue block.
    let _: () = c.hset(&w.keys()[0], "item_sha1", "corrupted").unwrap();
    let before = snapshot(&mut c);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::InvariantHalt
    );
    assert_eq!(snapshot(&mut c), before);
    assert!(policy.0.exists());
}

#[test]
fn command_deadline_covers_a_dribbled_reply_not_just_socket_inactivity() {
    let store = Store::new();
    let w = witness();
    let mut policy = store.policy();
    let relay = Relay::new(store.config.address, Fault::DribbleAck);
    let mut client = relay.client(&store);
    let env = envelope(&mut client);
    let start = Instant::now();
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Unknown {
            reason: UnknownReason::Transport
        }
    );
    assert!(
        start.elapsed() < Duration::from_millis(1800),
        "total command deadline exceeded"
    );
    assert_eq!(relay.reply(), b"*1\r\n$7\r\nAPPLIED\r\n");
    drop(client);
}

// Authoring gate: these five tests guard the independently reported storage,
// replay, decoder and admission contracts absent from the original matrix. Each
// fails on the preserved r4 sources, uses real Valkey, and adds no production seam.
fn independent_go_fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/schedule-independent-go-v3.json")).unwrap()
}

#[test]
fn independent_go_action_inputs_alone_is_foreign_without_effects() {
    let store = Store::new();
    let mut c = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();
    let w = witness();
    // Literal independent Go key, deliberately not selected from witness.keys().
    let key = "{estate:01HF7YAT000000000000000001}:inputs:00000000-0000-0000-0000-000000000001:01HF7YAT000000000000000001";
    assert_eq!(independent_go_fixture()["action_inputs"], key);
    let _: () = c.hset(key, "existing-step", "foreign-input").unwrap();
    let before = snapshot(&mut c);
    let env = envelope(&mut client);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Foreign
    );
    assert_eq!(snapshot(&mut c), before);
    assert!(!policy.0.exists());
}

fn go_lease_script() -> String {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../pkg/execution/state/redis_state/lua");
    let mut script = fs::read_to_string(root.join("queue/lease.lua")).unwrap();
    // Same include substitution as the Go script loader; source remains unmodified.
    for name in [
        "decode_ulid_time",
        "get_queue_item",
        "set_item_peek_time",
        "update_pointer_score",
        "ends_with",
        "update_account_queues",
    ] {
        script = script.replace(
            &format!("-- $include({name}.lua)"),
            &fs::read_to_string(root.join(format!("includes/{name}.lua"))).unwrap(),
        );
    }
    script
}

#[test]
fn independent_receipt_replay_survives_intermediate_go_consumer_progress() {
    let store = Store::new();
    let mut c = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();
    let w = witness();
    let env = envelope(&mut client);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Applied
    );
    // Actual Go metadata negotiation, before any terminal phase transition.
    let result: i64 = redis::cmd("EVAL")
        .arg(include_str!(
            "../../../../pkg/execution/state/redis_state/lua/updateMetadata.lua"
        ))
        .arg(1)
        .arg(&w.keys()[3])
        .arg("false")
        .arg("2")
        .arg("1700000000200")
        .arg("1")
        .query(&mut c)
        .unwrap();
    assert_eq!(result, 0);
    for progress in ["negotiated", "leased", "checkpointed", "acked", "cleaned"] {
        match progress {
            "leased" => {
                let result: i64 = redis::cmd("EVAL")
                    .arg(go_lease_script())
                    .arg(4)
                    .arg(&w.queue_keys()[0])
                    .arg("{queue}:scavenger:sorted")
                    .arg(&w.queue_keys()[6])
                    .arg("{queue}:scavenger:partition")
                    .arg(w.item_id())
                    .arg(&source().identity.function_id)
                    .arg("01HF7YATZ80000000000000001")
                    .arg(1_700_000_000_200_i64)
                    .arg(0)
                    .arg(0)
                    .arg(1)
                    .query(&mut c)
                    .unwrap();
                assert_eq!(result, 0);
                let item: String = c.hget(&w.queue_keys()[0], w.item_id()).unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&item).unwrap()["leaseID"],
                    "01HF7YATZ80000000000000001"
                );
            }
            "checkpointed" => {
                let _: () = c
                    .hset(&w.keys()[2], "step", r#"{"data":"checkpoint"}"#)
                    .unwrap();
                let _: () = c.hset(&w.keys()[3], "step_count", "1").unwrap();
            }
            "acked" => {
                let _: () = c.hdel(&w.queue_keys()[0], w.item_id()).unwrap();
                for idx in [6, 20, 21] {
                    let _: () = c.zrem(&w.queue_keys()[idx], w.item_id()).unwrap();
                }
            }
            "cleaned" => {
                for key in &w.keys()[1..] {
                    let _: () = c.del(key).unwrap();
                }
                let _: () = c.del(&w.queue_keys()[1]).unwrap();
            }
            _ => {}
        }
        let before = snapshot(&mut c);
        assert_eq!(
            client.apply(&w, &env, &mut policy),
            ScheduleOutcome::Already {
                phase: "scheduled".into()
            },
            "{progress}"
        );
        assert_eq!(snapshot(&mut c), before, "{progress}");
        assert!(!policy.0.exists(), "{progress}");
    }
    // A receipt alone is sufficient only while all immutable bindings and the
    // admitted initial lineage are intact. Each corruption independently halts.
    let fields: BTreeMap<String, String> = c.hgetall(&w.keys()[0]).unwrap();
    for (field, bad) in [
        ("v", "2"),
        ("source", "bad"),
        ("run", "other"),
        ("fn", "other"),
        ("account", "other"),
        ("env", "other"),
        ("app", "other"),
        ("events_sha1", "bad"),
        ("item_sha1", "bad"),
        ("metadata_sha1", "bad"),
        ("phase", "unknown"),
        ("cur", "other"),
        ("epoch", "-1"),
        ("epoch", "1"),
    ] {
        let _: () = c.hset(&w.keys()[0], field, bad).unwrap();
        let before = snapshot(&mut c);
        assert_eq!(
            client.apply(&w, &env, &mut policy),
            ScheduleOutcome::InvariantHalt,
            "{field}={bad}"
        );
        assert_eq!(snapshot(&mut c), before);
        assert!(policy.0.exists());
        fs::remove_file(&policy.0).unwrap();
        let _: () = c.hset(&w.keys()[0], field, &fields[field]).unwrap();
    }
    let _: () = c.hdel(&w.keys()[0], "sched").unwrap();
    let before = snapshot(&mut c);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::InvariantHalt
    );
    assert_eq!(snapshot(&mut c), before);
    assert!(policy.0.exists());

    // The root-approved B schema is an admission contract fixture, not proof of
    // a real claim. B owns real operation/replay qualification in its tests.
    fs::remove_file(&policy.0).unwrap();
    let _: () = c.hset(&w.keys()[0], "sched", &fields["sched"]).unwrap();
    let lineage: Value =
        serde_json::from_str(include_str!("fixtures/schedule-ownership-lineage-v1.json")).unwrap();
    let original = lineage["receipt"].clone();
    let op_key = format!("op:{}", lineage["last_op"].as_str().unwrap());
    for kind in ["claim", "renew", "scavenge", "mark_started"] {
        let mut op = original.clone();
        op["kind"] = json!(kind);
        if kind == "mark_started" {
            op["result"]["started_at_ms"] = json!(1_700_000_000_000_i64);
        }
        if kind == "scavenge" {
            op["result"]["state"]["tok"] = json!("");
            op["result"]["state"]["exp"] = json!(0);
            op["result"]["state"]["lease"] = json!("");
        }
        for (field, value) in op["result"]["state"].as_object().unwrap() {
            let text = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            let _: () = c.hset(&w.keys()[0], field, text).unwrap();
        }
        let _: () = c
            .hset(
                &w.keys()[0],
                "last_op",
                lineage["last_op"].as_str().unwrap(),
            )
            .unwrap();
        let _: () = c.hset(&w.keys()[0], &op_key, op.to_string()).unwrap();
        let before = snapshot(&mut c);
        assert_eq!(
            client.apply(&w, &env, &mut policy),
            ScheduleOutcome::Already {
                phase: "scheduled".into()
            },
            "{kind}"
        );
        assert_eq!(snapshot(&mut c), before);
        assert!(!policy.0.exists());
    }
    // With a valid advanced tuple in place, damage only its bound proof. No
    // underlying mutable Go bytes are required; all have already been cleaned.
    for (field, value) in original["result"]["state"].as_object().unwrap() {
        let text = value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        let _: () = c.hset(&w.keys()[0], field, text).unwrap();
    }
    for (pointer, bad) in [
        ("/v", json!(2)),
        ("/id", json!("00000000-0000-4000-d000-000000000003")),
        ("/digest", json!("bad")),
        ("/kind", json!("unknown")),
        ("/result/state/phase", json!("finished")),
        ("/result/state/cur", json!("another")),
        ("/result/state/epoch", json!(2)),
        ("/result/state/tok", json!("")),
        ("/result/state/exp", json!(1700000001001_i64)),
        ("/result/state/lease", json!("")),
        ("/result/item_sha1", json!("bad")),
        ("/result/generation", json!(0)),
        ("/result/started_at_ms", json!(-1)),
    ] {
        let mut damaged = original.clone();
        *damaged.pointer_mut(pointer).unwrap() = bad;
        let _: () = c.hset(&w.keys()[0], &op_key, damaged.to_string()).unwrap();
        let before = snapshot(&mut c);
        assert_eq!(
            client.apply(&w, &env, &mut policy),
            ScheduleOutcome::InvariantHalt,
            "{pointer}"
        );
        assert_eq!(snapshot(&mut c), before);
        assert!(policy.0.exists());
        fs::remove_file(&policy.0).unwrap();
    }
    let _: () = c.hdel(&w.keys()[0], &op_key).unwrap();
    let before = snapshot(&mut c);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::InvariantHalt
    );
    assert_eq!(snapshot(&mut c), before);
    assert!(policy.0.exists());
}

#[test]
fn independent_partition_decoder_rejects_malformed_lease_and_preserves_valid_lease() {
    let fixture = independent_go_fixture();
    for case in fixture["partitions"].as_array().unwrap() {
        let store = Store::new();
        let mut c = store.connection();
        let mut client = store.client();
        let mut policy = store.policy();
        let w = witness();
        let raw = case["raw"].as_str().unwrap();
        let _: () = c
            .hset(
                "{queue}:partition:item",
                "00000000-0000-0000-0000-000000000001",
                raw,
            )
            .unwrap();
        let before = snapshot(&mut c);
        let env = envelope(&mut client);
        let result = client.apply(&w, &env, &mut policy);
        if case["native_admitted"] == true {
            assert_eq!(result, ScheduleOutcome::Applied, "{raw}");
            let retained: String = c
                .hget(
                    "{queue}:partition:item",
                    "00000000-0000-0000-0000-000000000001",
                )
                .unwrap();
            assert_eq!(retained, raw);
        } else {
            assert_eq!(result, ScheduleOutcome::Preflight, "{raw}");
            assert_eq!(snapshot(&mut c), before);
        }
    }
}

#[test]
fn independent_go_event_timestamp_bounds() {
    let fixture = independent_go_fixture();
    for case in fixture["event_validation"].as_array().unwrap() {
        let mut s = source();
        let ts = case["ts"].as_i64().unwrap();
        s.event.ts = ts;
        s.scheduled_at_ms = s.scheduled_at_ms.max(ts);
        // Zero is normalized by Go intake; this profile requires an explicit ts.
        let admitted = case["accepted"] == true && ts != 0;
        assert_eq!(s.to_bytes().is_ok(), admitted, "source ts={ts}");
        assert_eq!(
            prepare(&s, 1_700_000_000_100).is_ok(),
            admitted,
            "prepare ts={ts}"
        );
        assert_eq!(
            ScheduleSourceV1::from_bytes(&serde_json::to_vec(&s).unwrap()).is_ok(),
            admitted,
            "load ts={ts}"
        );
    }
}

#[test]
fn function_finished_is_allowed_only_as_an_internal_event_name() {
    let mut source = source();
    source.event.name = native_step_state::schedule::FUNCTION_FINISHED_EVENT_NAME.into();
    let bytes = source.to_bytes().unwrap();
    assert!(ScheduleSourceV1::from_bytes(&bytes).is_ok());

    source.event.name = "inngest/function.failed".into();
    assert!(source.to_bytes().is_err());
    source.event.name = "INNGEST/function.finished".into();
    assert!(source.to_bytes().is_err());
}

#[test]
fn invocation_batch_events_keep_executor_metadata() {
    let mut source = source();
    source.event.name = native_step_state::schedule::INVOKE_EVENT_NAME.into();
    source.event.data = json!({"_inngest": {"correlation_id": "parent.step"}});
    source.batch = Some(native_step_state::schedule::ScheduleBatch {
        id: "01HF7YAT000000000000000003".into(),
        events: vec![native_step_state::schedule::ScheduleBatchEvent {
            internal_event_id: "01HF7YAT000000000000000004".into(),
            event: native_step_state::schedule::ScheduleEvent {
                id: "invoked-child-2".into(),
                name: native_step_state::schedule::INVOKE_EVENT_NAME.into(),
                data: json!({"_inngest": {"correlation_id": "parent-2.step"}}),
                ts: 1_700_000_000_000,
                v: None,
                user: json!({}),
                meta: None,
            },
        }],
    });
    assert!(source.to_bytes().is_ok());
}

#[test]
fn independent_go_lua_schedule_timestamp_bytes() {
    let fixture = independent_go_fixture();
    for case in fixture["schedule_metadata"].as_array().unwrap() {
        let store = Store::new();
        let mut c = store.connection();
        let mut client = store.client();
        let mut policy = store.policy();
        let mut s = source();
        s.scheduled_at_ms = case["ts"].as_i64().unwrap();
        let w = prepare(&s, 1_700_000_000_100).unwrap();
        let env = envelope(&mut client);
        assert_eq!(
            client.apply(&w, &env, &mut policy),
            ScheduleOutcome::Applied,
            "{}",
            s.scheduled_at_ms
        );
        let schat: String = c
            .hget(
                "{estate:01HF7YAT000000000000000001}:metadata:01HF7YAT000000000000000001",
                "schat",
            )
            .unwrap();
        assert_eq!(
            schat,
            case["schat"].as_str().unwrap(),
            "{}",
            s.scheduled_at_ms
        );
        // Live unmodified Go Lua oracle additionally guards fixture provenance.
        let _: i64 = redis::cmd("EVAL")
            .arg(include_str!(
                "../../../../pkg/execution/state/redis_state/lua/new.lua"
            ))
            .arg(5)
            .arg("oracle:events")
            .arg("oracle:metadata")
            .arg("oracle:actions")
            .arg("oracle:stack")
            .arg("oracle:inputs")
            .arg("[]")
            .arg(format!("{{\"schat\":{}}}", s.scheduled_at_ms))
            .arg("")
            .arg("")
            .query(&mut c)
            .unwrap();
        let oracle: String = c.hget("oracle:metadata", "schat").unwrap();
        assert_eq!(schat, oracle);
    }
}

// Residual authoring gate: actual Go lexical int64 acceptance and B's literal
// result bounds are independent contracts missed by decoded-value coverage.
// Both exercise the real schedule client/store, fail on the frozen repair and
// require no production seam. B fixtures attest schema, not B execution.
#[test]
fn residual_partition_raw_numeric_tokens_fail_closed_before_effects() {
    let fixture = independent_go_fixture();
    let store = Store::new();
    let mut c = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();
    let w = witness();
    let mut failures = Vec::new();
    let mut readbacks = Vec::new();
    for case in fixture["partition_lexical"].as_array().unwrap() {
        let _: () = redis::cmd("FLUSHDB").query(&mut c).unwrap();
        let raw = case["raw"].as_str().unwrap();
        let _: () = c
            .hset(&w.queue_keys()[1], &source().identity.function_id, raw)
            .unwrap();
        let before = snapshot(&mut c);
        let env = envelope(&mut client);
        let actual = client.apply(&w, &env, &mut policy);
        let admitted = case["native_admitted"] == true;
        let expected = if admitted {
            ScheduleOutcome::Applied
        } else {
            ScheduleOutcome::Preflight
        };
        let retained: String = c
            .hget(&w.queue_keys()[1], &source().identity.function_id)
            .unwrap();
        let zero_effects = snapshot(&mut c) == before;
        if actual != expected
            || retained != raw
            || (!admitted && !zero_effects)
            || policy.0.exists()
        {
            failures.push(format!(
                "{}: actual={actual:?}, expected={expected:?}, zero_effects={zero_effects}",
                case["name"]
            ));
        }
        readbacks.push(json!({"name":case["name"], "outcome":format!("{actual:?}"), "zero_effects":zero_effects, "retained_raw":retained==raw}));
    }
    if let Some(dir) = std::env::var_os("NATIVE_SCHEDULE_EVIDENCE_DIR") {
        fs::write(
            PathBuf::from(dir).join("partition-lexical-readbacks.json"),
            serde_json::to_vec_pretty(&readbacks).unwrap(),
        )
        .unwrap();
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn residual_lineage_operation_result_obeys_b_literal_ranges() {
    let lineage: Value =
        serde_json::from_str(include_str!("fixtures/schedule-ownership-lineage-v1.json")).unwrap();
    let ranges: Value =
        serde_json::from_str(include_str!("fixtures/schedule-ownership-ranges-v1.json")).unwrap();
    let store = Store::new();
    let mut c = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();
    let w = witness();
    let env = envelope(&mut client);
    assert_eq!(
        client.apply(&w, &env, &mut policy),
        ScheduleOutcome::Applied
    );
    let original = &lineage["receipt"];
    let last_op = lineage["last_op"].as_str().unwrap();
    let _: () = c.hset(&w.keys()[0], "last_op", last_op).unwrap();
    let mut failures = Vec::new();
    let mut readbacks = Vec::new();
    for case in ranges["cases"].as_array().unwrap() {
        let mut op = original.clone();
        let pointer = case["pointer"].as_str().unwrap();
        *op.pointer_mut(pointer).unwrap() = case["value"].clone();
        if let Some(lease) = case.get("lease") {
            op["result"]["state"]["lease"] = lease.clone();
        }
        for (field, value) in op["result"]["state"].as_object().unwrap() {
            let text = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            let _: () = c.hset(&w.keys()[0], field, text).unwrap();
        }
        let _: () = c
            .hset(&w.keys()[0], format!("op:{last_op}"), op.to_string())
            .unwrap();
        let before = snapshot(&mut c);
        let actual = client.apply(&w, &env, &mut policy);
        let admitted = case["admitted"] == true;
        let expected = if admitted {
            ScheduleOutcome::Already {
                phase: "scheduled".into(),
            }
        } else {
            ScheduleOutcome::InvariantHalt
        };
        let zero_effects = snapshot(&mut c) == before;
        let blocked = policy.0.exists();
        if actual != expected || !zero_effects || blocked == admitted {
            failures.push(format!("{pointer}={}: actual={actual:?}, expected={expected:?}, zero_effects={zero_effects}, blocked={blocked}", case["value"]));
        }
        readbacks.push(json!({"pointer":pointer,"value":case["value"],"outcome":format!("{actual:?}"),"zero_effects":zero_effects,"blocked":blocked}));
        if blocked {
            fs::remove_file(&policy.0).unwrap();
        }
    }
    if let Some(dir) = std::env::var_os("NATIVE_SCHEDULE_EVIDENCE_DIR") {
        fs::write(
            PathBuf::from(dir).join("lineage-range-readbacks.json"),
            serde_json::to_vec_pretty(&readbacks).unwrap(),
        )
        .unwrap();
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_batch_run_stores_every_event_and_is_keyed_by_its_batch() {
    let single = witness();
    let batch_id = "01HF7YAT000000000000000003";
    let mut value: Value = serde_json::from_slice(&source().to_bytes().unwrap()).unwrap();
    value["batch"] = json!({
        "id": batch_id,
        "events": [{
            "internal_event_id": "01HF7YAT000000000000000004",
            "event": {"id": "second", "name": "test/schedule", "data": {"n": 2}, "ts": 1_700_000_000_000_i64, "user": {}}
        }]
    });
    let parse = |value: &Value| ScheduleSourceV1::from_bytes(&serde_json::to_vec(value).unwrap());
    let batched = prepare(&parse(&value).unwrap(), 1_700_000_000_100).unwrap();

    // The prepared queue item's stored ID must use the batch ID, matching
    // Go's batch idempotency key and the direct schedule consumer's receipt.
    let function_id = value["identity"]["functionId"].as_str().unwrap();
    let logical_key = format!(
        "{}-{}",
        native_step_state::queue_item::hash_id(function_id),
        native_step_state::queue_item::hash_id(batch_id)
    );
    let expected_item_id =
        native_step_state::queue_item::hash_id(&format!("{function_id}:{logical_key}"));
    assert_eq!(batched.item_id(), expected_item_id);
    let queued: Value = serde_json::from_str(batched.queue_item()).unwrap();
    assert_eq!(queued["id"], expected_item_id);
    assert_eq!(
        queued["data"]["identifier"]["eventIDs"],
        json!([value["internal_event_id"], "01HF7YAT000000000000000004"])
    );
    let metadata_id: Value = serde_json::from_str(&batched.metadata()["id"]).unwrap();
    assert_eq!(
        metadata_id["eventIDs"],
        queued["data"]["identifier"]["eventIDs"]
    );

    // Exercise the real Valkey preflight as well as preparation. The Lua
    // validator must bind every event ID in a current batch witness to the
    // retained source before writing the queue item.
    let store = Store::new();
    let mut connection = store.connection();
    let mut client = store.client();
    let mut policy = store.policy();
    let claim = envelope(&mut client);
    assert_eq!(
        client.apply(&batched, &claim, &mut policy),
        ScheduleOutcome::Applied
    );
    let stored_item: String = connection
        .hget(batched.queue_keys()[0].as_str(), batched.item_id())
        .unwrap();
    let stored_item: Value = serde_json::from_str(&stored_item).unwrap();
    assert_eq!(
        stored_item["data"]["identifier"]["eventIDs"],
        json!([value["internal_event_id"], "01HF7YAT000000000000000004"])
    );

    let events: Vec<Value> = serde_json::from_str(batched.events()).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["name"], "test/schedule");
    assert_eq!(events[1]["id"], "second");
    assert_eq!(events[1]["data"], json!({"n": 2}));
    // Go ctx.__evtmap maps every event ID to its internal ID.
    let ctx: Value = serde_json::from_str(&batched.metadata()["ctx"]).unwrap();
    let evtmap: Value = serde_json::from_str(ctx["__evtmap"].as_str().unwrap()).unwrap();
    assert_eq!(evtmap["second"], "01HF7YAT000000000000000004");
    assert_eq!(
        evtmap["external/<>&\u{2028}-id"],
        "01HF7YAT000000000000000002"
    );
    // The run's idempotency key is `<function>-<batch ID>`, not the event ID's.
    assert_ne!(batched.queue_item(), single.queue_item());

    // A batch of one event (the timeout fired) is valid.
    value["batch"]["events"] = json!([]);
    assert!(parse(&value).is_ok());
    // Batch events are validated like the first event.
    for corrupt in [
        json!({"id": ""}),
        json!({"name": "inngest/function.failed"}),
        json!({"data": 1}),
        json!({"ts": 0}),
    ] {
        let mut bad = value.clone();
        bad["batch"]["events"] = json!([{
            "internal_event_id": "01HF7YAT000000000000000004",
            "event": {"id": "second", "name": "test/schedule", "data": {}, "ts": 1_700_000_000_000_i64, "user": {}}
        }]);
        for (field, replacement) in corrupt.as_object().unwrap() {
            bad["batch"]["events"][0]["event"][field] = replacement.clone();
        }
        assert!(parse(&bad).is_err(), "{corrupt}");
    }
    value["batch"]["id"] = json!("not-a-ulid");
    assert!(parse(&value).is_err());
}
