//! An isolated Valkey per test, and a dump of everything in it.
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

pub struct Valkey {
    child: Child,
    _dir: tempfile::TempDir,
    pub connection: MultiplexedConnection,
}
impl Drop for Valkey {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
pub async fn valkey() -> Valkey {
    let dir = tempfile::tempdir().unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
        .map(PathBuf::from)
        .unwrap_or_else(|| "/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server".into());
    let mut child = Command::new(binary)
        .args(["--bind", "127.0.0.1", "--save", "", "--port"])
        .arg(port.to_string())
        .arg("--dir")
        .arg(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("set NATIVE_SCHEDULE_VALKEY to a local Valkey 8.0.11 binary");
    let client = redis::Client::open(format!("redis://127.0.0.1:{port}")).unwrap();
    let start = Instant::now();
    loop {
        match client.get_multiplexed_async_connection().await {
            Ok(connection) => {
                return Valkey {
                    child,
                    _dir: dir,
                    connection,
                };
            }
            Err(error) if start.elapsed() > Duration::from_secs(5) => {
                let _ = child.kill();
                panic!("isolated Valkey failed to start: {error}");
            }
            Err(_) => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

/// Every key in Valkey, shaped like the fixture's dumps.
#[allow(dead_code)] // Not every test binary that starts a Valkey dumps it.
pub async fn dump(connection: &mut MultiplexedConnection) -> Value {
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg("*")
        .query_async(connection)
        .await
        .unwrap();
    let mut result = BTreeMap::new();
    for key in keys {
        let kind: String = redis::cmd("TYPE")
            .arg(&key)
            .query_async(connection)
            .await
            .unwrap();
        let ttl: i64 = redis::cmd("TTL")
            .arg(&key)
            .query_async(connection)
            .await
            .unwrap();
        let value = match kind.as_str() {
            "string" => json!(
                redis::cmd("GET")
                    .arg(&key)
                    .query_async::<String>(connection)
                    .await
                    .unwrap()
            ),
            "hash" => json!(
                redis::cmd("HGETALL")
                    .arg(&key)
                    .query_async::<BTreeMap<String, String>>(connection)
                    .await
                    .unwrap()
            ),
            "list" => json!(
                redis::cmd("LRANGE")
                    .arg(&key)
                    .arg(0)
                    .arg(-1)
                    .query_async::<Vec<String>>(connection)
                    .await
                    .unwrap()
            ),
            "zset" => {
                let members: Vec<(String, f64)> = redis::cmd("ZRANGE")
                    .arg(&key)
                    .arg(0)
                    .arg(-1)
                    .arg("WITHSCORES")
                    .query_async(connection)
                    .await
                    .unwrap();
                // Scores here are whole numbers, which the Go fixtures print as such.
                members
                    .into_iter()
                    .map(|(member, score)| json!([member, score as i64]))
                    .collect()
            }
            "set" => json!(
                redis::cmd("SMEMBERS")
                    .arg(&key)
                    .query_async::<Vec<String>>(connection)
                    .await
                    .unwrap()
            ),
            other => panic!("unexpected key type {other}"),
        };
        result.insert(
            key,
            json!({"type": kind, "expires": ttl > 0, "value": value}),
        );
    }
    json!(result)
}
