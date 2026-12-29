//! Topology-aware Redis connections shared by the service and native stores.
//!
//! Cluster is intentionally absent: this crate contains atomic Lua operations
//! whose key sets span more than one Cluster slot. Sentinel resolves a primary
//! and returns the same multiplexed connection type as the standalone path.

use redis::{
    ConnectionInfo, ErrorKind, RedisConnectionInfo, RedisError, TlsMode,
    aio::MultiplexedConnection,
    sentinel::{SentinelClient, SentinelNodeConnectionInfo, SentinelServerType},
};
use std::time::Duration;

/// A Redis topology supported by the native state and queue stores.
///
/// This type deliberately has no `Debug` implementation because connection
/// settings can contain credentials. Cluster is rejected while parsing the
/// service URI and cannot be constructed here.
#[derive(Clone)]
pub enum RedisConnectionTarget {
    Standalone(ConnectionInfo),
    Sentinel {
        sentinels: Vec<ConnectionInfo>,
        master_set: String,
        primary: RedisConnectionInfo,
        primary_tls: Option<TlsMode>,
    },
}

impl RedisConnectionTarget {
    /// Connect once to the configured endpoint. In Sentinel mode this resolves
    /// the named master from the Sentinel seeds; a seed is never used as a data
    /// endpoint fallback.
    pub async fn connect(
        &self,
        connect_timeout: Duration,
        response_timeout: Duration,
    ) -> Result<MultiplexedConnection, RedisError> {
        let settings = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(Some(connect_timeout))
            .set_response_timeout(Some(response_timeout));
        let connection = match self {
            Self::Standalone(info) => {
                let client = redis::Client::open(info.clone())?;
                tokio::time::timeout(
                    connect_timeout,
                    client.get_multiplexed_async_connection_with_config(&settings),
                )
                .await
                .map_err(|_| timeout_error())??
            }
            Self::Sentinel {
                sentinels,
                master_set,
                primary,
                primary_tls,
            } => {
                if sentinels.is_empty() || master_set.is_empty() {
                    return Err(RedisError::from((
                        ErrorKind::InvalidClientConfig,
                        "Sentinel requires seeds and a master set",
                    )));
                }
                let mut primary_info = SentinelNodeConnectionInfo::default()
                    .set_redis_connection_info(primary.clone());
                if let Some(tls) = primary_tls {
                    primary_info = primary_info.set_tls_mode(*tls);
                }
                let mut client = SentinelClient::build(
                    sentinels.clone(),
                    master_set.clone(),
                    Some(primary_info),
                    SentinelServerType::Master,
                )?;
                tokio::time::timeout(
                    connect_timeout,
                    client.get_async_connection_with_config(&settings),
                )
                .await
                .map_err(|_| timeout_error())??
            }
        };
        Ok(connection)
    }

    /// Readiness and every reconnect boundary require a writable standalone
    /// primary. A healthy replica answers PING, so PING alone is insufficient.
    pub async fn verify_standalone_primary(
        connection: &mut MultiplexedConnection,
        response_timeout: Duration,
    ) -> Result<(), RedisError> {
        let ping: String =
            query_with_timeout(redis::cmd("PING").query_async(connection), response_timeout)
                .await?;
        if ping != "PONG" {
            return Err(topology_error("Redis PING returned a non-PONG reply"));
        }

        let info: String = query_with_timeout(
            redis::cmd("INFO").arg("cluster").query_async(connection),
            response_timeout,
        )
        .await?;
        if !info.lines().any(|line| line.trim() == "cluster_enabled:0") {
            return Err(topology_error("Redis Cluster is not supported"));
        }

        let role: Vec<redis::Value> =
            query_with_timeout(redis::cmd("ROLE").query_async(connection), response_timeout)
                .await?;
        let role = role
            .first()
            .and_then(|value| redis::from_redis_value::<String>(value.clone()).ok());
        if role.as_deref() != Some("master") {
            return Err(topology_error("Redis endpoint is not a primary"));
        }
        Ok(())
    }

    pub fn standalone_info(&self) -> Option<&ConnectionInfo> {
        match self {
            Self::Standalone(info) => Some(info),
            Self::Sentinel { .. } => None,
        }
    }
}

async fn query_with_timeout<T>(
    query: impl std::future::Future<Output = redis::RedisResult<T>>,
    response_timeout: Duration,
) -> Result<T, RedisError> {
    tokio::time::timeout(response_timeout, query)
        .await
        .map_err(|_| timeout_error())?
}

fn timeout_error() -> RedisError {
    RedisError::from((ErrorKind::Io, "Redis topology connection timed out"))
}

fn topology_error(message: &'static str) -> RedisError {
    RedisError::from((ErrorKind::InvalidClientConfig, message))
}

#[cfg(test)]
mod tests {
    use super::{RedisConnectionTarget, RedisError};
    use redis::{ConnectionInfo, IntoConnectionInfo, RedisConnectionInfo};
    use std::{
        fs,
        net::{SocketAddr, TcpListener},
        path::PathBuf,
        process::{Child, Command, Stdio},
        time::{Duration, Instant},
    };

    struct Server {
        child: Child,
        _dir: tempfile::TempDir,
    }

    impl Server {
        fn start(config: String, sentinel: bool) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let config_path = dir.path().join(if sentinel {
                "sentinel.conf"
            } else {
                "valkey.conf"
            });
            fs::write(&config_path, config).unwrap();
            let mut command = Command::new(valkey_server());
            command
                .arg(&config_path)
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            if sentinel {
                command.arg("--sentinel");
            }
            let child = command.spawn().expect("start local Valkey process");
            Self { child, _dir: dir }
        }

        fn stop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn valkey_server() -> PathBuf {
        std::env::var_os("NATIVE_SCHEDULE_VALKEY")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
            })
    }

    fn free_addresses(count: usize) -> Vec<SocketAddr> {
        let listeners: Vec<_> = (0..count)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap())
            .collect()
    }

    fn server_config(address: SocketAddr, extra: &str, dir: &std::path::Path) -> String {
        // Avoid Valkey's default 5s delay before starting diskless replica sync.
        format!(
            "bind 127.0.0.1\nport {}\nprotected-mode no\nsave \"\"\nappendonly no\nrepl-diskless-sync-delay 0\ndir {}\nlogfile {}\n{}",
            address.port(),
            dir.display(),
            dir.join("valkey.log").display(),
            extra
        )
    }

    fn sentinel_config(address: SocketAddr, master: SocketAddr, dir: &std::path::Path) -> String {
        format!(
            "bind 127.0.0.1\nport {}\nprotected-mode no\ndir {}\nlogfile {}\nsentinel monitor local-primary 127.0.0.1 {} 1\nsentinel down-after-milliseconds local-primary 500\nsentinel failover-timeout local-primary 10000\nsentinel parallel-syncs local-primary 1\n",
            address.port(),
            dir.display(),
            dir.join("sentinel.log").display(),
            master.port()
        )
    }

    fn sentinel_seed(address: SocketAddr) -> ConnectionInfo {
        (address.ip().to_string(), address.port())
            .into_connection_info()
            .unwrap()
            .set_redis_settings(
                RedisConnectionInfo::default().set_protocol(redis::ProtocolVersion::RESP2),
            )
    }

    fn sentinel_target(address: SocketAddr) -> RedisConnectionTarget {
        RedisConnectionTarget::Sentinel {
            sentinels: vec![sentinel_seed(address)],
            master_set: "local-primary".into(),
            primary: RedisConnectionInfo::default().set_protocol(redis::ProtocolVersion::RESP2),
            primary_tls: None,
        }
    }

    async fn wait_for_primary(
        target: &RedisConnectionTarget,
        timeout: Duration,
    ) -> redis::aio::MultiplexedConnection {
        let deadline = Instant::now() + timeout;
        let mut last_error = "readiness deadline elapsed".to_owned();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "Redis did not resolve a writable primary: {last_error}"
            );
            let attempt_timeout = remaining.min(Duration::from_millis(500));
            let attempt = tokio::time::timeout(attempt_timeout, async {
                let mut connection = target.connect(attempt_timeout, attempt_timeout).await?;
                RedisConnectionTarget::verify_standalone_primary(&mut connection, attempt_timeout)
                    .await?;
                Ok::<_, RedisError>(connection)
            })
            .await;
            match attempt {
                Ok(Ok(connection)) => return connection,
                Ok(Err(error)) => last_error = error.to_string(),
                Err(_) => last_error = "primary readiness attempt timed out".to_owned(),
            }
            let delay =
                Duration::from_millis(50).min(deadline.saturating_duration_since(Instant::now()));
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }
    }

    async fn sentinel_master_address(sentinel: SocketAddr) -> redis::RedisResult<Vec<String>> {
        let client = redis::Client::open(sentinel_seed(sentinel))?;
        tokio::time::timeout(Duration::from_secs(1), async move {
            let mut connection = client.get_multiplexed_async_connection().await?;
            redis::cmd("SENTINEL")
                .arg("GET-MASTER-ADDR-BY-NAME")
                .arg("local-primary")
                .query_async(&mut connection)
                .await
        })
        .await
        .map_err(|_| RedisError::from((redis::ErrorKind::Io, "Sentinel query timed out")))?
    }

    async fn sentinel_replicas(
        sentinel: SocketAddr,
    ) -> redis::RedisResult<Vec<std::collections::HashMap<String, String>>> {
        let client = redis::Client::open(sentinel_seed(sentinel))?;
        tokio::time::timeout(Duration::from_secs(1), async move {
            let mut connection = client.get_multiplexed_async_connection().await?;
            redis::cmd("SENTINEL")
                .arg("REPLICAS")
                .arg("local-primary")
                .query_async(&mut connection)
                .await
        })
        .await
        .map_err(|_| RedisError::from((redis::ErrorKind::Io, "Sentinel query timed out")))?
    }

    #[tokio::test]
    async fn sentinel_re_resolves_a_real_master_failover() {
        let [primary_address, replica_address, sentinel_address] =
            free_addresses(3).try_into().unwrap();
        let master_dir = tempfile::tempdir().unwrap();
        let replica_dir = tempfile::tempdir().unwrap();
        let sentinel_dir = tempfile::tempdir().unwrap();

        let mut master =
            Server::start(server_config(primary_address, "", master_dir.path()), false);
        let _replica = Server::start(
            server_config(
                replica_address,
                &format!(
                    "replicaof 127.0.0.1 {}\nreplica-priority 100\n",
                    primary_address.port()
                ),
                replica_dir.path(),
            ),
            false,
        );
        // Register and verify the replica before Sentinel begins discovery.
        let readiness_budget = Duration::from_secs(12);
        let direct_readiness_started = Instant::now();
        let direct_primary_target =
            RedisConnectionTarget::Standalone(sentinel_seed(primary_address));
        let mut direct_primary = wait_for_primary(&direct_primary_target, readiness_budget).await;
        let direct_readiness_elapsed = direct_readiness_started.elapsed();
        redis::cmd("SET")
            .arg("sentinel-test-key")
            .arg("replicated-value")
            .query_async::<()>(&mut direct_primary)
            .await
            .unwrap();
        let wait_data_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let replicas: i64 = redis::cmd("WAIT")
                .arg(1)
                .arg(250)
                .query_async(&mut direct_primary)
                .await
                .unwrap();
            if replicas >= 1 {
                break;
            }
            assert!(
                Instant::now() < wait_data_deadline,
                "replica did not acknowledge the test value"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let _sentinel = Server::start(
            sentinel_config(sentinel_address, primary_address, sentinel_dir.path()),
            true,
        );
        let target = sentinel_target(sentinel_address);

        let sentinel_readiness_budget = readiness_budget.saturating_sub(direct_readiness_elapsed);
        let mut primary = wait_for_primary(&target, sentinel_readiness_budget).await;
        let initial_master = sentinel_master_address(sentinel_address).await.unwrap();
        assert_eq!(initial_master[0], "127.0.0.1");
        assert_eq!(initial_master[1], primary_address.port().to_string());
        let value: String = redis::cmd("GET")
            .arg("sentinel-test-key")
            .query_async(&mut primary)
            .await
            .unwrap();
        assert_eq!(value, "replicated-value");

        let sentinel_replica_deadline = Instant::now() + Duration::from_secs(8);
        loop {
            if let Ok(replicas) = sentinel_replicas(sentinel_address).await
                && replicas.iter().any(|replica| {
                    replica
                        .get("flags")
                        .is_some_and(|flags| flags.contains("slave") || flags.contains("replica"))
                        && replica
                            .get("master-link-status")
                            .is_some_and(|status| status == "ok")
                        && replica
                            .get("slave-priority")
                            .and_then(|priority| priority.parse::<u32>().ok())
                            .is_some_and(|priority| priority > 0)
                })
            {
                break;
            }
            assert!(
                Instant::now() < sentinel_replica_deadline,
                "Sentinel did not recognize a healthy replica"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let client = redis::Client::open(sentinel_seed(sentinel_address)).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async move {
            let mut sentinel_connection = client.get_multiplexed_async_connection().await?;
            redis::cmd("SENTINEL")
                .arg("FAILOVER")
                .arg("local-primary")
                .query_async::<String>(&mut sentinel_connection)
                .await
        })
        .await
        .unwrap()
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(address) = sentinel_master_address(sentinel_address).await
                && address.first().map(String::as_str) == Some("127.0.0.1")
                && address.get(1).map(String::as_str) == Some(&replica_address.port().to_string())
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "Sentinel did not promote the replica"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Sentinel has promoted the replica and resolved new clients to it.
        // Recreate the old primary as a replica, as a returning failed master
        // does in production, then check that its healthy PING is insufficient.
        master.stop();
        let _old_replica = Server::start(
            server_config(
                primary_address,
                &format!(
                    "replicaof 127.0.0.1 {}\nreplica-priority 100\n",
                    replica_address.port()
                ),
                master_dir.path(),
            ),
            false,
        );
        let old_replica_target = RedisConnectionTarget::Standalone(sentinel_seed(primary_address));
        let old_replica_deadline = Instant::now() + Duration::from_secs(8);
        let mut old_replica = loop {
            if let Ok(mut connection) = old_replica_target
                .connect(Duration::from_millis(500), Duration::from_millis(500))
                .await
            {
                let pong: redis::RedisResult<String> =
                    redis::cmd("PING").query_async(&mut connection).await;
                let role: redis::RedisResult<Vec<redis::Value>> =
                    redis::cmd("ROLE").query_async(&mut connection).await;
                let role = role.ok().and_then(|values| {
                    values
                        .first()
                        .and_then(|value| redis::from_redis_value::<String>(value.clone()).ok())
                });
                if matches!(pong, Ok(ref response) if response == "PONG")
                    && role.as_deref().is_some_and(|role| role != "master")
                {
                    break connection;
                }
            }
            assert!(
                Instant::now() < old_replica_deadline,
                "the returning old primary did not become a healthy replica"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let pong: String = redis::cmd("PING")
            .query_async(&mut old_replica)
            .await
            .unwrap();
        assert_eq!(pong, "PONG");
        assert!(
            RedisConnectionTarget::verify_standalone_primary(
                &mut old_replica,
                Duration::from_secs(1),
            )
            .await
            .is_err()
        );
        let mut re_resolved = wait_for_primary(&target, Duration::from_secs(8)).await;
        let value: String = redis::cmd("GET")
            .arg("sentinel-test-key")
            .query_async(&mut re_resolved)
            .await
            .unwrap();
        assert_eq!(value, "replicated-value");
    }

    #[tokio::test]
    async fn sentinel_unready_seed_is_not_used_as_a_data_primary() {
        let [address] = free_addresses(1).try_into().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let _ordinary_server = Server::start(server_config(address, "", dir.path()), false);
        let target = RedisConnectionTarget::Sentinel {
            sentinels: vec![sentinel_seed(address)],
            master_set: "not-a-sentinel-service".into(),
            primary: RedisConnectionInfo::default(),
            primary_tls: None,
        };

        assert!(
            target
                .connect(Duration::from_millis(500), Duration::from_millis(500))
                .await
                .is_err(),
            "a normal Redis master must not be used as a Sentinel seed fallback"
        );
    }
}
