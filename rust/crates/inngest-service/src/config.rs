use crate::{auth, redis_uri};
use native_step_state::redis_connection::RedisConnectionTarget;
use redis::{
    ConnectionInfo, IntoConnectionInfo, ProtocolVersion, RedisConnectionInfo, RedisResult,
};
use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

/// Go `config.ServerKind`, sent as `X-Inngest-Server-Kind`. `Dev` is `inngest
/// dev` (no keys needed); `Cloud` is `inngest start`, which runs with
/// `RequireKeys`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServerKind {
    Dev,
    Cloud,
}

impl ServerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dev => "dev",
            Self::Cloud => "cloud",
        }
    }

    pub(crate) fn require_keys(self) -> bool {
        self == Self::Cloud
    }
}

pub struct Config {
    pub listen_addr: SocketAddr,
    pub sqlite_path: PathBuf,
    /// `INGEST_SERVER_KIND` (`cloud` by default, or `dev`).
    pub server_kind: ServerKind,
    /// Empty only in a dev server: nothing is authenticated or signed.
    pub signing_key: String,
    pub event_keys: Vec<String>,
    pub valkey: ValkeyConfig,
}

#[derive(Clone)]
pub struct ValkeyConfig {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: String,
    pub connect_timeout: Duration,
    pub command_timeout: Duration,
    /// `INGEST_REDIS_URI` (Go `--redis-uri`), parsed. It replaces the host,
    /// port and login above, and may be remote, standalone TLS or Sentinel.
    /// Sentinel over TLS is rejected until the URI contract can provide
    /// separate Sentinel TLS settings without exposing primary credentials.
    pub uri: Option<RedisConnectionTarget>,
}

impl ValkeyConfig {
    pub(crate) fn connection_target(&self) -> Result<RedisConnectionTarget, String> {
        if let Some(target) = &self.uri {
            return Ok(target.clone());
        }
        self.discrete_connection_info()
            .map(RedisConnectionTarget::Standalone)
            .map_err(|_| "invalid Valkey host or port".to_owned())
    }

    fn discrete_connection_info(&self) -> RedisResult<ConnectionInfo> {
        let mut settings = RedisConnectionInfo::default()
            .set_password(&self.password)
            .set_protocol(ProtocolVersion::RESP2)
            .set_skip_set_lib_name();
        if let Some(username) = &self.username {
            settings = settings.set_username(username);
        }
        Ok((self.host.clone(), self.port)
            .into_connection_info()?
            .set_redis_settings(settings))
    }
}

/// Settings that `INGEST_REDIS_URI` replaces.
const URI_REPLACES: [&str; 4] = [
    "INGEST_VALKEY_HOST",
    "INGEST_VALKEY_PORT",
    "INGEST_VALKEY_USERNAME",
    "INGEST_VALKEY_PASSWORD",
];

const MAX_DEPENDENCY_TIMEOUT_MS: u64 = 60_000;

/// Go: queue defaultNumWorkers (consts.go), overridden with WithNumWorkers.
pub const DEFAULT_QUEUE_WORKERS: usize = 100;
const MAX_QUEUE_WORKERS: usize = 10_000;

/// `INGEST_QUEUE_WORKERS`: how many queue items may execute at once.
pub fn queue_workers_from_env() -> Result<usize, String> {
    match std::env::var("INGEST_QUEUE_WORKERS") {
        Ok(value) => queue_workers_from_value(Some(&value)),
        Err(std::env::VarError::NotPresent) => queue_workers_from_value(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err("INGEST_QUEUE_WORKERS must contain UTF-8 text".to_owned())
        }
    }
}

pub(crate) fn queue_workers_from_value(value: Option<&str>) -> Result<usize, String> {
    let Some(value) = value else {
        return Ok(DEFAULT_QUEUE_WORKERS);
    };
    value
        .parse::<usize>()
        .ok()
        .filter(|workers| (1..=MAX_QUEUE_WORKERS).contains(workers))
        .ok_or_else(|| {
            format!("INGEST_QUEUE_WORKERS must be an integer from 1 to {MAX_QUEUE_WORKERS}")
        })
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        // Read only owned keys: an unrelated non-UTF-8 environment value must
        // not panic before the service can report its own configuration errors.
        let mut pairs = Vec::new();
        for name in [
            "INGEST_LISTEN_ADDR",
            "INGEST_SQLITE_PATH",
            "INGEST_SERVER_KIND",
            "INGEST_SIGNING_KEY",
            "INGEST_EVENT_KEYS",
            "INGEST_REDIS_URI",
            "INGEST_VALKEY_HOST",
            "INGEST_VALKEY_PORT",
            "INGEST_VALKEY_USERNAME",
            "INGEST_VALKEY_PASSWORD",
            "INGEST_VALKEY_CONNECT_TIMEOUT_MS",
            "INGEST_VALKEY_COMMAND_TIMEOUT_MS",
        ] {
            match std::env::var(name) {
                Ok(value) => pairs.push((name, value)),
                Err(std::env::VarError::NotPresent) => {}
                Err(std::env::VarError::NotUnicode(_)) => {
                    return Err(format!("{name} must contain UTF-8 text"));
                }
            }
        }
        Self::from_pairs(pairs)
    }

    pub(crate) fn from_pairs<K, V, I>(pairs: I) -> Result<Self, String>
    where
        K: Into<String>,
        V: Into<String>,
        I: IntoIterator<Item = (K, V)>,
    {
        let values: HashMap<String, String> = pairs
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect();

        let listen_addr = values
            .get("INGEST_LISTEN_ADDR")
            .map(String::as_str)
            .unwrap_or("127.0.0.1:8288")
            .parse::<SocketAddr>()
            .map_err(|_| "INGEST_LISTEN_ADDR must be an IP:port address".to_owned())?;

        let sqlite_path = required(&values, "INGEST_SQLITE_PATH")?;
        if sqlite_path.trim().is_empty() || sqlite_path == ":memory:" {
            return Err("INGEST_SQLITE_PATH must name a durable SQLite file".to_owned());
        }

        let server_kind = match values.get("INGEST_SERVER_KIND").map(String::as_str) {
            None | Some("cloud") => ServerKind::Cloud,
            Some("dev") => ServerKind::Dev,
            Some(_) => return Err("INGEST_SERVER_KIND must be dev or cloud".to_owned()),
        };
        let signing_key = if server_kind.require_keys() {
            required(&values, "INGEST_SIGNING_KEY")?
        } else {
            values
                .get("INGEST_SIGNING_KEY")
                .cloned()
                .unwrap_or_default()
        };
        // A configured key that is only its prefix is a mistake in either mode.
        if (server_kind.require_keys() || !signing_key.is_empty())
            && auth::normalize_key(&signing_key).is_empty()
        {
            return Err("INGEST_SIGNING_KEY must not be empty".to_owned());
        }

        let event_keys = values
            .get("INGEST_EVENT_KEYS")
            .into_iter()
            .flat_map(|value| value.split(','))
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();

        // Go: an empty --redis-uri is an unset one.
        let uri = match values.get("INGEST_REDIS_URI").filter(|uri| !uri.is_empty()) {
            Some(uri) => {
                if let Some(name) = URI_REPLACES.iter().find(|name| values.contains_key(**name)) {
                    return Err(format!("set either INGEST_REDIS_URI or {name}, not both"));
                }
                Some(redis_uri::parse(uri)?)
            }
            None => None,
        };
        let mut valkey = match &uri {
            Some(_) => ValkeyConfig {
                host: String::new(),
                port: 0,
                username: None,
                password: String::new(),
                connect_timeout: Duration::ZERO,
                command_timeout: Duration::ZERO,
                uri: None,
            },
            None => loopback_valkey(&values)?,
        };
        valkey.connect_timeout = timeout(&values, "INGEST_VALKEY_CONNECT_TIMEOUT_MS", 2_000)?;
        valkey.command_timeout = timeout(&values, "INGEST_VALKEY_COMMAND_TIMEOUT_MS", 1_000)?;
        if let Some(uri) = uri {
            valkey.connect_timeout = uri.connect_timeout.unwrap_or(valkey.connect_timeout);
            valkey.uri = Some(uri.target);
        }

        Ok(Self {
            listen_addr,
            sqlite_path: PathBuf::from(sqlite_path),
            server_kind,
            signing_key,
            event_keys,
            valkey,
        })
    }
}

/// The INGEST_VALKEY_* settings: an authenticated loopback server. The caller
/// sets the timeouts.
fn loopback_valkey(values: &HashMap<String, String>) -> Result<ValkeyConfig, String> {
    let host = values
        .get("INGEST_VALKEY_HOST")
        .cloned()
        .unwrap_or_else(|| "127.0.0.1".to_owned());
    if host.trim().is_empty() {
        return Err("INGEST_VALKEY_HOST must not be empty".to_owned());
    }
    if !is_loopback_host(&host) {
        return Err("plaintext Valkey connections are limited to loopback hosts".to_owned());
    }
    let port = values
        .get("INGEST_VALKEY_PORT")
        .map(String::as_str)
        .unwrap_or("6379")
        .parse::<u16>()
        .ok()
        .filter(|port| *port != 0)
        .ok_or_else(|| "INGEST_VALKEY_PORT must be a port from 1 to 65535".to_owned())?;
    let password = required(values, "INGEST_VALKEY_PASSWORD")?;
    if password.is_empty() {
        return Err("INGEST_VALKEY_PASSWORD must not be empty".to_owned());
    }
    let username = values
        .get("INGEST_VALKEY_USERNAME")
        .filter(|value| !value.is_empty())
        .cloned();

    Ok(ValkeyConfig {
        host,
        port,
        username,
        password,
        connect_timeout: Duration::ZERO,
        command_timeout: Duration::ZERO,
        uri: None,
    })
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn required(values: &HashMap<String, String>, name: &str) -> Result<String, String> {
    values
        .get(name)
        .cloned()
        .ok_or_else(|| format!("{name} is required"))
}

fn timeout(
    values: &HashMap<String, String>,
    name: &str,
    default_ms: u64,
) -> Result<Duration, String> {
    let millis = match values.get(name) {
        Some(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| (1..=MAX_DEPENDENCY_TIMEOUT_MS).contains(value))
            .ok_or_else(|| {
                format!("{name} must be an integer from 1 to {MAX_DEPENDENCY_TIMEOUT_MS}")
            })?,
        None => default_ms,
    };
    Ok(Duration::from_millis(millis))
}

#[cfg(test)]
mod tests {
    use super::{Config, ServerKind, queue_workers_from_value};
    use native_step_state::redis_connection::RedisConnectionTarget;
    use std::collections::HashMap;

    fn valid() -> HashMap<&'static str, &'static str> {
        HashMap::from([
            ("INGEST_SQLITE_PATH", "/tmp/inngest-service-test.sqlite"),
            ("INGEST_SIGNING_KEY", "signkey-test-secret"),
            ("INGEST_VALKEY_PASSWORD", "valkey-secret"),
        ])
    }

    #[test]
    fn queue_workers_are_bounded() {
        assert_eq!(queue_workers_from_value(Some("4")), Ok(4));
        for value in ["0", "-1", "10001", "many", ""] {
            assert!(queue_workers_from_value(Some(value)).is_err(), "{value}");
        }
    }

    #[test]
    fn requires_explicit_database_and_authenticated_valkey() {
        let mut values = valid();
        values.remove("INGEST_VALKEY_PASSWORD");
        let error = Config::from_pairs(values).err().unwrap();
        assert_eq!(error, "INGEST_VALKEY_PASSWORD is required");

        let mut values = valid();
        values.remove("INGEST_SQLITE_PATH");
        let error = Config::from_pairs(values).err().unwrap();
        assert_eq!(error, "INGEST_SQLITE_PATH is required");
    }

    #[test]
    fn rejects_ephemeral_sqlite_and_invalid_timeouts_without_echoing_secrets() {
        let mut values = valid();
        values.insert("INGEST_SQLITE_PATH", ":memory:");
        assert_eq!(
            Config::from_pairs(values).err().unwrap(),
            "INGEST_SQLITE_PATH must name a durable SQLite file"
        );

        let mut values = valid();
        values.insert("INGEST_VALKEY_COMMAND_TIMEOUT_MS", "0");
        let error = Config::from_pairs(values).err().unwrap();
        assert_eq!(
            error,
            "INGEST_VALKEY_COMMAND_TIMEOUT_MS must be an integer from 1 to 60000"
        );
        assert!(!error.contains("valkey-secret"));

        let mut values = valid();
        values.insert("INGEST_VALKEY_CONNECT_TIMEOUT_MS", "60001");
        assert_eq!(
            Config::from_pairs(values).err().unwrap(),
            "INGEST_VALKEY_CONNECT_TIMEOUT_MS must be an integer from 1 to 60000"
        );
    }

    #[test]
    fn parses_explicit_event_keys_and_discards_empty_entries() {
        let mut values = valid();
        values.insert("INGEST_EVENT_KEYS", "first-key, second-key,, ");
        let config = Config::from_pairs(values).unwrap();
        assert_eq!(config.event_keys, vec!["first-key", "second-key"]);
    }

    #[test]
    fn only_a_dev_server_starts_without_a_signing_key() {
        let mut values = valid();
        assert_eq!(
            Config::from_pairs(values.clone()).unwrap().server_kind,
            ServerKind::Cloud
        );
        values.remove("INGEST_SIGNING_KEY");
        assert_eq!(
            Config::from_pairs(values.clone()).err().unwrap(),
            "INGEST_SIGNING_KEY is required"
        );
        values.insert("INGEST_SERVER_KIND", "dev");
        let config = Config::from_pairs(values.clone()).unwrap();
        assert_eq!(config.server_kind, ServerKind::Dev);
        assert!(config.signing_key.is_empty());
        values.insert("INGEST_SERVER_KIND", "Dev");
        assert_eq!(
            Config::from_pairs(values).err().unwrap(),
            "INGEST_SERVER_KIND must be dev or cloud"
        );
    }

    #[test]
    fn a_redis_uri_replaces_the_loopback_settings() {
        let mut values = valid();
        values.remove("INGEST_VALKEY_PASSWORD");
        values.insert(
            "INGEST_REDIS_URI",
            "rediss://app:secret@cache.example.com:6380/2",
        );
        let valkey = Config::from_pairs(values.clone()).unwrap().valkey;
        let info = match valkey.connection_target().unwrap() {
            RedisConnectionTarget::Standalone(info) => info,
            RedisConnectionTarget::Sentinel { .. } => panic!("expected standalone target"),
        };
        assert!(matches!(
            info.addr(),
            redis::ConnectionAddr::TcpTls { host, port: 6380, insecure: false, .. }
                if host == "cache.example.com"
        ));
        assert_eq!(info.redis_settings().db(), 2);
        assert_eq!(valkey.connect_timeout.as_millis(), 2_000);

        values.insert("INGEST_REDIS_URI", "redis://cache?dial_timeout=7s");
        let valkey = Config::from_pairs(values.clone()).unwrap().valkey;
        assert_eq!(valkey.connect_timeout.as_secs(), 7);

        values.insert("INGEST_VALKEY_PASSWORD", "valkey-secret");
        assert_eq!(
            Config::from_pairs(values.clone()).err().unwrap(),
            "set either INGEST_REDIS_URI or INGEST_VALKEY_PASSWORD, not both"
        );

        // Empty means unset, as Go's flag.
        values.insert("INGEST_REDIS_URI", "");
        assert!(Config::from_pairs(values).unwrap().valkey.uri.is_none());
    }

    #[test]
    fn rejects_empty_normalized_signing_keys_and_non_loopback_plaintext_valkey() {
        let mut values = valid();
        values.insert("INGEST_SIGNING_KEY", "signkey-test-");
        assert_eq!(
            Config::from_pairs(values).err().unwrap(),
            "INGEST_SIGNING_KEY must not be empty"
        );

        let mut values = valid();
        values.insert("INGEST_VALKEY_HOST", "valkey.internal");
        assert_eq!(
            Config::from_pairs(values).err().unwrap(),
            "plaintext Valkey connections are limited to loopback hosts"
        );

        let mut values = valid();
        values.insert("INGEST_VALKEY_HOST", "::1");
        assert!(Config::from_pairs(values).is_ok());
    }
}
