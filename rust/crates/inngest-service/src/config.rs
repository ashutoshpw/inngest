use crate::auth;
use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

pub struct Config {
    pub listen_addr: SocketAddr,
    pub sqlite_path: PathBuf,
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
}

const MAX_DEPENDENCY_TIMEOUT_MS: u64 = 60_000;

/// Go: queue defaultNumWorkers (consts.go), overridden with WithNumWorkers.
pub const DEFAULT_QUEUE_WORKERS: usize = 100;
const MAX_QUEUE_WORKERS: usize = 10_000;

/// `INGEST_QUEUE_WORKERS`: how many queue items may execute at once.
pub fn queue_workers_from_env() -> Result<usize, String> {
    match std::env::var("INGEST_QUEUE_WORKERS") {
        Ok(value) => parse_queue_workers(&value),
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_QUEUE_WORKERS),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err("INGEST_QUEUE_WORKERS must contain UTF-8 text".to_owned())
        }
    }
}

fn parse_queue_workers(value: &str) -> Result<usize, String> {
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
            "INGEST_SIGNING_KEY",
            "INGEST_EVENT_KEYS",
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

    fn from_pairs<K, V, I>(pairs: I) -> Result<Self, String>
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

        let signing_key = required(&values, "INGEST_SIGNING_KEY")?;
        if auth::normalize_key(&signing_key).is_empty() {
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
        let password = required(&values, "INGEST_VALKEY_PASSWORD")?;
        if password.is_empty() {
            return Err("INGEST_VALKEY_PASSWORD must not be empty".to_owned());
        }
        let username = values
            .get("INGEST_VALKEY_USERNAME")
            .filter(|value| !value.is_empty())
            .cloned();

        Ok(Self {
            listen_addr,
            sqlite_path: PathBuf::from(sqlite_path),
            signing_key,
            event_keys,
            valkey: ValkeyConfig {
                host,
                port,
                username,
                password,
                connect_timeout: timeout(&values, "INGEST_VALKEY_CONNECT_TIMEOUT_MS", 2_000)?,
                command_timeout: timeout(&values, "INGEST_VALKEY_COMMAND_TIMEOUT_MS", 1_000)?,
            },
        })
    }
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
    use super::{Config, parse_queue_workers};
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
        assert_eq!(parse_queue_workers("4"), Ok(4));
        for value in ["0", "-1", "10001", "many", ""] {
            assert!(parse_queue_workers(value).is_err(), "{value}");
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
