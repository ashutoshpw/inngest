//! Go-compatible command configuration loading (`cmd/internal/config`).
//!
//! Inputs are supplied by the caller so discovery and precedence can be used
//! without mutating process-global environment variables.

use serde_json::Value;
use std::{collections::HashMap, fs, path::Path};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Command {
    Dev,
    Start,
}

pub(crate) struct LoadInput<'a> {
    pub explicit_path: Option<&'a Path>,
    pub cwd: &'a Path,
    pub home: Option<&'a Path>,
    pub env: &'a [(String, String)],
    pub command: Command,
}

#[derive(Clone, Debug)]
pub(crate) struct Settings {
    values: HashMap<String, Value>,
    warnings: Vec<String>,
    command: Command,
}

impl Settings {
    pub(crate) fn load(input: LoadInput<'_>) -> Result<Self, String> {
        let env_config = input
            .env
            .iter()
            .find(|(name, _)| name == "INNGEST_CONFIG")
            .map(|(_, value)| value.as_str())
            .filter(|value| !value.is_empty());
        let explicit_path = input
            .explicit_path
            .filter(|path| !path.as_os_str().is_empty());

        let mut warnings = Vec::new();
        let mut values = if let Some(path) = explicit_path.or_else(|| env_config.map(Path::new)) {
            read_config(path)
                .map_err(|error| format!("error reading config file {}: {error}", path.display()))?
        } else {
            discover_config(input.cwd, input.home, &mut warnings)
        };

        // Go `INNGEST_*` values override a discovered or explicit config file.
        for (name, value) in input.env {
            let Some(suffix) = name.strip_prefix("INNGEST_") else {
                continue;
            };
            if suffix == "CONFIG" {
                continue;
            }
            let key = setting_key(suffix);
            values.insert(key.clone(), environment_value(&key, value));
        }

        // Keep the Rust service's existing `INGEST_*` environment interface as
        // a fallback. It must not replace either Go-compatible source.
        for (name, value) in input.env {
            let Some(suffix) = name.strip_prefix("INGEST_") else {
                continue;
            };
            let (key, legacy_list) = legacy_setting_key(suffix);
            if values.contains_key(&key) {
                continue;
            }
            let parsed = if legacy_list {
                Value::Array(
                    value
                        .split(',')
                        .map(str::trim)
                        .filter(|entry| !entry.is_empty())
                        .map(|entry| Value::String(entry.to_owned()))
                        .collect(),
                )
            } else {
                environment_value(&key, value)
            };
            values.insert(key, parsed);
        }

        let settings = Self {
            values,
            warnings,
            command: input.command,
        };
        settings.validate_known_types()?;
        Ok(settings)
    }

    pub(crate) fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// Whether a non-default file or environment setting was supplied. This
    /// lets the CLI fail closed for flags whose behavior is not implemented.
    pub(crate) fn is_set(&self, key: &str) -> bool {
        !self.ignored_for_command(key) && self.values.contains_key(key)
    }

    /// CLI values are already parsed by Clap. An `Some("")` remains explicit,
    /// while an empty value from config or the environment falls back to the
    /// command default, matching Go `GetValue`.
    pub(crate) fn get_string(&self, key: &str, cli: Option<&str>, default: &str) -> String {
        if self.ignored_for_command(key) {
            return default.to_owned();
        }
        if let Some(value) = cli {
            return value.to_owned();
        }
        self.values
            .get(key)
            .and_then(scalar_string)
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| default.to_owned())
    }

    /// Empty and null configured integers are zero; an invalid `port` string
    /// also becomes zero because Go stores that field as a string before
    /// `koanf.Int` converts it.
    pub(crate) fn get_int(&self, key: &str, cli: Option<i64>, default: i64) -> i64 {
        if self.ignored_for_command(key) {
            return default;
        }
        if let Some(value) = cli {
            return value;
        }
        let Some(value) = self.values.get(key) else {
            return default;
        };
        if key == "port" {
            return go_port(value);
        }
        match value {
            Value::Null => 0,
            Value::Number(number) => number.as_i64().unwrap_or(0),
            Value::String(text) => text.parse().unwrap_or(0),
            _ => 0,
        }
    }

    /// Empty and null configured booleans are false. Explicit CLI false still
    /// takes precedence because `Option<bool>` distinguishes it from omission.
    pub(crate) fn get_bool(&self, key: &str, cli: Option<bool>, default: bool) -> bool {
        if self.ignored_for_command(key) {
            return default;
        }
        if let Some(value) = cli {
            return value;
        }
        let Some(value) = self.values.get(key) else {
            return default;
        };
        go_bool(value).unwrap_or(false)
    }

    /// Go only comma-splits the two environment list settings. A scalar list
    /// value in a config file is intentionally ignored.
    pub(crate) fn get_string_list(&self, key: &str, cli: Option<&[String]>) -> Vec<String> {
        if self.ignored_for_command(key) {
            return Vec::new();
        }
        if let Some(value) = cli {
            return value.to_vec();
        }
        let Some(Value::Array(values)) = self.values.get(key) else {
            return Vec::new();
        };
        values.iter().filter_map(scalar_string).collect()
    }

    fn ignored_for_command(&self, key: &str) -> bool {
        matches!(
            (self.command, key),
            (Command::Dev, "signing-key" | "event-key")
                | (Command::Start, "no-discovery" | "no-poll")
        )
    }

    fn validate_known_types(&self) -> Result<(), String> {
        for key in STRING_SETTINGS {
            if let Some(value) = self.values.get(*key)
                && !matches!(
                    value,
                    Value::Null | Value::String(_) | Value::Number(_) | Value::Bool(_)
                )
            {
                return Err(format!("invalid {key}: expected a scalar value"));
            }
        }

        for key in INTEGER_SETTINGS {
            let Some(value) = self.values.get(*key) else {
                continue;
            };
            let valid = match value {
                Value::Null => true,
                Value::Number(number) => number.as_i64().is_some(),
                Value::String(text) if text.is_empty() => true,
                Value::String(text) => text.parse::<i64>().is_ok(),
                _ => false,
            };
            if !valid {
                return Err(format!("invalid {key}: expected an integer"));
            }
        }

        for key in BOOLEAN_SETTINGS {
            if let Some(value) = self.values.get(*key)
                && go_bool(value).is_none()
            {
                return Err(format!("invalid {key}: expected a boolean"));
            }
        }

        for key in STRING_LIST_SETTINGS {
            let Some(value) = self.values.get(*key) else {
                continue;
            };
            let Some(values) = value.as_array() else {
                // Koanf's string-list getter ignores scalar config-file values.
                continue;
            };
            if values.iter().any(|entry| scalar_string(entry).is_none()) {
                return Err(format!("invalid {key}: expected a list of scalar values"));
            }
        }
        Ok(())
    }
}

const STRING_SETTINGS: &[&str] = &[
    "host",
    "api-host",
    "port",
    "signing-key",
    "redis-uri",
    "postgres-uri",
    "connect-gateway-grpc-ip",
    "connect-executor-grpc-ip",
    "sqlite-dir",
    "system-trace-endpoint",
    "system-trace-url-path",
];

const INTEGER_SETTINGS: &[&str] = &[
    "api-port",
    "poll-interval",
    "retry-interval",
    "queue-workers",
    "tick",
    "connect-gateway-port",
    "connect-gateway-grpc-port",
    "connect-executor-grpc-port",
    "postgres-max-idle-conns",
    "postgres-max-open-conns",
    "postgres-conn-max-idle-time",
    "postgres-conn-max-lifetime",
];

const BOOLEAN_SETTINGS: &[&str] = &["no-discovery", "no-poll", "prod", "persist"];
const STRING_LIST_SETTINGS: &[&str] = &["sdk-url", "event-key"];

fn discover_config(
    cwd: &Path,
    home: Option<&Path>,
    warnings: &mut Vec<String>,
) -> HashMap<String, Value> {
    let mut directories = Vec::new();
    let mut current = Some(cwd);
    while let Some(directory) = current {
        directories.push(directory.to_path_buf());
        let parent = directory.parent();
        if parent == Some(directory) || parent.is_none() {
            break;
        }
        current = parent;
    }
    if let Some(home) = home {
        directories.push(home.join(".config").join("inngest"));
    }

    for directory in directories {
        for name in ["inngest.json", "inngest.yaml", "inngest.yml"] {
            let path = directory.join(name);
            if fs::metadata(&path).is_err() {
                continue;
            }
            match read_config(&path) {
                Ok(values) => return values,
                Err(error) => warnings.push(format!(
                    "error reading config file {}: {error}",
                    path.display()
                )),
            }
        }
    }
    HashMap::new()
}

fn read_config(path: &Path) -> Result<HashMap<String, Value>, String> {
    let bytes = fs::read(path).map_err(|error| error.to_string())?;
    let extension = path
        .extension()
        .and_then(|value| value.to_str())
        .unwrap_or("");
    let parsed = match extension {
        "json" => parse_json(&bytes),
        "yaml" | "yml" => parse_yaml(&bytes),
        "" => parse_yaml(&bytes)
            .or_else(|_| parse_json(&bytes))
            .map_err(|error| format!("config file must be JSON or YAML: {error}")),
        _ => parse_yaml(&bytes),
    }
    .map_err(|error| format!("error parsing config file: {error}"))?;
    match parsed {
        Value::Object(object) => Ok(object.into_iter().collect()),
        _ => Err("config file must contain an object".to_owned()),
    }
}

fn parse_json(bytes: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(bytes).map_err(|error| error.to_string())
}

fn parse_yaml(bytes: &[u8]) -> Result<Value, String> {
    serde_yaml::from_slice(bytes).map_err(|error| error.to_string())
}

fn setting_key(suffix: &str) -> String {
    suffix.to_ascii_lowercase().replace('_', "-")
}

fn legacy_setting_key(suffix: &str) -> (String, bool) {
    match suffix {
        "EVENT_KEYS" => ("event-key".to_owned(), true),
        "SDK_URLS" => ("sdk-url".to_owned(), true),
        _ => (setting_key(suffix), false),
    }
}

/// `koanf.Int()` parses a string as float64 before converting it to an int.
/// Rust's float-to-int cast saturates out-of-range values, so reject those
/// before conversion and let the existing invalid-port path report them.
fn go_port(value: &Value) -> i64 {
    let number = match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.parse::<f64>().ok(),
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => return 0,
    };
    let Some(number) = number else { return 0 };
    const I64_MIN_AS_F64: f64 = -9_223_372_036_854_775_808.0;
    const I64_UPPER_EXCLUSIVE_AS_F64: f64 = 9_223_372_036_854_775_808.0;
    if !number.is_finite() || !(I64_MIN_AS_F64..I64_UPPER_EXCLUSIVE_AS_F64).contains(&number) {
        return i64::MAX;
    }
    number.trunc() as i64
}

fn environment_value(key: &str, value: &str) -> Value {
    if matches!(key, "sdk-url" | "event-key") {
        Value::Array(
            value
                .split(',')
                .map(|entry| Value::String(entry.to_owned()))
                .collect(),
        )
    } else {
        Value::String(value.to_owned())
    }
}

fn scalar_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => Some(String::new()),
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        Value::Array(_) | Value::Object(_) => None,
    }
}

fn go_bool(value: &Value) -> Option<bool> {
    match value {
        Value::Null => Some(false),
        Value::Bool(value) => Some(*value),
        Value::Number(value) => match value.as_i64()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        },
        Value::String(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "t" | "true" => Some(true),
            "0" | "f" | "false" | "" => Some(false),
            _ => None,
        },
        Value::Array(_) | Value::Object(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{Command, LoadInput, Settings};
    use std::{fs, path::Path};
    use tempfile::TempDir;

    fn load(
        cwd: &Path,
        home: Option<&Path>,
        explicit_path: Option<&Path>,
        entries: &[(&str, &str)],
        command: Command,
    ) -> Result<Settings, String> {
        let env: Vec<(String, String)> = entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        Settings::load(LoadInput {
            explicit_path,
            cwd,
            home,
            env: &env,
            command,
        })
    }

    #[test]
    fn discovers_nearest_parent_then_home_config() {
        let temp = TempDir::new().unwrap();
        let parent = temp.path().join("workspace");
        let cwd = parent.join("app");
        let home = temp.path().join("home");
        fs::create_dir_all(&cwd).unwrap();
        fs::create_dir_all(home.join(".config/inngest")).unwrap();
        fs::write(parent.join("inngest.json"), r#"{"host":"parent"}"#).unwrap();
        fs::write(cwd.join("inngest.yaml"), "host: nearest\n").unwrap();
        fs::write(
            home.join(".config/inngest/inngest.json"),
            r#"{"host":"home"}"#,
        )
        .unwrap();

        let settings = load(&cwd, Some(&home), None, &[], Command::Dev).unwrap();
        assert_eq!(settings.get_string("host", None, "default"), "nearest");
        fs::remove_file(cwd.join("inngest.yaml")).unwrap();
        let settings = load(&cwd, Some(&home), None, &[], Command::Dev).unwrap();
        assert_eq!(settings.get_string("host", None, "default"), "parent");
        fs::remove_file(parent.join("inngest.json")).unwrap();
        let settings = load(&cwd, Some(&home), None, &[], Command::Dev).unwrap();
        assert_eq!(settings.get_string("host", None, "default"), "home");
    }

    #[test]
    fn config_environment_and_cli_precedence_and_port_float_conversion() {
        let temp = TempDir::new().unwrap();
        let discovered = temp.path().join("inngest.json");
        let explicit = temp.path().join("explicit.yaml");
        let env_config = temp.path().join("environment.json");
        fs::write(&discovered, r#"{"host":"discovered"}"#).unwrap();
        fs::write(
            &explicit,
            "host: explicit\nport: 8288.9\nqueue-workers: 42\n",
        )
        .unwrap();
        fs::write(&env_config, r#"{"host":"env-file","queue-workers":99}"#).unwrap();

        let settings = load(
            temp.path(),
            None,
            Some(&explicit),
            &[
                ("INNGEST_CONFIG", env_config.to_str().unwrap()),
                ("INNGEST_HOST", "environment"),
                ("INNGEST_PORT", "9123.9"),
                ("INGEST_HOST", "legacy-environment"),
                ("INGEST_QUEUE_WORKERS", "77"),
            ],
            Command::Dev,
        )
        .unwrap();
        assert_eq!(settings.get_string("host", None, "default"), "environment");
        assert_eq!(settings.get_string("host", Some("cli"), "default"), "cli");
        assert_eq!(settings.get_int("port", None, 8288), 9123);
        assert_eq!(settings.get_int("port", Some(9876), 8288), 9876);
        assert_eq!(settings.get_int("queue-workers", None, 100), 42);
        assert!(settings.is_set("host"));

        let env_path_wins_discovery = load(
            temp.path(),
            None,
            None,
            &[("INNGEST_CONFIG", env_config.to_str().unwrap())],
            Command::Dev,
        )
        .unwrap();
        assert_eq!(
            env_path_wins_discovery.get_string("host", None, "default"),
            "env-file"
        );
        assert_eq!(
            env_path_wins_discovery.get_int("queue-workers", None, 100),
            99
        );

        let overflow = load(
            temp.path(),
            None,
            None,
            &[("INNGEST_PORT", "9.223372036854776e18")],
            Command::Dev,
        )
        .unwrap();
        assert_eq!(overflow.get_int("port", None, 8288), i64::MAX);
    }

    #[test]
    fn list_aliases_preserve_go_values_and_cli_arrays_override_sources() {
        let temp = TempDir::new().unwrap();
        let config = temp.path().join("config.yaml");
        fs::write(
            &config,
            "sdk-url: [http://config]\nevent-key: [config-key]\npersist: true\n",
        )
        .unwrap();
        let file_settings = load(temp.path(), None, Some(&config), &[], Command::Start).unwrap();
        assert_eq!(
            file_settings.get_string_list("sdk-url", None),
            ["http://config"]
        );
        assert_eq!(
            file_settings.get_string_list("event-key", None),
            ["config-key"]
        );
        assert!(file_settings.get_bool("persist", None, false));

        let settings = load(
            temp.path(),
            None,
            Some(&config),
            &[
                ("INNGEST_EVENT_KEY", "first, second,"),
                ("INNGEST_SDK_URL", "http://one, http://two,"),
                ("INGEST_EVENT_KEYS", "legacy-key,ignored-key"),
            ],
            Command::Start,
        )
        .unwrap();
        assert_eq!(
            settings.get_string_list("event-key", None),
            ["first", " second", ""]
        );
        assert_eq!(
            settings.get_string_list("sdk-url", None),
            ["http://one", " http://two", ""]
        );
        assert_eq!(
            settings.get_string_list("event-key", Some(&["cli-key".to_owned()])),
            ["cli-key"]
        );
        assert!(!settings.get_bool("persist", Some(false), true));

        let legacy_does_not_replace_config = load(
            temp.path(),
            None,
            Some(&config),
            &[("INGEST_EVENT_KEYS", "legacy-key,ignored-key")],
            Command::Start,
        )
        .unwrap();
        assert_eq!(
            legacy_does_not_replace_config.get_string_list("event-key", None),
            ["config-key"]
        );

        let legacy = load(
            temp.path(),
            None,
            None,
            &[
                ("INGEST_EVENT_KEYS", " legacy-one, legacy-two, "),
                ("INGEST_SDK_URLS", "http://legacy-one, http://legacy-two,"),
            ],
            Command::Start,
        )
        .unwrap();
        assert_eq!(
            legacy.get_string_list("event-key", None),
            ["legacy-one", "legacy-two"]
        );
        assert_eq!(
            legacy.get_string_list("sdk-url", None),
            ["http://legacy-one", "http://legacy-two"]
        );
    }

    #[test]
    fn settings_ignore_fields_for_the_other_command_and_validate_types() {
        let temp = TempDir::new().unwrap();
        let dev = load(
            temp.path(),
            None,
            None,
            &[
                ("INNGEST_SIGNING_KEY", "0123456789abcdef"),
                ("INNGEST_EVENT_KEY", "event"),
                ("INNGEST_NO_POLL", "true"),
            ],
            Command::Dev,
        )
        .unwrap();
        assert!(!dev.is_set("signing-key"));
        assert!(!dev.is_set("event-key"));
        assert!(dev.get_bool("no-poll", None, false));

        let start = load(
            temp.path(),
            None,
            None,
            &[("INNGEST_NO_POLL", "true")],
            Command::Start,
        )
        .unwrap();
        assert!(!start.is_set("no-poll"));
        assert!(!start.get_bool("no-poll", None, false));

        let invalid = load(
            temp.path(),
            None,
            None,
            &[("INNGEST_NO_POLL", "sometimes")],
            Command::Dev,
        );
        assert_eq!(invalid.unwrap_err(), "invalid no-poll: expected a boolean");
    }

    #[test]
    fn invalid_discovered_files_warn_and_continue_but_explicit_files_fail() {
        let temp = TempDir::new().unwrap();
        let parent = temp.path().join("workspace");
        let cwd = parent.join("app");
        fs::create_dir_all(&cwd).unwrap();
        fs::write(cwd.join("inngest.json"), "{invalid json").unwrap();
        fs::write(parent.join("inngest.yaml"), "host: parent-config\n").unwrap();

        let discovered = load(&cwd, None, None, &[], Command::Dev).unwrap();
        assert_eq!(
            discovered.get_string("host", None, "default"),
            "parent-config"
        );
        assert_eq!(discovered.warnings().len(), 1);
        assert!(discovered.warnings()[0].contains("inngest.json"));

        let explicit_error = load(
            &cwd,
            None,
            Some(&cwd.join("inngest.json")),
            &[],
            Command::Dev,
        )
        .unwrap_err();
        assert!(explicit_error.contains("error reading config file"));
        assert!(explicit_error.contains("inngest.json"));
    }

    #[test]
    fn go_getter_conversion_quirks_are_preserved() {
        let temp = TempDir::new().unwrap();
        let config = temp.path().join("config.yaml");
        fs::write(
            &config,
            "host: ''\nport: not-a-port\npoll-interval: null\nno-poll: null\nsdk-url: scalar-value\n",
        )
        .unwrap();
        let settings = load(temp.path(), None, Some(&config), &[], Command::Dev).unwrap();

        assert_eq!(
            settings.get_string("host", None, "default-host"),
            "default-host"
        );
        assert_eq!(settings.get_int("port", None, 8288), 0);
        assert_eq!(settings.get_int("poll-interval", None, 5), 0);
        assert!(!settings.get_bool("no-poll", None, true));
        assert!(settings.get_string_list("sdk-url", None).is_empty());
    }
}
