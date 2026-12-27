use std::{path::Path, process::Command};
use tempfile::TempDir;

fn run(temp: &TempDir, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_inngest"))
        .args(args)
        .env_clear()
        .current_dir(temp.path())
        .output()
        .unwrap()
}

fn stdout(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn root_help_version_and_subcommand_help_are_available() {
    let temp = TempDir::new().unwrap();
    let help = run(&temp, &["--help"]);
    assert!(help.status.success(), "{}", stdout(&help));
    let help = stdout(&help);
    for command in ["dev", "start", "version"] {
        assert!(
            help.contains(command),
            "root help omitted {command}: {help}"
        );
    }

    let version = run(&temp, &["--version"]);
    assert!(version.status.success());
    assert!(stdout(&version).contains("dev-"), "{}", stdout(&version));

    let version_command = run(&temp, &["version"]);
    assert!(version_command.status.success());
    assert_eq!(stdout(&version_command), "dev-\n");

    let dev_help = run(
        &temp,
        &[
            "dev",
            "--persist=false",
            "--no-poll=false",
            "--no-discovery=false",
            "--help",
        ],
    );
    assert!(dev_help.status.success(), "{}", stdout(&dev_help));
    assert!(stdout(&dev_help).contains("--persist"));
}

#[test]
fn start_reports_signing_event_and_postgres_validation_in_go_order() {
    let temp = TempDir::new().unwrap();
    let signing_missing = run(&temp, &["start", "--event-key", "event"]);
    assert_eq!(signing_missing.status.code(), Some(1));
    assert!(stdout(&signing_missing).contains("signing-key is required"));

    let odd_signing = run(&temp, &["start", "--signing-key", "abc"]);
    assert_eq!(odd_signing.status.code(), Some(1));
    assert!(stdout(&odd_signing).contains("even number of chars"));

    let invalid_signing = run(&temp, &["start", "--signing-key", "zz"]);
    assert_eq!(invalid_signing.status.code(), Some(1));
    assert!(stdout(&invalid_signing).contains("valid hex string"));

    let event_missing = run(&temp, &["start", "--signing-key", "0123456789abcdef"]);
    assert_eq!(event_missing.status.code(), Some(1));
    assert!(stdout(&event_missing).contains("at least one event-key is required"));

    let postgres_bounds = run(
        &temp,
        &[
            "start",
            "--signing-key",
            "0123456789abcdef",
            "--event-key",
            "event",
            "--postgres-max-open-conns",
            "1",
            "--postgres-uri",
            "postgres://example/db",
        ],
    );
    assert_eq!(postgres_bounds.status.code(), Some(1));
    assert!(stdout(&postgres_bounds).contains("postgres-max-open-conns (1)"));

    let postgres_unimplemented = run(
        &temp,
        &[
            "start",
            "--signing-key",
            "0123456789abcdef",
            "--event-key",
            "event",
            "--postgres-uri",
            "postgres://example/db",
        ],
    );
    assert_eq!(postgres_unimplemented.status.code(), Some(1));
    assert!(stdout(&postgres_unimplemented).contains("PostgreSQL support (R098)"));
}

#[test]
fn start_requires_external_valkey_after_key_validation() {
    let temp = TempDir::new().unwrap();
    let output = run(
        &temp,
        &[
            "start",
            "--signing-key",
            "0123456789abcdef",
            "--event-key",
            "event",
        ],
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(stdout(&output).contains("requires external Valkey"));
    assert!(!temp.path().join(".inngest/main.db").exists());
}

#[test]
fn connect_options_from_config_fail_instead_of_being_ignored() {
    let temp = TempDir::new().unwrap();
    let config = temp.path().join("inngest.yaml");
    std::fs::write(&config, "connect-gateway-port: 8289\n").unwrap();
    let output = run(
        &temp,
        &[
            "dev",
            "--redis-uri",
            "redis://127.0.0.1",
            "--config",
            path(&config),
        ],
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(stdout(&output).contains("--connect-gateway-port is not implemented"));
}

#[test]
fn config_types_are_validated_before_cli_overrides_or_startup() {
    let temp = TempDir::new().unwrap();
    let config = temp.path().join("config.yaml");
    std::fs::write(&config, "no-discovery: not-a-boolean\n").unwrap();
    let output = run(
        &temp,
        &[
            "dev",
            "--config",
            path(&config),
            "--no-discovery=false",
            "--redis-uri",
            "redis://127.0.0.1:1",
        ],
    );

    assert_eq!(output.status.code(), Some(1));
    assert!(stdout(&output).contains("invalid no-discovery: expected a boolean"));
    assert!(!temp.path().join(".inngest/main.db").exists());
}

fn path(path: &Path) -> &str {
    path.to_str().unwrap()
}
