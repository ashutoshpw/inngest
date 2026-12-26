# R022 Rust CLI skeleton

**Date:** 2026-12-26
**Task:** 01-rust-core-migration / R022

## Objective

Expose the existing Rust service as `inngest dev` and `inngest start`, with
`inngest version`, Go-shaped command defaults, and explicit errors when a flag
requires a later unported feature.

## Accepted scope

- Add an `inngest` binary and Clap commands `dev`, `start`, `version`; root help
  and `--version` work. Keep `inngest-service` as the package name.
- Set `TZ=UTC` before creating the Tokio runtime. Use the existing service,
  `Config`, and `PollOptions` rather than duplicating their validation.
- Wire host/port, SDK URLs, dev discovery/poll controls, signing/event keys,
  SQLite path/persistence, `--redis-uri`, and queue worker count. Rust requires
  external Valkey, so the CLI must explain how to provide it.
- Preserve Go's `start` validation order for signing key, event key, and
  Postgres pool bounds. Version output is `dev-` until release stamping (R107).
- Make JSON/verbose/log-level global flags parse in either position; logging
  itself remains for R095.
- Parse `--config` and Postgres URI flags but fail clearly until R023/R098.
  Do not silently accept flags whose behavior is not implemented. `--tick` and
  `--retry-interval` remain R024; Connect, UI, and debug flags remain later
  phases.
- Update all Rust binary consumers and the TypeScript SDK runner to pass an
  explicit subcommand.

## Implementation and verification

Expected files include `inngest-service/src/cli.rs`, `main.rs`, `lib.rs`, the
crate manifest/lockfile, CLI integration tests, existing startup/Redis tests,
`rust/scripts/ts_sdk_e2e/run.py`, and the two Rust smoke scripts.

Run the CLI help/version checks, focused CLI/startup/Redis tests, the TypeScript
SDK suite, formatting, strict workspace Clippy, and the full four-thread Cargo
workspace suite. Match Go's `dev` port-conflict behavior when 8288 is occupied.

## Known compatibility edges

- Clap usage errors exit 2 by default; Go exits 1 and prints to stdout.
- `-u` must support repetition and comma-separated URLs; booleans must accept
  explicit values such as `--persist=false`.
- A keyless dev command needs an external Valkey URI because Rust has no
  embedded Redis. Go's dev server starts its own local instance.
- Binding Go's `0.0.0.0` default exposes a keyless dev server on the network;
  preserve the planned default and record the security consequence.
- The e2e signing key's `signkey-test-` prefix fails Go's raw even-length check;
  pass bare hex to `start` and keep the prefixed key for SDK signing.
