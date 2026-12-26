# R023 Rust config loading

**Date:** 2026-12-26
**Task:** 01-rust-core-migration / R023

## Objective

Port `cmd/internal/config` for the `dev` and `start` commands. Do not port the
separate `pkg/config` CUE loader because those commands use `config.Dev()` and
the command config loader instead.

## Accepted behavior

Precedence is explicit CLI flag, Go-compatible `INNGEST_*` environment, one
config file, then the command default. Keep the existing Rust-only `INGEST_*`
environment settings as fallback aliases when the corresponding Go-compatible
setting and config-file value are absent; this preserves the current Rust
service interface without changing Go precedence.

An explicit `--config` path, or non-empty `INNGEST_CONFIG`, is loaded alone and
failure is fatal. Otherwise search the current directory and each parent to
`/`, then `$HOME/.config/inngest`. In each directory, try `inngest.json`,
`inngest.yaml`, then `inngest.yml`; use the first valid file and never merge
files. Warn and continue after an invalid discovered file. Parse `.json` as
JSON; `.yaml` and `.yml` as YAML; no extension tries YAML then JSON; another
extension tries YAML only.

Map `INNGEST_` names to lowercase hyphenated setting names. Only `sdk-url` and
`event-key` are comma-split, with no whitespace trimming. Keep Go quirks:
type-check known settings before applying CLI overrides; empty strings fall
back to defaults; present empty/null integers and booleans become zero/false;
`port` is typed as a string and a non-numeric string maps to zero; scalar list
values in files are ignored; `dev` ignores signing/event keys; `start` ignores
discovery and poll switches.

Defaults include host `0.0.0.0`, port 8288, poll interval 5 seconds for both
commands, queue workers 100, tick 150 ms, retry interval 0, Postgres pool
10/100 and 5/30 minutes, and connect gRPC ports 50052/50053 with IP
`127.0.0.1`. `start` forces persistence on.

## Implementation and verification

Add a testable `settings.rs` that accepts explicit config path, cwd, home, and
environment inputs; avoid process-global environment mutation in unit tests.
It should implement Go-like string, integer, boolean and string-list getters,
type validation, file discovery, and precedence. R022's Clap fields must remain
`Option<T>` so an omitted CLI value can be distinguished from an explicit one.

Use the cached `serde_yaml = 0.9.34` crate and verify an offline build. Test all
cases from `cmd/internal/config/config_test.go`, including ancestor/home search,
explicit versus discovered errors, precedence, conversion quirks, and that
developer environment files cannot leak into process-level tests.

## Dependencies and remaining gaps

- R022's `--config` refusal is replaced by this loader.
- Preserve existing Rust-only `INGEST_*` service controls such as
  `INGEST_LISTEN_ADDR`, `INGEST_SQLITE_PATH`, `INGEST_SERVER_KIND`, Valkey
  connection values, and `INGEST_SDK_PUBLIC_ONLY` as fallbacks.
- Postgres storage, `--tick`/`--retry-interval` behavior, `/test`, and other
  server controls remain their own migration phases.
- `serde_yaml` differs from Go `yaml.v3` on some details, including merge keys
  and leading-zero numbers; cover the relevant supported inputs with fixtures.
