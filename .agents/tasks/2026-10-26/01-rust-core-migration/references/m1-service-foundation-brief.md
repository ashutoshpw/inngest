# M1 Rust service foundation brief

**State:** historical M1-only contract; later M2 intake changes supersede the event and schema boundary below.  
**Date:** 2026-10-27  
**Migration integration owner:** parent orchestration thread
`c37dccc0-74a6-4b56-bc19-0ffcf321cc19`.  
**Service-foundation owner:** implementation thread
`mcp:7f8d245d-5061-482e-b48e-25fdb8d363e6`.

This brief implements the accepted [full Rust backend roadmap](full-rust-backend-roadmap.md)
at M1 only. It defines a standalone Rust service foundation. It does not start
production traffic or cutover, and it does not implement an M2 event consumer.

> **Historical boundary:** The original M1 event rejection and “no
> Rust-specific ledger” requirements below describe the M1 snapshot only. M2
> later added bounded event intake and a separate `native_schema_version`
> ledger. See the current service [README](../../../../rust/crates/inngest-service/README.md)
> and [M2 recovery design](m2-recovery-design.md) for current behavior.

## Product and process boundary

- Add a standalone binary in `rust/crates/inngest-service`. It binds its own
  HTTP listener and opens its explicitly configured SQLite file; it is not
  hosted by Go and does not shell out to Go.
- Go remains authoritative for the existing product during this staged
  migration. The Rust binary is an unreleased development artifact and must not
  run concurrently with the Go service against the same SQLite file.
- Configuration is environment based. `INGEST_LISTEN_ADDR` defaults to
  `127.0.0.1:8288`; `INGEST_SQLITE_PATH`, `INGEST_SIGNING_KEY`, and
  `INGEST_VALKEY_PASSWORD` are required. `INGEST_VALKEY_HOST` defaults to
  `127.0.0.1`, `INGEST_VALKEY_PORT` to `6379`, and
  `INGEST_VALKEY_USERNAME` is optional for the Valkey default user. Connect and
  command timeouts have bounded defaults and may be overridden with positive
  integer millisecond values.
- Missing credentials, malformed addresses, invalid timeout values, SQLite
  migration errors, failed Valkey authentication, and startup PING failure are
  fatal before the listener opens. Secret values never appear in diagnostics.

## Health, readiness, and dependency ownership

- `GET /health` is process liveness. It returns HTTP 200 while the service can
  answer HTTP and does not claim that dependencies are available.
- `GET /ready` runs `SELECT 1` on the owned SQLite pool and an authenticated
  Valkey `PING`. It returns 200 only when both dependencies answer; otherwise it
  returns 503 with dependency names and no credentials or raw connection URLs.
- Valkey is a required, password-authenticated dependency for this first local
  profile. A missing password is a configuration error. Startup authenticates
  and pings before listening. A later dependency loss makes readiness false;
  liveness remains true so an orchestrator can distinguish process health from
  dependency readiness.
- SQLite is opened at the configured path. Startup does not silently select a
  memory database or create an unauthenticated Valkey fallback. This is not
  zero-config development parity.

## SQLite schema and migration-ledger contract

- Reuse the existing SQLite `apps` and `functions` tables and byte-identical
  Rust-owned copies of repository migrations `000001` through `000005` under
  `rust/crates/inngest-service/migrations`. Verify copies against the current
  Go migration sources before retiring Go. Apply only unapplied
  `-- +goose Up` sections, in version order.
- Reuse the existing `goose_db_version` table and its column layout from
  `pkg/db/sqlite/schema.sql`. At M1, do not create a Rust-specific ledger, shadow
  migration table, new schema model, or duplicate migration history. Do not
  rewrite or delete any applied ledger rows. Reject unknown future versions and
  ambiguous preexisting schemas rather than guessing their state.
- A SQLite exclusive migration transaction serializes startup migration work.
  One service process owns migration for its configured database file; no Go
  and Rust migrators may operate on the same file concurrently. M1 is not a
  production ownership transfer.
- Registration writes use the existing `apps`/`functions` schema and one SQL
  transaction. Stable app and function identities are resolved from existing
  rows before inserting, so a repeated registration does not create duplicate
  active rows. Existing functions omitted from a successful registration are
  archived using the existing soft-delete column.

## Registration contract and authentication

- `POST /fn/register` accepts the existing SDK `pkg/sdk.RegisterRequest` JSON
  shape and field names (`v`, `url`, `deployType`, `sdk`, `framework`,
  `appName`, `appVersion`, `functions`, `headers`, `idempotencyKey`,
  `featureObservations`, and `capabilities`). M1 maps the Go SDK's single-step
  HTTP/WebSocket function form into the existing Go `inngest.Function` config
  shape in `functions.config`: SDK `id` becomes canonical `slug`, `steps` map entries
  become `steps` array entries with `uri`, and SDK retry fields become the
  canonical integer retry field. The canonical function ID uses the Go
  name-plus-normalized-URI SHA-1 name-based UUID rule (`google/uuid.NewSHA1`, RFC v5 bits;
  Go's helper comment incorrectly labels this v3); an active stored
  `(app_id, slug)` row keeps its ID.
  No new registration JSON or database schema is introduced.
- The endpoint uses the repository's existing `Authorization: Bearer ...`
  signing-key contract. It accepts the configured signing key and the existing
  hashed-key form with constant-time comparison. `INGEST_SIGNING_KEY` is
  mandatory; there is no anonymous registration mode.
- The response uses the existing `pkg/cqrs/sync.Reply` JSON field names:
  `ok`, `modified`, optional `message`/`error`, `sync_id`, and `app_id`.
- `GET /v1/apps/{app_id}/functions` is an authenticated M1 readback endpoint.
  It returns the persisted app/function descriptors so acceptance can restart
  the binary and verify durable readback. This readback route is new and is not
  claimed as an existing Go route.
- Registration writes the repository's canonical `inngest.Function` JSON shape
  for the supported single-step HTTP/WebSocket profile, including `id`, `fv`,
  `name`, `slug`, `triggers`, and canonical steps. SDK idempotency and retry defaults
  follow the existing Go conversion. The new readback route reports
  `executable: false`; M1 has no execution path. The existing schema has no M1
  execution flag and the rows remain unarchived for registration/readback, so
  the SQLite file must remain isolated from any Go service.
- M1 does not claim complete Go registration validation, Connect semaphore
  injection, sync deduplication, blocked-SDK policy, or exact typed
  `RegisterRequest.Checksum` bytes. Unsupported multi-step and step URI schemes
  outside HTTP, HTTPS, WS, and WSS are rejected before persistence rather than
  stored in a config shape the existing Go reader cannot consume.

## Unsupported execution and mutation safety

- Historical M1 behavior: `POST /e/{event_key}` was explicitly unsupported. After authentication,
  it returns HTTP 501 with a stable `unsupported_feature` code. It does not
  return an accepted-event acknowledgement and does not write to SQLite or
  Valkey.
- There is no queue producer, scanner, lease owner, consumer, scheduler, SDK
  HTTP caller, checkpoint, or event/run creation in this milestone.
- No queue consumer or other M2 execution implementation may begin until the
  intake/enqueue, checkpoint/discovery, lease expiry/loss, lost ACK, and
  finalization-failure recovery/fencing decisions are written and accepted.

## Shutdown and resource closure

- The listener handles SIGINT and SIGTERM. On either signal, it stops accepting
  new connections and drains in-flight HTTP requests.
- After the server exits, the service drops/closes its authenticated Valkey
  connection and closes the SQLite pool. M1 starts no background consumer or
  timer task that can outlive shutdown.
- Shutdown and dependency failures do not mutate the stopped response-owner
  collector, its evidence, or any pilot grant.

## Acceptance and exact developer workflow

The Rust tests must run with `cargo test -p inngest-service` and cover:

1. Configuration rejects missing signing/Valkey credentials and zero/invalid
   timeouts without printing supplied secrets.
2. The Go-shaped single-step registration request is rejected without auth,
   accepted with the signing-key bearer header, committed atomically into the
   existing tables as canonical Go-readable function config, and readable after
   a fresh service state opens the same database.
3. A database at the existing Goose v2 schema upgrades in place without changing
   its v1/v2 ledger rows or app/function data; a second open leaves the schema
   and ledger unchanged, and an unknown future version fails closed.
4. `/health` remains live while `/ready` reports 503 after a dependency loss;
   readiness returns 200 when SQLite and authenticated Valkey PING both work.
5. At the original M1 boundary, authenticated event ingress returned
   `unsupported_feature` without mutation. M2 superseded this with bounded
   event intake as described in the M2 recovery design.
6. Graceful server shutdown drains an in-flight request and closes its owned
   database and Valkey resources.

Manual local acceptance uses an authenticated Valkey service, for example:

```sh
valkey-server --requirepass 'local-only-secret'
INGEST_LISTEN_ADDR=127.0.0.1:8288 \
INGEST_SQLITE_PATH="$PWD/.cache/inngest-m1.sqlite" \
INGEST_SIGNING_KEY='signkey-test-0123456789abcdef' \
INGEST_VALKEY_PASSWORD='local-only-secret' \
cargo run -p inngest-service
```

For a repeatable isolated live check, build the service and run
`rust/scripts/m1_live_smoke.py` with paths to the Valkey server and service
binary. The script owns temporary loopback ports, authenticated Valkey config,
SQLite data, restart/readback, unsupported-event non-mutation checks, and
process cleanup. It does not install or provision external infrastructure.
To validate the real persisted descriptor with the current Go reader during the
migration, pass `--descriptor-output /tmp/inngest-m1-function-config.json` and
run `go run ./rust/scripts/m1_go_function_config_check.go
/tmp/inngest-m1-function-config.json` from the repository root. The checker is
temporary migration tooling and must be removed before the final zero-Go gate.

Then verify `GET /health`, `GET /ready`, an authenticated `POST /fn/register`,
and readback after restarting the binary. The original M1 501 event rejection
is historical; use the current README for event-intake behavior.
The tests may use an authenticated protocol fixture for repeatability, but
manual acceptance must also run against a real Valkey service. Decode the
descriptor returned from that live run with `pkg/inngest.Function` while Go
remains the current compatibility reader. Record exact commands and results in
the migration status before review.

## Deferred full-migration gates

M1 does not complete the full Rust migration. Postgres parity, production API and
gateway coverage, SDK compatibility policy, cloud inventory, worker and queue
recovery/fencing, telemetry parity, zero-Go tooling and artifact enforcement,
platform/release qualification, licensing, matched performance, cutover, and
rollback retirement all remain open. The response-owner collector remains
STOPPED and is not an M1 dependency or acceptance proxy.
