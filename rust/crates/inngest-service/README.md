# Rust service migration runtime

This crate is the standalone Rust service: registration, event intake, the
schedule outbox, a queue worker that calls SDKs through `sdk-transport` and
saves step state through `native-step-state`, pauses (waitForEvent, invoke,
cancelOn), retries and native run status. It is an unreleased migration
artifact. SQLite migration ownership must be sequential: the Rust and Go
binaries must not open the same database concurrently. Porting progress is
tracked in `.agents/tasks/2026-10-26/01-rust-core-migration/`.

## Build and tests

From the repository root:

```sh
make build-ui
cargo test --manifest-path rust/Cargo.toml -p inngest-service
cargo run --manifest-path rust/Cargo.toml -p inngest-service -- dev --help
```

`make build-ui` builds the dev-server UI. Cargo embeds only the generated
`pkg/devserver/static/client` files; the TanStack server bundle is not embedded.
Release package builds run the UI build automatically. Pass `--no-ui` to `dev`
or `start` to disable the UI, GraphQL endpoint, and playground routes.

## Live authenticated Valkey smoke

Build the service, then run the repeatable Linux smoke against an installed
Valkey server binary. The script starts Valkey and the service on temporary
loopback ports with a private temporary SQLite database; it verifies
readiness, registration/readback across a service restart, event-key-required
rejection with unchanged DB row counts, and clean shutdown. It removes the
temporary store and database on exit.

```sh
cargo +1.94.0 build --manifest-path rust/Cargo.toml --locked -p inngest-service
python3 rust/scripts/m1_live_smoke.py \
  --valkey-server /path/to/valkey-server \
  --service-bin rust/target/debug/inngest
```

The smoke runner does not install or provision Valkey. Valkey remains an
external infrastructure dependency, explicitly separate from the Rust
backend runtime.

## Local SQLite + authenticated Valkey

Start Valkey with a password in one terminal:

```sh
valkey-server --requirepass 'local-only-secret'
```

Run the CLI in another terminal:

```sh
INGEST_VALKEY_PASSWORD='local-only-secret' \
cargo run --manifest-path rust/Cargo.toml -p inngest-service -- start \
  --host 127.0.0.1 --port 8288 --sqlite-dir .cache/inngest \
  --signing-key 0123456789abcdef --event-key local-event-key
```

The subcommand selects the server kind: `inngest start` requires signing and
event keys; `inngest dev` runs without keys and accepts any event key. The
server kind is sent as `X-Inngest-Server-Kind`. Dev defaults to
`0.0.0.0:8288`, so a keyless dev server is reachable from the local network.

`inngest start` requires a signing key and at least one event key. Set an
external Valkey connection with `--redis-uri` or `INGEST_REDIS_URI`; Rust does
not start an embedded Valkey. The service also accepts the existing
`INGEST_VALKEY_HOST` (default `127.0.0.1`), `INGEST_VALKEY_PORT` (default
`6379`), `INGEST_VALKEY_USERNAME`, and `INGEST_VALKEY_PASSWORD` environment
settings. `--sqlite-dir` selects the directory for `main.db`; the default is
`.inngest`. Dev uses temporary SQLite storage unless `--persist` is enabled.
Plaintext Valkey connections are restricted to loopback hosts.

Check liveness and dependency readiness:

```sh
curl --fail http://127.0.0.1:8288/health
curl --fail http://127.0.0.1:8288/ready
```

`/health` reports process liveness. `/ready` reports 503 unless SQLite responds
within its bounded probe deadline and authenticated Valkey PING succeeds. A
concurrent Valkey probe fails fast.

`TEST_MODE=true` exposes the test API routes. `/test/reset` returns 501 because
the configured SQLite file and external Valkey database are not known to be
test-only stores.

## Registration and explicit M1 limit

`POST /fn/register` accepts the existing SDK registration field names and
function descriptor shape. It requires the same `Authorization: Bearer ...`
signing-key header used by the Go dev API. For example:

```sh
curl --fail-with-body -X POST http://127.0.0.1:8288/fn/register \
  -H 'Authorization: Bearer signkey-test-0123456789abcdef' \
  -H 'Content-Type: application/json' \
  --data '{"v":"1","url":"http://127.0.0.1:3000/api/inngest","deployType":"ping","sdk":"js:v3.0.0","framework":"express","appName":"example-app","functions":[{"id":"hello-world","name":"Hello World","triggers":[{"event":"demo/hello"}],"steps":{"step-one":{"id":"step-one","name":"step one","runtime":{"url":"http://127.0.0.1:3000/api/inngest"}}}}],"headers":{"env":"dev","platform":"local"},"idempotencyKey":"","capabilities":{}}'
```

The response uses the existing `sync.Reply` field names. Use its `app_id` to
read the durable descriptor:

```sh
curl --fail \
  -H 'Authorization: Bearer signkey-test-0123456789abcdef' \
  http://127.0.0.1:8288/v1/apps/<app_id>/functions
```

Restart the binary with the same `INGEST_SQLITE_PATH` and repeat readback to
verify persistence. Registration maps the supported single-step SDK request
into the repository's `inngest.Function` config shape in `functions.config`.
Unsupported execution options are rejected before persistence; SDK idempotency
and retry conversion are covered by the Go readback checker. M1 does not claim
the full Go registration validation/checksum path, Connect semaphore injection,
or supported SDK version policy. Readback returns the stored canonical function
config with `executable: false`.

### Registration normalization scope

M1 normalizes both app and step URLs with Go-compatible scheme casing,
explicit default-port removal, loopback aliases with an explicit port, empty
paths, path escaping, fragments, and query sorting/encoding. Repeated query
values retain their order; `probe` and `deployId` are removed. As in Go,
semicolon-containing and malformed percent-escaped query pairs are discarded
while valid pairs survive. Path dot segments and encoded slashes retain Go's
bytes rather than passing through a browser URL parser. These bytes feed the
stored step URI and deterministic function ID.

The admitted URL profile is an absolute HTTP, HTTPS, WS or WSS URL with a
nonempty DNS-style host (ASCII letters/digits, `.`, `-`, `_`, `~`, or raw
non-ASCII host bytes) and an optional numeric port, including an empty port.
Go's hostname casing is preserved; Unicode hosts use percent escaping rather
than IDNA conversion. Userinfo, bracketed IPv6/zone authorities, percent-escaped
input hosts, and other ASCII host punctuation reject before SQLite mutation.
Those authority classes remain deferred to M4 parity.

Omitted or empty function IDs derive Go-compatible slugs from ASCII names,
including quote removal and the English `&` → `and` and `@` → `at`
substitutions. Names whose slugs would be empty reject. Unicode names require
an explicit string ID; Unicode slug transliteration remains deferred to M4.
Canonical SDK field spelling is required; case-insensitive aliases are rejected
because the parsed JSON object cannot preserve Go's input-order precedence.
Function IDs must be strings, retries must be integers, and one to ten literal
event triggers are admitted. Idempotency admits only the exact expression
`event.data.id` (or omission/null); empty strings, other expressions and other
JSON types reject. Full CEL validation, duplicate-key/input-order behavior,
full Go JSON decoding and checksum parity remain deferred to M4.

The registration fixtures in `rust/scripts/registration_compat/` are generated
by the actual Go SDK parser, function validator and deterministic ID owner.
They exercise persistence through Axum and SQLite; Rust tests do not generate
the expected normalized URLs, slugs or IDs.

`POST /e/{event_key}` ports Go's `ReceiveEvent`: a JSON event or an array of up
to 5,000 (or a form), 3 MiB an event, one ID per event with the first failure in
`error`, the seed header, reserved `inngest/` names and sessions. Each event is
persisted with its matching exact-trigger run/status rows, function-scoped
run-dedupe keys and
versioned scheduling source facts in one transaction. The source pins the
admitted app/function/step configuration and normalized event. Outbox work is
eligible immediately even for a future event; its eventual queue score keeps
the scheduled time. A valid seed supplies a stable
internal ULID but does not suppress event processing or create a payload
conflict receipt; accepted retries are stored and matched again. Function runs
are deduplicated for 24 hours by caller event ID, or by the normalized internal
ULID when the caller omits an ID. An event that would start a run of a
function with unsupported wildcard triggers, a WebSocket step URI or a Connect
app fails (its ID is empty) before durable writes, as does one over 64 KiB that
matches a function (debounced and batched ones included) and one too large to
resume a run waiting for it: the run engine does not take larger events yet. The
event key is checked before the body is read. The request
body is limited to 64 MiB. Timestamps admit January 1, 1980 through January 1,
2100 inclusive; absent or zero timestamps use receipt time.

The schedule outbox is claimed with Valkey TIME and persisted as an immutable
prepared witness under SQL ownership (`schedule_dispatch`); the queue worker
then runs the function against its SDK. Native schema version 3 stores witnesses,
fenced claims, uncertainty and recovery blocks; version 4 adds operation intents
and retained source/run associations; later versions add pauses and
cancellations (see `native_migrations/`).

## REST read API

Ported from Go `pkg/api/apiv1` (all require the signing-key Bearer header;
errors are Go `publicerr` bodies `{"error", "data": null, "status"}`):

- `GET /v1/events` (`limit` 1-51 default 20, `cursor`, `received_after` default
  one hour ago, `received_before`, `name`; internal `inngest/` events hidden),
  `GET /v1/events/{id}` and `GET /v1/events/{id}/runs`: Go `cqrs.Event` /
  `cqrs.FunctionRun` in the `{"data", "metadata"}` envelope (`cached_until`
  and `Cache-Control` where Go caches: 5s event, 15s event runs).
- `GET /v1/runs/{id}` (3s cache) and `GET /v1/runs/{id}/jobs` (Go `RunJobs`:
  the first 10 members of the queue's `idx:run` set with their queue position;
  `JobID`, `at`, `position`, `kind`, `attempt`, `Raw`). As in Go, a run that
  cannot be loaded is a 500, not a 404.
- `GET /v1/functions`: every active function as Go `cqrs.Function`. Go v1
  only has the per-app `GET /v1/apps/{app}/functions`; this list is the
  `GetFunctions` query behind it.

Not ported: cancel (`DELETE /v1/runs/{id}`), cancellations, run metadata,
`/v1/prom`, traces; run status comes from `function_finishes`, not spans.

## Native run status

`GET /native/v1/runs/{run_id}` requires the same signing-key Bearer header.
Use the canonical uppercase ULID returned by intake. The native development
response contains `run_id`, `function_id`, `event_internal_id`, `status`,
`schedule_outcome`, `blocked_reason`, `updated_at` and
`finalization_reconciled`. Blocked is an infrastructure reason alongside the
last honest status; it does not invent a failed function result.

Malformed IDs return 400, missing runs 404 and authentication failure 401.
Unavailable or inconsistent dependent state returns a redacted 503. Reads use
a bounded read-only SQLite snapshot and make no SDK or Valkey request.
This endpoint is a native development view; it is not the Go history or
trace-backed v2 API.

## Migration and lifecycle

Startup reuses byte-identical Rust-owned copies of SQLite migrations
`000001`–`000005` and the existing `goose_db_version` table. M2 also creates a
separate `native_schema_version` ledger for additive Rust-owned tables; it does
not advance shared Goose history. Fresh shared ledgers contain the applied
version-0 sentinel and versions 1–5. Existing ledgers missing that sentinel or
containing incompatible same-version schema are refused for explicit offline
adoption rather than silently rewritten. Migration refusal occurs before changing the
existing journal mode; WAL is enabled only after migration succeeds. The binary
build embeds the repository Go Lua scripts it executes (`native-step-state/build.rs`)
and launches no Go runtime. Go fixture/readback helpers remain for oracle tests. SIGINT/SIGTERM is handled during dependency
startup and serving. Serving drain and owned-resource cleanup share a deadline
that starts on shutdown; it does not limit healthy process uptime.
