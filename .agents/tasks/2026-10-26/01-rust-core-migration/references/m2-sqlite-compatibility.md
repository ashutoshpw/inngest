# M2 offline SQLite compatibility qualification

**State:** both sequential ownership directions accepted on the frozen root04 service artifact after independent evidence closure.
**Date:** 2026-10-28.

The recovery reviews require a real Go migration/reopen proof in both directions.
The existing Rust in-memory ledger tests do not invoke Go's Goose provider or
Go's BLOB-keyed event/run queries. This qualification uses sequential owners:
the Rust service is stopped before the Go migrator opens each database, and the
Go process exits before Rust reopens it.

## Contract and test ownership

`rust/scripts/m2_sqlite_compatibility.py` owns the process-level qualification.
`rust/scripts/sqlite_compat/main.go` is a temporary oracle using the actual
`pkg/db/sqlite.Migrate`, adapter insert methods, and typed event/run readers.
It must leave the repository at the final zero-Go tooling gate. No production
test export or schema-writing substitute is added.

- Rust-first: real authenticated registration and intake create the database,
  BLOB IDs, event, run, native status/dedupe/outbox, and both ledgers. Go migrates
  and reads the actual records by ULID. Rust reopens the same file afterward.
  Every recorded table row and both ledgers must remain identical.
- Go-first: actual Go migration and typed adapters write an event and completed
  run. Rust opens the file and adds only its separate native schema. The Goose
  ledger and compatibility records remain identical. Both Go readers and a
  second Rust open must preserve the resulting rows and ledgers.
- The Go reader pins the terminal string `Completed`, raw output, zero completed
  step count, caller ID, ULID lookup/association, and BLOB storage types.

This is migration/open and Go-reader evidence. The Go-created run is not
dispatched by Rust, and native status/history readers are not established by
the proof. Queue-consumer, SDK, fencing, concurrent migration ownership,
Postgres, full history/trace parity, and deployment remain separate gates.

## Reproducible commands

```sh
GOTOOLCHAIN=local GOMAXPROCS=2 \
  /home/ashutosh/.cache/go1.26.4/go/bin/go build -mod=vendor -p=2 \
  -o /home/ashutosh/.cache/m2-sqlite-compatibility-root01-20261028/go-sqlite-check \
  ./rust/scripts/sqlite_compat

python3 -B rust/scripts/m2_sqlite_compatibility.py \
  --service-bin rust/target/release/inngest-service \
  --valkey-server /home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server \
  --go-checker /home/ashutosh/.cache/m2-sqlite-compatibility-root01-20261028/go-sqlite-check \
  --output-dir /home/ashutosh/.cache/m2-sqlite-compatibility-root01-20261028/run01
```

The output directory must be new. It retains the two SQLite databases, expected
records, snapshots, child logs, Go command receipts, and summary. Authenticated
Valkey and the service are local owned subprocesses; no Docker or queue work is
required. Partial failures retain logs and cleanup results.

## Development failure and owner correction

The first real Rust-first reopen used the frozen `rust-service-frozen-root01`
release artifact and failed in the actual Go migrator with:
`create version table ... table goose_db_version already exists`. The vendored
SQLite dialect does not implement Goose's direct `TableExists` extension, so
its provider falls back to `GetMigration(0)`. Rust's fresh ledger omitted that
initial applied row. Source inspection alone had missed this behavior.

`src/migrations.rs` now creates the exact applied version-0 sentinel with a
fresh ledger. It preserves existing Go history and refuses existing ledgers
missing that row rather than silently rewriting an experimental database.
The Rust schema/idempotence and v2-upgrade fixtures now include the real
initial row. The real Go reopen remains the primary independent regression
for this compatibility requirement.

The stopped development run, including its two reaped children and retained
database evidence, remains at
`/home/ashutosh/.cache/m2-sqlite-compatibility-root01-20261028/run01-development/`.
It is not counted as a passed interoperability proof. The standalone Go-created
fixture and actual Go readers passed separately before this run. Final source
checks and the complete two-direction proof will use fresh output paths.

## Completed frozen-artifact qualification

The complete root04 run passed after the sentinel repair and the stale restart
row-count correction. Evidence is retained at
`/home/ashutosh/.cache/rust-service-frozen-root04-20261028/`:
`validation-receipt.json`, `source-before.json`, `source-after.json`,
`artifact-preservation.json`, `evidence-sha256.json`, and
`sqlite-proof/summary.json`. All nine commands exited zero. The proof records
four clean service exits, clean Valkey exit, and absent owned children. It also
checks sanitized invalid-owned-environment rejection and clean SIGINT shutdown.

The release SHA-256 is
`084fc79df451dadf80b202a01684a1e037c069ccee389b646a7906c158968d1f`;
a copy is preserved beside the receipt. All 34 declared inputs were unchanged
during qualification. Subsequent workspace lock changes for inactive crates do
not certify a new artifact or invalidate this recorded historical snapshot.
There is no source archive claim for that lock. The original failed development
proof and stopped root03 validation remain retained and are not counted as passes.

This closes the executed bidirectional migration/readback requirement for this
isolated artifact. It does not close queued-run adoption, concurrent ownership,
mid-DDL cancellation, Postgres parity, or full migration.

Independent evidence review `m1-service-evidence-closure-20261028-04` closed
both outstanding root03 validation objections. Parent acceptance covers these
sequential migration/readback proofs on the preserved artifact only.
