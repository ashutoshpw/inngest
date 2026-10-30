# Existing Rust runtime reuse assessment

**Date:** 2026-10-28. **State:** read-only inventory accepted for integration planning;
implementation correctness and old evidence remain unqualified.

The inactive worktree `/home/ashutosh/.worktrees/inngest/t3-rust-m1-foundation`,
branch `t3/rust-m1-foundation`, HEAD
`5a451ff9362f252be22461d00ad57c9d98775501` contains substantial uncommitted
M2/M3 work. Its commit follows PR22; it is not a fast-forward of the current
roadmap checkout. No active T3 thread was editing it during this inventory.
The current checkout remains the integration base so its intake, registration,
shutdown and separate native-ledger corrections are retained.

## Preservation and evidence scope

Before integration the parent preserved all 58 changed paths: 23 tracked
modifications and 35 untracked paths. The archive, binary Git patch, source
hash manifest, base commit and unchanged status are recorded in
`/home/ashutosh/.cache/rust-runtime-reuse-root01-20261028/preservation.json`.
Archive SHA-256:
`8e0b11edbd4941724e4c642e699745a0793e66e3a27e92ccbc27cadc81a92cdb`.
Neither worktree was reset, cleaned or overwritten.

The independent `existing-rust-runtime-worktree-audit-20261028-01` task was
source-only. The advanced status reports several later pass counts, but only
16 of 41 hashes in its linked 108-default/16-gated-test receipt match its
current dirty tree. Those results remain historical author evidence, not
qualification of the reusable current source.

## Reuse and required corrections

The advanced service automatically runs outbox and consumer loops. Rust owns
SDK calls, scanning/leases, checkpoints/replay, retries and terminal writes;
additional partial modules cover legacy Step, StepError, Sleep, StepPlanned,
trace/status, invocation and batch ingress. This is useful implementation
material, not accepted complete runtime parity.

Reuse candidates are the source-oriented SDK request/replay encoder,
HTTP signing/headers/address checks, response/output preparation, pure retry
and sleep policies, the minimum native-state queue/encoding library, and the
real-process RESP fault proxy/readers. The nine principal Go Lua sources are
byte-identical between checkouts. Existing FFI/continuation experiment crates
are not required by the standalone service and need not be imported.

Confirmed source gaps against the current recovery contract:

- Outbox SQL claims do not fence Valkey enqueue effects; queue timestamps are
  regenerated instead of storing a complete immutable prepared witness.
- Checkpoint and recovery-intent persistence exists, but enqueue, intent clear
  and predecessor acknowledgement have separate failure windows. Duplicate
  queue verification is limited to run ID.
- Lease renewal, run fencing and acknowledgement do not consistently check
  the complete owner tuple plus server-time expiry; scavenging uses client time.
- Terminal Valkey intent is deleted before queue acknowledgement. Its retained
  SQL record is not the r4 immutable reconciliation receipt, and finish-step
  count differs from the Go history owner's zero.
- Internal lifecycle publication has a useful transaction, but generates IDs
  and matches registrations at delivery rather than pinning match/skip evidence.
- Advanced intake restores global payload receipts/conflicts and event tenant
  columns, losing current Go-compatibility fixes. Its wildcard/option admission
  also lacks current rejection guards.
- Its Go checkpoint replay witness is not adoption of a Go-owned queued or
  leased run with a preserved ownership/TTL manifest.

Shared Goose migrations 6–9 in that worktree conflict with the accepted
separate native-ledger boundary. They are documented experiments, not accepted
rollback ownership: current parent Rust refuses Goose v9, and old Go Down may
lack those migration files. Preserve those databases independently. Never
rewrite their Goose history to simulate compatibility.

## Parent integration decision

1. Port and qualify source-oriented SDK/HTTP and pure policy/output components
   first, with workers inactive and existing admitted profile limits retained.
2. Adapt the existing outbox/state/queue code to the accepted recovery contract;
   do not build a competing queue runtime while disregarding this implementation.
3. Convert required recovery schema into additive native migrations, retaining
   Goose versions 1–5. Review terminal/schema changes independently.
4. Adapt existing process/fault witnesses to the exact new script boundaries.
   Keep later Sleep/StepPlanned/broader-ingress work preserved for M3/M4.

The r4 design still requires independent acceptance before queue adaptation.
Go-written store resumption remains mandatory before M2 closes. Full backend
migration, zero-Go tooling, platforms, licensing, security, performance and
separately authorized deployment/cutover gates remain open.
