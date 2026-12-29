# Rust worker mode

The Rust dev and start commands select a worker mode automatically unless an
explicit mode flag is supplied.

## Automatic selection

Startup resolves mode while holding the SQLite store's immediate ownership
transaction, before it records the service lease or starts dispatch:

- A durable direct-store marker selects direct mode and reuses its existing
  Valkey keyspace.
- An unmarked store with an active legacy service lease, an active legacy run,
  or an unfinished legacy schedule stays on the legacy dispatcher.
- An unmarked store with any existing application or workflow rows stays on
  the legacy dispatcher automatically, including a fully drained legacy store.
  This covers Go-only stores with events, app/function registrations, run rows,
  history, or traces but no native direct marker.
- Only an unmarked migrated store with no application or workflow rows selects
  direct mode automatically and writes one durable store marker in the same
  transaction as the direct lease.
- Direct-owned records without the marker, unknown lease modes, malformed
  markers, and partial ownership schemas fail closed.

This means a fresh or empty migrated store starts directly. A legacy deployment
keeps its legacy worker while assigned work is active, and continues to select
legacy automatically after draining. An operator must explicitly choose
the offline transition command to move an existing store to direct mode. The
automatic selector never changes a drained historical store's mode.

## Explicit mode flags

- --legacy-worker keeps an unmarked store on the legacy dispatcher. It
  cannot start a store that has a direct marker.
- --direct-worker starts a fresh unmarked store or restarts a direct-marked
  store. It refuses an unmarked store with any application or workflow rows,
  even after work has drained. Use the offline `store transition` command for
  that one-way change. Startup also refuses a live legacy service lease, active
  legacy run, or unfinished legacy schedule; pristine legacy schedules are not
  silently claimed during startup.

The two flags cannot be combined. Worker-count validation applies to automatic
and explicit direct startup before SQLite ownership is written.

## Inspecting a store

Run the following command:

    inngest store mode --sqlite-path /path/to/inngest.db

The command is read-only and refuses to create a missing database. It reports
the durable marker, active leases, active non-direct runs, total and pending
legacy schedule assignments, blockers, and the next operator action. The
report is point-in-time; startup repeats the ownership checks transactionally.

For an unmarked store with pending legacy work, keep or start the legacy
dispatcher, allow the work to finish, stop the legacy process, and inspect
again. The inspector cannot see an older Go worker's external Valkey backlog;
the operator must drain that queue and stop every Go and Rust legacy process
before applying a transition.

First review the dry run:

    inngest store transition --sqlite-path /path/to/inngest.db \
      --backup-path /path/to/inngest.before-direct.db

The dry run is read-only and does not create the backup. It checks the current
schema, active leases/runs, pending schedules, unresolved operations and
finalizations, recovery blocks, pauses, and direct receipts. It refuses to
apply a partial or mismatched schema. Existing Go-only application/history
rows are not a blocker once work is drained; the report still labels the store
legacy, reports that direct startup is blocked, and directs the operator to
apply the transition. `--direct-worker` does not bypass this requirement.

After resolving blockers, stopping all legacy workers, and draining external
legacy Valkey work, apply the transition with a new backup path:

    inngest store transition --sqlite-path /path/to/inngest.db \
      --backup-path /path/to/inngest.before-direct.db \
      --apply --confirm-legacy-drained

Apply rechecks SQLite blockers under `BEGIN IMMEDIATE`, creates a new SQLite
backup with Unix mode `0600` without overwriting an existing file, validates
the backup with `integrity_check` and a matching store-mode snapshot, syncs the
backup directory, then writes the durable direct marker in the same
transaction. It does not run schema migrations, start workers, or create a
service lease. A concurrent Rust startup is serialized against the same
ownership lock; a live legacy lease causes the transition to fail. The
confirmation flag is necessary because an older Go process and its Valkey work
cannot be fenced by the SQLite marker. Directory fsync must be supported by the
host; a sync failure or unsupported platform aborts before the marker and
reports the verified backup path. The destination and its `-wal`, `-shm`, and
`-journal` siblings must all be absent; even a dangling symlink blocks the
transition. None of those destination paths may overlap the source database or
its sidecars, including sidecars that do not currently exist. This protects the
verified backup from SQLite's rollback-journal writes during the marker commit.
The backup is staged privately and published without clobbering an existing
path.

After a successful transition, start with no mode flag or with
`--direct-worker`. A legacy start is refused. A direct marker selects direct
mode, subject to the normal live ownership checks.

## Rollback

A direct marker is durable and there is no automatic downgrade. The transition
command retains its pre-marker SQLite backup at the path supplied by the
operator. To return to the legacy release, stop all service processes and
restore that backup together with its matching Valkey snapshot. This rollback
is only valid before relying on direct-mode writes; SQLite and Valkey snapshots
cannot be merged automatically. Do not delete the marker or rewrite owner rows
to force a legacy start; those actions can make durable run state unreachable.
