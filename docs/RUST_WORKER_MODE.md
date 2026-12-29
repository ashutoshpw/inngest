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
`--direct-worker` to transition an existing store; the mode inspector reports
that distinction before the irreversible marker is written.

## Explicit mode flags

- --legacy-worker keeps an unmarked store on the legacy dispatcher. It
  cannot start a store that has a direct marker.
- --direct-worker requests direct mode immediately. Startup rejects the
  request while a legacy service lease, active legacy run, or unfinished
  legacy schedule remains. Pristine legacy schedules are not silently claimed
  during this initial transition.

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
again. If the store is empty, the next automatic start selects direct. If it
contains any application or workflow rows, automatic startup remains legacy;
after reviewing the report and taking a consistent backup, use `--direct-worker`
for the explicit transition. For a store with a direct marker, restart without
an override or with `--direct-worker`; a legacy start is refused.

## Rollback

A direct marker is durable and there is no automatic downgrade. Before the
first direct start of an existing store, take a consistent SQLite backup. To
return to the legacy release, stop all service processes and restore that
pre-transition backup together with its matching Valkey snapshot. Do not
delete the marker or rewrite owner rows to force a legacy start; those actions
can make durable run state unreachable.
