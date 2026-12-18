-- Cron triggers (Go pkg/execution/cron). Go keeps one "cron" system queue item
-- per (function, version, expression) whose handling schedules the run and
-- enqueues the next item; this row is that item: next_at_ms is the tick it is
-- waiting to fire. Firing compares-and-sets the row in the transaction that
-- records the event and schedules the run, so a tick fires once.
CREATE TABLE native_cron_schedules (
    function_id TEXT NOT NULL,
    expression TEXT NOT NULL,
    function_version INTEGER NOT NULL,
    next_at_ms INTEGER NOT NULL,
    PRIMARY KEY (function_id, expression)
) WITHOUT ROWID;

CREATE INDEX native_cron_schedules_due ON native_cron_schedules (next_at_ms);
