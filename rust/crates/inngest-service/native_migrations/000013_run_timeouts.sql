-- Function timeouts (Go inngest.Timeouts). Go enqueues one "eager cancellation"
-- system job per run for the start timeout (at scheduling) and one for the
-- finish timeout (when the run first executes), and re-checks both in
-- runValidator before every execution. This row carries the same facts for the
-- worker: the start deadline (run ID time + start), the finish duration and the
-- time the run first executed (Go Config.StartedAt).
CREATE TABLE native_run_timeouts (
    run_id TEXT PRIMARY KEY,
    function_id CHAR(36) NOT NULL,
    account_id CHAR(36) NOT NULL,
    start_deadline_ms INTEGER,
    finish_ms INTEGER,
    started_at_ms INTEGER
) WITHOUT ROWID;
