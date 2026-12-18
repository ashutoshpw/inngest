-- Function singletons (Go pkg/execution/singleton). Go keeps one Valkey key per
-- singleton key (`{queue}:singleton:<key>`) holding the ID of the run that owns
-- it, set when the run's first queue item is enqueued and deleted when its last
-- queue item is dequeued. This row is that key: written in the scheduling
-- transaction and removed in the finalization transaction of its run.
CREATE TABLE native_singletons (
    singleton_key TEXT PRIMARY KEY,
    run_id TEXT NOT NULL
) WITHOUT ROWID;

CREATE INDEX native_singletons_run_idx ON native_singletons (run_id);
