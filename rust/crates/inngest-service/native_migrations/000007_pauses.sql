-- step.waitForEvent pauses. Go keeps these in the pause manager (Redis); here
-- SQLite holds them so event intake can match and consume them in the same
-- transaction that accepts the event.
CREATE TABLE native_pauses (
    run_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    function_id CHAR(36) NOT NULL,
    account_id CHAR(36) NOT NULL,
    event_name TEXT NOT NULL,
    expression TEXT,
    trigger_event TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'consumed', 'timed_out')),
    resume_data TEXT,
    -- 1 once the matched event is in run state; 2 if the run vanished first.
    applied INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, step_id)
);

CREATE INDEX native_pauses_event_idx ON native_pauses (event_name, state);
