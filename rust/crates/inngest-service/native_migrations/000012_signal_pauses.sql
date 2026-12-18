-- step.waitForSignal pauses share native_pauses with the other pauses. Go
-- records the signal ID on state.Pause (SignalID) and keeps a per-workspace
-- signal -> pause index that the signal API (POST /v1/signals,
-- executor.ResumeSignal) looks up. A signal pause is not matched by event
-- name, so event_name becomes nullable, and the opcode check admits
-- WaitForSignal. SQLite cannot change either in place: rebuild the table.
CREATE TABLE native_pauses_v12 (
    run_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    function_id CHAR(36) NOT NULL,
    account_id CHAR(36) NOT NULL,
    event_name TEXT,
    expression TEXT,
    trigger_event TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'consumed', 'timed_out')),
    resume_data TEXT,
    -- 1 once the matched event is in run state; 2 if the run vanished first.
    applied INTEGER NOT NULL DEFAULT 0,
    opcode TEXT NOT NULL DEFAULT 'WaitForEvent'
        CHECK (opcode IN ('WaitForEvent', 'InvokeFunction', 'WaitForSignal')),
    cancel INTEGER NOT NULL DEFAULT 0 CHECK (cancel IN (0, 1)),
    -- The signal a WaitForSignal pause waits for.
    signal_id TEXT,
    PRIMARY KEY (run_id, step_id)
);

INSERT INTO native_pauses_v12
    (run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
     created_at_ms, expires_at_ms, state, resume_data, applied, opcode, cancel)
SELECT run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
       created_at_ms, expires_at_ms, state, resume_data, applied, opcode, cancel
FROM native_pauses;

DROP TABLE native_pauses;
ALTER TABLE native_pauses_v12 RENAME TO native_pauses;

CREATE INDEX native_pauses_event_idx ON native_pauses (event_name, state);
CREATE INDEX native_pauses_run_idx ON native_pauses (run_id);

-- Go's signal index holds one pause per signal: a second wait for a signal
-- that is still waited on is a conflict (or replaces the first). Only
-- pending pauses hold their signal; consuming or timing out frees it.
CREATE UNIQUE INDEX native_pauses_signal_idx ON native_pauses (signal_id)
    WHERE signal_id IS NOT NULL AND state = 'pending';
