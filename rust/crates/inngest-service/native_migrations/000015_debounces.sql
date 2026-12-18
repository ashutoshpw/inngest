-- Function debounce (Go pkg/execution/debounce). Go keeps, per function and
-- debounce key, a pointer key whose TTL is the debounce period (`SETEX`) naming
-- the current debounce, the debounce item (the latest event, the max timeout)
-- in a hash, and a KindDebounce queue item that fires `period + 50ms + 1s`
-- after the last event. These tables are those three: a pointer that has
-- expired no longer joins new events to its debounce, a new event then starts
-- another debounce while the old one's job is still waiting (as Go does).
CREATE TABLE native_debounce_pointers (
    function_id TEXT NOT NULL,
    debounce_key TEXT NOT NULL,
    debounce_id TEXT NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    PRIMARY KEY (function_id, debounce_key)
) WITHOUT ROWID;

CREATE TABLE native_debounces (
    debounce_id TEXT PRIMARY KEY,
    function_id TEXT NOT NULL,
    -- The debounced (latest) event: internal ID, Go Event.Map() JSON, its ts.
    event_internal_id BLOB NOT NULL,
    event TEXT NOT NULL,
    event_ts INTEGER NOT NULL,
    -- Go DebounceItem.Timeout: the latest the debounce may fire (unix ms).
    timeout_at_ms INTEGER,
    -- When the timeout job runs the function.
    fire_at_ms INTEGER NOT NULL
) WITHOUT ROWID;

CREATE INDEX native_debounces_due ON native_debounces (fire_at_ms);
