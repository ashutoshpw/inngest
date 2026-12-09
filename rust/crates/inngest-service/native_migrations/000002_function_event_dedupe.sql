CREATE TABLE native_function_event_dedupe (
    account_id CHAR(36) NOT NULL,
    workspace_id CHAR(36) NOT NULL,
    function_id CHAR(36) NOT NULL,
    event_id VARCHAR NOT NULL,
    run_id BLOB NOT NULL CHECK (length(run_id) = 16),
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    PRIMARY KEY (account_id, workspace_id, function_id, event_id),
    CHECK (expires_at_ms > created_at_ms)
);

CREATE INDEX native_function_event_dedupe_expiry_idx
    ON native_function_event_dedupe (expires_at_ms);
