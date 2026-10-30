CREATE TABLE native_run_status (
    run_id BLOB PRIMARY KEY NOT NULL,
    function_id CHAR(36) NOT NULL,
    event_internal_id BLOB NOT NULL,
    status VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE native_finalizations (
    run_id BLOB PRIMARY KEY NOT NULL,
    payload VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reconciled_at TIMESTAMP
);

CREATE TABLE native_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id CHAR(36) NOT NULL,
    workspace_id CHAR(36) NOT NULL,
    dedupe_key VARCHAR NOT NULL UNIQUE,
    kind VARCHAR NOT NULL,
    payload VARCHAR NOT NULL,
    available_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    attempts INTEGER NOT NULL DEFAULT 0,
    claim_token VARCHAR,
    claim_until TIMESTAMP,
    completed_at TIMESTAMP,
    last_error TEXT
);

CREATE INDEX native_outbox_available_idx
    ON native_outbox (completed_at, available_at, claim_until, id);
