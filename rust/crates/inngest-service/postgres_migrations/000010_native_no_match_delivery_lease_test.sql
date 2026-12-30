-- Test-only mutable lease state for authenticated generated-event receipts.
-- The referenced delivery row is an immutable receipt; this table is never
-- installed by service startup or populated by a migration backfill.
CREATE TABLE native_no_match_delivery_lease_test (
    receipt_id BIGINT PRIMARY KEY
        REFERENCES native_generated_event_deliveries(id) ON DELETE RESTRICT,
    account_id CHAR(36) NOT NULL,
    workspace_id CHAR(36) NOT NULL,
    parent_run_id BYTEA NOT NULL CHECK (octet_length(parent_run_id) = 16),
    generated_index INTEGER NOT NULL CHECK (generated_index >= 0),
    generation BIGINT NOT NULL DEFAULT 0 CHECK (generation >= 0),
    lease_token UUID UNIQUE,
    lease_until_ms BIGINT,
    acknowledged_at_ms BIGINT,
    CONSTRAINT native_no_match_delivery_lease_test_identity_key
        UNIQUE (account_id, workspace_id, parent_run_id, generated_index),
    CONSTRAINT native_no_match_delivery_lease_test_receipt_identity_fkey
        FOREIGN KEY (account_id, workspace_id, parent_run_id, generated_index)
        REFERENCES native_generated_event_deliveries
            (account_id, workspace_id, parent_run_id, generated_index)
        ON DELETE RESTRICT,
    CONSTRAINT native_no_match_delivery_lease_test_state_check
        CHECK (
            (generation = 0 AND lease_token IS NULL AND lease_until_ms IS NULL
                AND acknowledged_at_ms IS NULL)
            OR
            (generation > 0 AND lease_token IS NOT NULL
                AND lease_until_ms BETWEEN 0 AND 9007199254740991
                AND (acknowledged_at_ms IS NULL OR
                    acknowledged_at_ms BETWEEN 0 AND lease_until_ms - 1))
        )
);
