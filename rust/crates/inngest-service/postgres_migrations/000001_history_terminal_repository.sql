ALTER TABLE history ADD COLUMN IF NOT EXISTS operation_key VARCHAR(512);
ALTER TABLE history ADD COLUMN IF NOT EXISTS account_id CHAR(36);
ALTER TABLE history ADD COLUMN IF NOT EXISTS workspace_id CHAR(36);

CREATE UNIQUE INDEX IF NOT EXISTS history_rust_operation_key_unique
    ON history (operation_key)
    WHERE operation_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS inngest_rust_terminal_operations (
    operation_key VARCHAR(512) NOT NULL,
    run_id BYTEA NOT NULL,
    finish_status VARCHAR NOT NULL,
    completed_step_count INT NOT NULL,
    created_at_ms BIGINT NOT NULL,
    output VARCHAR NOT NULL,
    history_id BYTEA NOT NULL,
    CONSTRAINT inngest_rust_terminal_operations_operation_key_pk PRIMARY KEY (operation_key),
    CONSTRAINT inngest_rust_terminal_operations_run_id_unique UNIQUE (run_id),
    CONSTRAINT inngest_rust_terminal_operations_history_id_unique UNIQUE (history_id),
    CONSTRAINT inngest_rust_terminal_operations_run_id_length_check
        CHECK (octet_length(run_id) = 16),
    CONSTRAINT inngest_rust_terminal_operations_finish_status_check
        CHECK (finish_status IN ('Completed', 'Failed', 'Cancelled')),
    CONSTRAINT inngest_rust_terminal_operations_completed_step_count_check
        CHECK (completed_step_count >= 0),
    CONSTRAINT inngest_rust_terminal_operations_created_at_ms_check
        CHECK (created_at_ms >= 0),
    CONSTRAINT inngest_rust_terminal_operations_history_id_length_check
        CHECK (octet_length(history_id) = 16)
);
