-- Accepted direct SDK responses can outlive a failed trace projection. Keep
-- the bounded response facts until the span write is confirmed, then delete
-- the receipt. This avoids replaying user code to recover trace data.
CREATE TABLE native_run_trace_receipts (
    run_id TEXT NOT NULL CHECK (typeof(run_id) = 'text' AND length(run_id) BETWEEN 1 AND 128),
    receipt_key TEXT NOT NULL CHECK (typeof(receipt_key) = 'text' AND length(receipt_key) BETWEEN 1 AND 256),
    -- The admitted SDK body (including opcode metadata) is capped at 8 MiB.
    -- Selected fields are nested in serialized span attributes, so allow a
    -- second body budget for JSON escaping plus 1 MiB for receipt framing.
    payload TEXT NOT NULL CHECK (
        json_valid(payload)
        AND length(CAST(payload AS BLOB)) <= 17825792
    ),
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, receipt_key)
) WITHOUT ROWID;

CREATE INDEX native_run_trace_receipts_created_idx
    ON native_run_trace_receipts (created_at_ms, run_id, receipt_key);
