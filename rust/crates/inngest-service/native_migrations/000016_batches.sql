-- Event batching (Go pkg/execution/batch). Go keeps, per function and batch
-- key, a pointer to the open batch, the batch's items in an ordered list and a
-- timeout job. A batch starts when it is full or its timeout passes; it is then
-- removed and its events run once. `native_batches` holds the open batches
-- (one per function and key) and `native_batch_items` their events in append
-- order; an event ID appears once per batch (Go BatchItemExists).
CREATE TABLE native_batches (
    batch_id TEXT PRIMARY KEY,
    function_id TEXT NOT NULL,
    batch_key TEXT NOT NULL,
    -- The batch timeout job: first append + `timeout` (unix ms).
    fire_at_ms INTEGER NOT NULL,
    event_bytes INTEGER NOT NULL
) WITHOUT ROWID;

CREATE UNIQUE INDEX native_batches_open ON native_batches (function_id, batch_key);
CREATE INDEX native_batches_due ON native_batches (fire_at_ms);

CREATE TABLE native_batch_items (
    batch_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    event_internal_id BLOB NOT NULL,
    -- Go Event.Map() JSON.
    event TEXT NOT NULL,
    PRIMARY KEY (batch_id, seq),
    UNIQUE (batch_id, event_id)
) WITHOUT ROWID;
