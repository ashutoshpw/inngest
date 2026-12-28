-- Keep one durable history row per accepted lifecycle fact. Legacy rows remain
-- unkeyed; the partial index only constrains rows written by the native store.
ALTER TABLE history ADD COLUMN operation_key TEXT;
ALTER TABLE history ADD COLUMN account_id TEXT;
ALTER TABLE history ADD COLUMN workspace_id TEXT;

CREATE UNIQUE INDEX history_operation_key_unique
    ON history(operation_key)
    WHERE operation_key IS NOT NULL;
