-- Theoretical arrival times of the generic cell rate algorithm behind function
-- rate limits and throttles (Go keeps these in Redis with an expiry).
CREATE TABLE native_gcra (
    key TEXT NOT NULL PRIMARY KEY,
    tat REAL NOT NULL,
    expires_at_ms INTEGER NOT NULL
) WITHOUT ROWID;

CREATE INDEX native_gcra_expiry ON native_gcra (expires_at_ms);
