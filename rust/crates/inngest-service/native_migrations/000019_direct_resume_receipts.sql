CREATE INDEX native_direct_events_internal_id_idx ON events (internal_id);

-- One small receipt per event row selected for an active direct owner. The
-- event payload stays in `events`; internal IDs may repeat, so each receipt
-- keeps a row locator plus an immutable digest of the complete row contents.
-- `event_rowid` is a repairable locator (VACUUM/delete+reuse may change it),
-- while `id`, `event_internal_id`, and `event_sha256` identify the receipt.
CREATE TABLE native_direct_event_deliveries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_rowid INTEGER NOT NULL,
    event_internal_id BLOB NOT NULL CHECK (typeof(event_internal_id) = 'blob' AND length(event_internal_id) = 16),
    account_id TEXT NOT NULL CHECK (typeof(account_id) = 'text' AND length(account_id) > 0),
    workspace_id TEXT NOT NULL CHECK (typeof(workspace_id) = 'text' AND length(workspace_id) > 0),
    received_at_ms INTEGER NOT NULL CHECK (typeof(received_at_ms) = 'integer' AND received_at_ms >= 0),
    event_meta TEXT CHECK (event_meta IS NULL OR (typeof(event_meta) = 'text' AND length(CAST(event_meta AS BLOB)) <= 4194304)),
    event_sha256 TEXT NOT NULL CHECK (typeof(event_sha256) = 'text' AND length(event_sha256) = 64 AND event_sha256 NOT GLOB '*[^0-9a-f]*'),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (typeof(attempts) = 'integer' AND attempts >= 0),
    claim_token TEXT,
    claim_until_ms INTEGER,
    last_error TEXT,
    CHECK ((claim_token IS NULL AND claim_until_ms IS NULL) OR
           (typeof(claim_token) = 'text' AND length(claim_token) > 0 AND typeof(claim_until_ms) = 'integer')),
    UNIQUE (event_rowid, event_sha256)
);
CREATE INDEX native_direct_event_delivery_pending
    ON native_direct_event_deliveries (claim_until_ms, id);
CREATE INDEX native_direct_event_delivery_identity
    ON native_direct_event_deliveries (event_internal_id, event_sha256);

CREATE TRIGGER native_direct_event_delivery_identity_immutable
BEFORE UPDATE ON native_direct_event_deliveries
WHEN NEW.id IS NOT OLD.id
  OR NEW.event_internal_id IS NOT OLD.event_internal_id
  OR NEW.account_id IS NOT OLD.account_id
  OR NEW.workspace_id IS NOT OLD.workspace_id
  OR NEW.received_at_ms IS NOT OLD.received_at_ms
  OR NEW.event_meta IS NOT OLD.event_meta
  OR NEW.event_sha256 IS NOT OLD.event_sha256
BEGIN
    SELECT RAISE(ABORT, 'direct event receipt identity is immutable');
END;

-- A pending receipt is an outbox reference, so retain its event contents until
-- the native owner has persisted its SaveStep/queue effect and acknowledged it.
-- Receipts are deleted atomically on acknowledgement, preventing this small
-- outbox from growing with every event after delivery.
CREATE TRIGGER native_direct_event_pending_immutable_update
BEFORE UPDATE ON events
WHEN EXISTS (
    SELECT 1 FROM native_direct_event_deliveries d
    WHERE d.event_internal_id IS OLD.internal_id
)
BEGIN
    SELECT RAISE(ABORT, 'event with pending direct delivery is immutable');
END;

CREATE TRIGGER native_direct_event_pending_immutable_delete
BEFORE DELETE ON events
WHEN EXISTS (
    SELECT 1 FROM native_direct_event_deliveries d
    WHERE d.event_internal_id IS OLD.internal_id
)
BEGIN
    SELECT RAISE(ABORT, 'event with pending direct delivery cannot be deleted');
END;

-- The synchronous direct signal API has a separate durable request receipt.
-- `resume_output` and `pause_json` are each stored once, both bounded by the
-- 4 MiB direct resume limit; replay never depends on a live pause row.
CREATE TABLE native_direct_signal_receipts (
    request_id TEXT PRIMARY KEY NOT NULL CHECK (typeof(request_id) = 'text' AND length(request_id) = 26),
    workspace_id TEXT NOT NULL CHECK (typeof(workspace_id) = 'text' AND length(workspace_id) > 0),
    signal_id TEXT NOT NULL CHECK (typeof(signal_id) = 'text' AND length(signal_id) > 0),
    run_id TEXT NOT NULL CHECK (typeof(run_id) = 'text' AND length(run_id) = 26),
    step_id TEXT NOT NULL CHECK (typeof(step_id) = 'text' AND length(step_id) > 0),
    pause_json TEXT NOT NULL CHECK (typeof(pause_json) = 'text' AND length(CAST(pause_json AS BLOB)) BETWEEN 1 AND 4194304),
    resume_output TEXT NOT NULL CHECK (typeof(resume_output) = 'text' AND length(CAST(resume_output AS BLOB)) BETWEEN 1 AND 4194304),
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'resumed', 'not_found')),
    result_run_id TEXT,
    created_at_ms INTEGER NOT NULL CHECK (typeof(created_at_ms) = 'integer' AND created_at_ms >= 0),
    completed_at_ms INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (typeof(attempts) = 'integer' AND attempts >= 0),
    claim_token TEXT,
    claim_until_ms INTEGER,
    last_error TEXT,
    CHECK ((claim_token IS NULL AND claim_until_ms IS NULL) OR
           (typeof(claim_token) = 'text' AND length(claim_token) > 0 AND typeof(claim_until_ms) = 'integer')),
    CHECK ((state = 'pending' AND result_run_id IS NULL AND completed_at_ms IS NULL) OR
           (state = 'resumed' AND result_run_id = run_id AND typeof(completed_at_ms) = 'integer') OR
           (state = 'not_found' AND result_run_id IS NULL AND typeof(completed_at_ms) = 'integer'))
);
CREATE UNIQUE INDEX native_direct_signal_pending_target
    ON native_direct_signal_receipts (workspace_id, signal_id, run_id, step_id)
    WHERE state = 'pending';
CREATE INDEX native_direct_signal_pending
    ON native_direct_signal_receipts (claim_until_ms, created_at_ms, request_id)
    WHERE state = 'pending';

CREATE TRIGGER native_direct_signal_receipt_input_immutable
BEFORE UPDATE ON native_direct_signal_receipts
WHEN NEW.request_id IS NOT OLD.request_id
  OR NEW.workspace_id IS NOT OLD.workspace_id
  OR NEW.signal_id IS NOT OLD.signal_id
  OR NEW.run_id IS NOT OLD.run_id
  OR NEW.step_id IS NOT OLD.step_id
  OR NEW.pause_json IS NOT OLD.pause_json
  OR NEW.resume_output IS NOT OLD.resume_output
  OR NEW.created_at_ms IS NOT OLD.created_at_ms
BEGIN
    SELECT RAISE(ABORT, 'direct signal receipt input is immutable');
END;

CREATE TRIGGER native_direct_signal_receipt_state_guard
BEFORE UPDATE OF state ON native_direct_signal_receipts
WHEN NEW.state IS NOT OLD.state
 AND NOT (OLD.state = 'pending' AND NEW.state IN ('resumed', 'not_found'))
BEGIN
    SELECT RAISE(ABORT, 'direct signal receipt state is terminal');
END;

CREATE TRIGGER native_direct_signal_receipt_no_delete
BEFORE DELETE ON native_direct_signal_receipts
BEGIN
    SELECT RAISE(ABORT, 'direct signal receipts are durable');
END;
