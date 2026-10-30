-- Source and witness bytes are separate, immutable recovery records. The legacy
-- claim_until timestamp is preserved for readback, but v3 never uses it as a fence.
ALTER TABLE native_outbox ADD COLUMN outcome TEXT
    CHECK (outcome IS NULL OR outcome IN ('applied', 'skipped', 'blocked'));
ALTER TABLE native_outbox ADD COLUMN prepared_payload TEXT;
ALTER TABLE native_outbox ADD COLUMN prepared_sha256 TEXT CHECK (
    (prepared_payload IS NULL AND prepared_sha256 IS NULL) OR
    (prepared_payload IS NOT NULL AND prepared_sha256 IS NOT NULL
     AND length(prepared_sha256) = 64 AND prepared_sha256 NOT GLOB '*[^0-9a-f]*')
);
ALTER TABLE native_outbox ADD COLUMN claim_until_ms INTEGER
    CHECK (claim_until_ms IS NULL OR typeof(claim_until_ms) = 'integer');
ALTER TABLE native_outbox ADD COLUMN recovery_halt TEXT;
ALTER TABLE native_outbox ADD COLUMN had_unknown INTEGER NOT NULL DEFAULT 0
    CHECK (typeof(had_unknown) = 'integer' AND had_unknown IN (0, 1));
ALTER TABLE native_run_status ADD COLUMN blocked_reason TEXT;
ALTER TABLE native_finalizations ADD COLUMN match_evidence TEXT;

CREATE INDEX native_outbox_recovery_available_idx
    ON native_outbox (outcome, recovery_halt, available_at, claim_until_ms, id);

CREATE TRIGGER native_outbox_source_immutable
BEFORE UPDATE ON native_outbox
WHEN NEW.id IS NOT OLD.id OR NEW.account_id IS NOT OLD.account_id
  OR NEW.workspace_id IS NOT OLD.workspace_id OR NEW.dedupe_key IS NOT OLD.dedupe_key
  OR NEW.kind IS NOT OLD.kind OR NEW.payload IS NOT OLD.payload
BEGIN
    SELECT RAISE(ABORT, 'native outbox source is immutable');
END;

CREATE TRIGGER native_outbox_prepared_immutable
BEFORE UPDATE ON native_outbox
WHEN OLD.prepared_payload IS NOT NULL AND
    (NEW.prepared_payload IS NOT OLD.prepared_payload OR NEW.prepared_sha256 IS NOT OLD.prepared_sha256)
BEGIN
    SELECT RAISE(ABORT, 'native outbox witness is immutable');
END;

CREATE TRIGGER native_outbox_outcome_immutable
BEFORE UPDATE ON native_outbox
WHEN OLD.outcome IS NOT NULL AND
    (NEW.outcome IS NOT OLD.outcome OR NEW.completed_at IS NOT OLD.completed_at)
BEGIN
    SELECT RAISE(ABORT, 'native outbox outcome is immutable');
END;

CREATE TRIGGER native_outbox_halt_immutable
BEFORE UPDATE ON native_outbox
WHEN OLD.recovery_halt IS NOT NULL AND
    (NEW.recovery_halt IS NOT OLD.recovery_halt OR NEW.claim_token IS NOT OLD.claim_token
     OR NEW.claim_until_ms IS NOT OLD.claim_until_ms OR NEW.had_unknown IS NOT OLD.had_unknown
     OR NEW.outcome IS NOT OLD.outcome)
BEGIN
    SELECT RAISE(ABORT, 'native outbox recovery halt requires offline repair');
END;

CREATE TRIGGER native_outbox_unknown_guard
BEFORE UPDATE ON native_outbox
WHEN (OLD.had_unknown = 1 AND NEW.had_unknown = 0 AND NEW.claim_token IS OLD.claim_token)
  OR (NEW.outcome = 'blocked' AND OLD.had_unknown = 1)
BEGIN
    SELECT RAISE(ABORT, 'native outbox unknown cannot become a negative result');
END;

CREATE TRIGGER native_finalizations_receipt_immutable
BEFORE UPDATE ON native_finalizations
WHEN NEW.run_id IS NOT OLD.run_id OR NEW.payload IS NOT OLD.payload
  OR (OLD.match_evidence IS NOT NULL AND NEW.match_evidence IS NOT OLD.match_evidence)
BEGIN
    SELECT RAISE(ABORT, 'native finalization receipt and evidence are immutable');
END;

-- A late Lua error may report partial effects after the originating claim has
-- expired. Fence the shared queue durably without relying on that claim token.
CREATE TABLE native_recovery_blocks (
    resource_key TEXT PRIMARY KEY NOT NULL CHECK (length(resource_key) > 0),
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TRIGGER native_recovery_blocks_immutable
BEFORE UPDATE ON native_recovery_blocks
BEGIN
    SELECT RAISE(ABORT, 'native recovery blocks require offline repair');
END;

CREATE TRIGGER native_recovery_blocks_no_delete
BEFORE DELETE ON native_recovery_blocks
BEGIN
    SELECT RAISE(ABORT, 'native recovery blocks require offline repair');
END;
