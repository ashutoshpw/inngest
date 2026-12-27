-- A run has one schedule owner for its entire lifetime. Existing and newly
-- scheduled runs default to the legacy effect dispatcher. The isolated direct
-- consumer may select direct ownership only in the same SQLite transaction as
-- its first schedule claim, before it creates native run state or queue items.
CREATE TABLE native_run_owners (
    run_id TEXT PRIMARY KEY NOT NULL CHECK (typeof(run_id) = 'text' AND length(run_id) BETWEEN 1 AND 128),
    outbox_id INTEGER NOT NULL UNIQUE REFERENCES native_outbox(id),
    owner TEXT NOT NULL CHECK (owner IN ('legacy', 'direct'))
);

-- Historical schedule rows stay legacy-owned through upgrade. The standard
-- intake key is schedule:<run ULID>; unusual legacy keys are retained behind
-- an outbox-scoped marker and cannot accidentally bind to a direct run.
INSERT INTO native_run_owners (run_id, outbox_id, owner)
SELECT CASE
         WHEN substr(dedupe_key, 1, 9) = 'schedule:' THEN substr(dedupe_key, 10)
         ELSE 'outbox:' || id
       END,
       id,
       'legacy'
FROM native_outbox
WHERE kind = 'schedule_run';

CREATE TRIGGER native_run_owners_insert_guard
BEFORE INSERT ON native_run_owners
WHEN NEW.owner <> 'legacy'
  OR NOT EXISTS (
      SELECT 1 FROM native_outbox o
      WHERE o.id = NEW.outbox_id AND o.kind = 'schedule_run'
        AND NEW.run_id = CASE
              WHEN substr(o.dedupe_key, 1, 9) = 'schedule:' THEN substr(o.dedupe_key, 10)
              ELSE 'outbox:' || o.id
            END
  )
BEGIN
    SELECT RAISE(ABORT, 'schedule runs must enter with legacy ownership bound to their outbox');
END;

CREATE TRIGGER native_run_owners_identity_immutable
BEFORE UPDATE ON native_run_owners
WHEN NEW.run_id IS NOT OLD.run_id OR NEW.outbox_id IS NOT OLD.outbox_id
BEGIN
    SELECT RAISE(ABORT, 'run owner identity is immutable');
END;

CREATE TRIGGER native_run_owners_owner_guard
BEFORE UPDATE OF owner ON native_run_owners
WHEN NEW.owner IS NOT OLD.owner
 AND NOT (
      OLD.owner = 'legacy' AND NEW.owner = 'direct'
      AND EXISTS (
          SELECT 1 FROM native_outbox o
          WHERE o.id = OLD.outbox_id AND o.kind = 'schedule_run'
            AND o.outcome IS NULL AND o.completed_at IS NULL
            AND o.attempts = 0 AND o.claim_token IS NULL AND o.claim_until_ms IS NULL
            AND o.prepared_payload IS NULL AND o.prepared_sha256 IS NULL
            AND o.recovery_halt IS NULL
      )
 )
BEGIN
    SELECT RAISE(ABORT, 'run owner can only move from untouched legacy to direct');
END;

CREATE TRIGGER native_run_owners_no_delete
BEFORE DELETE ON native_run_owners
BEGIN
    SELECT RAISE(ABORT, 'run owner records are durable');
END;

-- Every future schedule outbox row gets an explicit legacy owner in the same
-- caller transaction. A direct claim later changes this exact row under its
-- own immediate transaction before any Valkey write.
CREATE TRIGGER native_schedule_owner_insert
AFTER INSERT ON native_outbox
WHEN NEW.kind = 'schedule_run'
BEGIN
    INSERT INTO native_run_owners (run_id, outbox_id, owner)
    VALUES (
        CASE
          WHEN substr(NEW.dedupe_key, 1, 9) = 'schedule:' THEN substr(NEW.dedupe_key, 10)
          ELSE 'outbox:' || NEW.id
        END,
        NEW.id,
        'legacy'
    );
END;
