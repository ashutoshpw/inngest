-- Go's 32 MiB run-state limit, plus its bounded defers/metadata and JSON
-- escaping, can make a finalizing operation envelope larger than 4 MiB.
-- SQLite cannot relax a CHECK constraint in place, so rebuild the table with
-- the larger operation_payload ceiling.
--
-- Foreign-key checks are deferred until COMMIT. Child rows in native_runtime_windows
-- and native_send_claims, and successor rows in this table itself, refer to the
-- parent by name. Dropping the old table and renaming the replacement keeps
-- those constraint names intact; reinserting the saved rows after the rename
-- restores the parent side of every deferred relationship before COMMIT.
-- Triggers on other tables that reference native_operation_intents must be
-- detached before dropping the parent and restored afterward for the same
-- reason they block RENAME.
PRAGMA defer_foreign_keys=ON;

CREATE TEMP TABLE native_operation_intents_v17_backup AS
SELECT operation_id, kind, run_id, source_kind, source_reference, source_outbox_id,
       schedule_sha256, operation_payload, operation_sha256, send_deadline_ms,
       revision, state, evidence, supersedes, recovery_halt
FROM native_operation_intents;

CREATE TABLE native_operation_intents_v17 (
    operation_id TEXT PRIMARY KEY NOT NULL CHECK (typeof(operation_id) = 'text' AND length(operation_id) BETWEEN 1 AND 128),
    kind TEXT NOT NULL CHECK (kind IN ('claim', 'renew', 'scavenge', 'mark_started', 'continue', 'retry', 'terminal_intent', 'finalize_cleanup')),
    run_id BLOB NOT NULL REFERENCES native_run_status(run_id) CHECK (typeof(run_id) = 'blob' AND length(run_id) = 16),
    source_kind TEXT NOT NULL CHECK (source_kind IN ('schedule', 'adoption')),
    source_reference TEXT NOT NULL CHECK (typeof(source_reference) = 'text'),
    source_outbox_id INTEGER REFERENCES native_outbox(id),
    schedule_sha256 TEXT NOT NULL CHECK (typeof(schedule_sha256) = 'text' AND length(schedule_sha256) = 64 AND schedule_sha256 NOT GLOB '*[^0-9a-f]*'),
    operation_payload BLOB NOT NULL CHECK (typeof(operation_payload) = 'blob' AND length(operation_payload) BETWEEN 1 AND 180355072),
    operation_sha256 TEXT NOT NULL CHECK (typeof(operation_sha256) = 'text' AND length(operation_sha256) = 64 AND operation_sha256 NOT GLOB '*[^0-9a-f]*'),
    send_deadline_ms INTEGER NOT NULL CHECK (typeof(send_deadline_ms) = 'integer' AND send_deadline_ms BETWEEN 1 AND 9007199254740991),
    revision INTEGER NOT NULL DEFAULT 0 CHECK (typeof(revision) = 'integer' AND revision >= 0),
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'proven', 'no_effects', 'superseded', 'halted')),
    evidence BLOB CHECK (evidence IS NULL OR (typeof(evidence) = 'blob' AND length(evidence) BETWEEN 1 AND 4194304)),
    supersedes TEXT UNIQUE REFERENCES native_operation_intents(operation_id),
    recovery_halt TEXT,
    CHECK (
        (source_kind = 'schedule' AND typeof(source_outbox_id) = 'integer' AND source_outbox_id > 0
            AND source_reference = CAST(source_outbox_id AS TEXT)) OR
        (source_kind = 'adoption' AND source_outbox_id IS NULL AND length(source_reference) = 36
            AND substr(source_reference, 9, 1) = '-' AND substr(source_reference, 14, 1) = '-'
            AND substr(source_reference, 19, 1) = '-' AND substr(source_reference, 24, 1) = '-'
            AND length(replace(source_reference, '-', '')) = 32
            AND replace(source_reference, '-', '') NOT GLOB '*[^0-9a-f]*')
    ),
    CHECK (
        (state = 'pending' AND evidence IS NULL AND recovery_halt IS NULL) OR
        (state IN ('proven', 'no_effects', 'superseded') AND evidence IS NOT NULL AND recovery_halt IS NULL) OR
        (state = 'halted' AND evidence IS NULL AND typeof(recovery_halt) = 'text' AND length(recovery_halt) BETWEEN 1 AND 4096)
    )
);

-- Other tables' triggers refer to the parent by name. SQLite resolves every
-- surviving trigger during ALTER TABLE RENAME, so detach them before the
-- parent is dropped and restore the exact definitions after the rename.
DROP TRIGGER native_operation_intents_retain_source;
DROP TRIGGER native_operation_intents_retain_run;
DROP TRIGGER native_operation_intents_retain_source_insert;
DROP TRIGGER native_operation_intents_retain_run_insert;
DROP TRIGGER native_operation_intents_retain_run_update;
DROP TRIGGER native_runtime_insert;
DROP TRIGGER native_send_insert;

DROP TABLE native_operation_intents;
ALTER TABLE native_operation_intents_v17 RENAME TO native_operation_intents;

INSERT INTO native_operation_intents
    (operation_id, kind, run_id, source_kind, source_reference, source_outbox_id,
     schedule_sha256, operation_payload, operation_sha256, send_deadline_ms,
     revision, state, evidence, supersedes, recovery_halt)
SELECT operation_id, kind, run_id, source_kind, source_reference, source_outbox_id,
       schedule_sha256, operation_payload, operation_sha256, send_deadline_ms,
       revision, state, evidence, supersedes, recovery_halt
FROM temp.native_operation_intents_v17_backup;

DROP TABLE temp.native_operation_intents_v17_backup;

-- One queue, one publisher, one active item. Halts retain the occupied slot.
CREATE UNIQUE INDEX native_operation_intents_unresolved
    ON native_operation_intents ((1)) WHERE state IN ('pending', 'halted');

-- Sparse recovery inventory also includes illegal terminal combinations. Proven
-- rows stay outside this index; the 33-ID scan never walks their payloads.
CREATE INDEX native_operation_intents_scan
    ON native_operation_intents (operation_id)
    WHERE state NOT IN ('proven', 'no_effects', 'superseded') OR evidence IS NULL
      OR typeof(evidence) <> 'blob' OR length(evidence) NOT BETWEEN 1 AND 4194304
      OR recovery_halt IS NOT NULL OR revision <> 1;

CREATE INDEX native_runtime_intent_run_lookup ON native_operation_intents(run_id);

CREATE TRIGGER native_operation_intents_insert_guard
BEFORE INSERT ON native_operation_intents
WHEN NEW.state <> 'pending' OR NEW.revision <> 0
  -- Migration 5 must replace this guard with actual adoption-manifest proof.
  OR NEW.source_kind <> 'schedule'
  OR EXISTS (SELECT 1 FROM native_operation_intents WHERE operation_id = NEW.operation_id OR state IN ('pending', 'halted')
      OR (NEW.supersedes IS NOT NULL AND supersedes = NEW.supersedes))
  OR NOT EXISTS (
      SELECT 1 FROM native_outbox o JOIN native_run_status n ON n.run_id = NEW.run_id
      WHERE o.id = NEW.source_outbox_id AND o.kind = 'schedule_run'
        AND o.prepared_payload IS NOT NULL AND o.prepared_sha256 = NEW.schedule_sha256
        AND o.recovery_halt IS NULL
        AND ((o.outcome = 'applied' AND o.completed_at IS NOT NULL)
             OR (o.outcome IS NULL AND o.completed_at IS NULL))
        AND typeof(n.run_id) = 'blob' AND length(n.run_id) = 16
        AND typeof(n.event_internal_id) = 'blob' AND length(n.event_internal_id) = 16
        AND (SELECT count(*) FROM function_runs f WHERE f.run_id = NEW.run_id) = 1
        AND EXISTS (SELECT 1 FROM function_runs f WHERE f.run_id = NEW.run_id
            AND typeof(f.run_id) = 'blob' AND length(f.run_id) = 16
            AND typeof(f.event_id) = 'blob' AND length(f.event_id) = 16
            AND f.event_id = n.event_internal_id AND f.function_id = n.function_id
            AND f.workspace_id = o.workspace_id)
  )
  OR (NEW.supersedes IS NOT NULL AND NOT EXISTS (
      SELECT 1 FROM native_operation_intents old
      WHERE old.operation_id = NEW.supersedes AND old.state = 'superseded'
        AND old.run_id = NEW.run_id AND old.source_kind = NEW.source_kind
        AND old.source_reference = NEW.source_reference AND old.source_outbox_id IS NEW.source_outbox_id
        AND old.schedule_sha256 = NEW.schedule_sha256
        AND old.send_deadline_ms < NEW.send_deadline_ms
  ))
BEGIN
    SELECT RAISE(ABORT, 'invalid native operation insertion or source association');
END;

CREATE TRIGGER native_operation_intents_immutable
BEFORE UPDATE ON native_operation_intents
WHEN NEW.operation_id IS NOT OLD.operation_id OR NEW.kind IS NOT OLD.kind
  OR NEW.run_id IS NOT OLD.run_id OR NEW.source_kind IS NOT OLD.source_kind
  OR NEW.source_reference IS NOT OLD.source_reference OR NEW.source_outbox_id IS NOT OLD.source_outbox_id
  OR NEW.schedule_sha256 IS NOT OLD.schedule_sha256
  OR NEW.operation_payload IS NOT OLD.operation_payload OR NEW.operation_sha256 IS NOT OLD.operation_sha256
  OR NEW.send_deadline_ms IS NOT OLD.send_deadline_ms OR NEW.supersedes IS NOT OLD.supersedes
  OR OLD.state <> 'pending' OR NEW.state = 'pending'
  OR OLD.evidence IS NOT NULL OR NEW.revision <> OLD.revision + 1
BEGIN
    SELECT RAISE(ABORT, 'native operation identity and terminal evidence are immutable');
END;

CREATE TRIGGER native_operation_intents_no_delete
BEFORE DELETE ON native_operation_intents
BEGIN
    SELECT RAISE(ABORT, 'native operation obligations require offline repair');
END;

-- Restore the exact external association triggers from migrations 4 and 6.
CREATE TRIGGER native_operation_intents_retain_source
BEFORE DELETE ON native_outbox
WHEN EXISTS (SELECT 1 FROM native_operation_intents WHERE source_outbox_id = OLD.id)
BEGIN
    SELECT RAISE(ABORT, 'native operation source must be retained');
END;
CREATE TRIGGER native_operation_intents_retain_run
BEFORE DELETE ON native_run_status
WHEN EXISTS (SELECT 1 FROM native_operation_intents WHERE run_id = OLD.run_id)
BEGIN
    SELECT RAISE(ABORT, 'native operation run must be retained');
END;
CREATE TRIGGER native_operation_intents_retain_source_insert
AFTER INSERT ON native_outbox
WHEN EXISTS (
    SELECT 1 FROM native_operation_intents i
    WHERE i.source_outbox_id = NEW.id OR NOT EXISTS (
        SELECT 1 FROM native_outbox o WHERE o.id = i.source_outbox_id
    )
)
BEGIN
    SELECT RAISE(ABORT, 'native operation source must be retained');
END;
CREATE TRIGGER native_operation_intents_retain_run_insert
AFTER INSERT ON native_run_status
WHEN EXISTS (
    SELECT 1 FROM native_operation_intents i
    WHERE i.run_id = NEW.run_id OR NOT EXISTS (
        SELECT 1 FROM native_run_status n WHERE n.run_id = i.run_id
    )
)
BEGIN
    SELECT RAISE(ABORT, 'native operation run must be retained');
END;
CREATE TRIGGER native_operation_intents_retain_run_update
AFTER UPDATE ON native_run_status
WHEN EXISTS (
    SELECT 1 FROM native_operation_intents i
    WHERE (i.run_id = NEW.run_id AND OLD.run_id IS NOT NEW.run_id)
       OR NOT EXISTS (
        SELECT 1 FROM native_run_status n WHERE n.run_id = i.run_id
    )
)
BEGIN
    SELECT RAISE(ABORT, 'native operation run must be retained');
END;
CREATE TRIGGER native_runtime_insert BEFORE INSERT ON native_runtime_windows
WHEN NEW.state<>'scheduled' OR NEW.revision<>0
 OR EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.window_id=NEW.window_id
   OR (w.series_id=NEW.series_id AND (w.ordinal=NEW.ordinal OR w.state IN ('scheduled','claimed','halted')))
   OR (NEW.previous_window_id IS NOT NULL AND w.previous_window_id=NEW.previous_window_id)
   OR (NEW.ordinal=0 AND w.ordinal=0 AND w.episode_key=NEW.episode_key))
 OR NOT EXISTS(SELECT 1 FROM native_run_status n JOIN function_runs f ON f.rowid=NEW.function_run_rowid
 JOIN events e ON e.rowid=NEW.event_rowid JOIN native_outbox o ON o.id=NEW.source_outbox_id
 WHERE n.rowid=NEW.run_status_rowid AND n.run_id IS NEW.run_id AND f.run_id IS n.run_id
 AND f.function_id IS n.function_id AND f.event_id IS n.event_internal_id AND e.internal_id IS n.event_internal_id
 AND f.workspace_id IS o.workspace_id AND typeof(e.internal_id)='blob' AND length(e.internal_id)=16
 AND (SELECT count(*) FROM function_runs WHERE run_id IS NEW.run_id)=1
 AND (SELECT count(*) FROM events WHERE internal_id IS n.event_internal_id)=1
 AND o.kind='schedule_run' AND o.prepared_payload IS NOT NULL AND o.prepared_sha256 IS NEW.schedule_sha256
 AND o.outcome='applied' AND o.completed_at IS NOT NULL AND o.recovery_halt IS NULL)
 OR (NEW.anchor_operation_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM native_operation_intents i
   WHERE i.operation_id=NEW.anchor_operation_id AND i.run_id IS NEW.run_id
   AND i.source_kind='schedule' AND i.source_outbox_id IS NEW.source_outbox_id AND i.schedule_sha256 IS NEW.schedule_sha256
   AND ((NEW.lane='coordination' AND i.state IN ('pending','proven')) OR (NEW.lane='sdk_http' AND i.state='proven'))))
 OR (NEW.lane='sdk_http' AND NEW.anchor_operation_id IS NULL)
 OR (NEW.anchor_operation_id IS NULL AND EXISTS(SELECT 1 FROM native_operation_intents i WHERE i.run_id IS NEW.run_id))
 OR (NEW.ordinal>0 AND NOT EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.window_id=NEW.previous_window_id
   AND w.state='settled' AND w.ordinal=NEW.ordinal-1 AND w.series_id=NEW.series_id AND w.episode_key=NEW.episode_key
   AND w.run_id IS NEW.run_id AND w.source_outbox_id=NEW.source_outbox_id AND w.schedule_sha256=NEW.schedule_sha256
   AND w.lane=NEW.lane AND w.anchor_operation_id IS NEW.anchor_operation_id))
BEGIN SELECT RAISE(ABORT,'invalid runtime window identity or association'); END;
CREATE TRIGGER native_send_insert BEFORE INSERT ON native_send_claims
WHEN NEW.revision<>0
 OR EXISTS(SELECT 1 FROM native_send_claims s WHERE s.send_id=NEW.send_id OR (s.window_id=NEW.window_id AND s.slot=NEW.slot)
 OR (NEW.operation_id IS NOT NULL AND s.operation_id=NEW.operation_id))
 OR NEW.slot<>(SELECT coalesce(max(slot),0)+1 FROM native_send_claims WHERE window_id=NEW.window_id)
 OR NOT EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.window_id=NEW.window_id AND w.state='claimed'
 AND NEW.authorized_at_ms>=w.claimed_at_ms AND NEW.authorized_at_ms<w.claim_until_ms
 AND ((NEW.lane='sdk_http' AND w.lane='sdk_http' AND NEW.slot=1) OR
 (NEW.lane='native_effect' AND w.lane='coordination' AND EXISTS(SELECT 1 FROM native_operation_intents i
 WHERE i.operation_id=NEW.operation_id AND i.run_id IS w.run_id AND i.source_outbox_id IS w.source_outbox_id
 AND i.source_kind='schedule' AND i.schedule_sha256 IS w.schedule_sha256 AND i.state='pending' AND i.revision=0))))
BEGIN SELECT RAISE(ABORT,'invalid send claim identity, slot or journal'); END;
