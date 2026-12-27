-- A pristine legacy schedule may be retired before the legacy dispatcher
-- claims it. Direct-owned, attempted, prepared, terminal, or otherwise
-- referenced schedule rows keep their owner record for recovery and fencing.
DROP TRIGGER native_run_owners_no_delete;

CREATE TRIGGER native_run_owners_delete_guard
BEFORE DELETE ON native_run_owners
BEGIN
  SELECT CASE WHEN OLD.owner <> 'legacy'
    THEN RAISE(ABORT, 'native schedule owner must be retained: direct owner') END;
  SELECT CASE WHEN EXISTS (
      SELECT 1 FROM native_operation_intents i WHERE i.source_outbox_id = OLD.outbox_id
  ) THEN RAISE(ABORT, 'native operation source must be retained') END;
  SELECT CASE WHEN EXISTS (
      SELECT 1 FROM native_runtime_windows w WHERE w.source_outbox_id = OLD.outbox_id
  ) THEN RAISE(ABORT, 'runtime linked physical row must be retained') END;
  SELECT CASE WHEN EXISTS (
      SELECT 1 FROM native_terminal_links l WHERE l.kind = 'source' AND l.target_rowid = OLD.outbox_id
  ) THEN RAISE(ABORT, 'terminal retained source must be retained') END;
  SELECT CASE WHEN EXISTS (
      WITH owner_source(source_run_id) AS (
          SELECT CASE
                   WHEN length(OLD.run_id) = 26
                    AND substr(OLD.run_id, 1, 1) GLOB '[0-7]'
                    AND OLD.run_id NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
                   THEN OLD.run_id
                   WHEN json_valid(o.payload)
                    AND length(json_extract(o.payload, '$.identity.runId')) = 26
                    AND substr(json_extract(o.payload, '$.identity.runId'), 1, 1) GLOB '[0-7]'
                    AND json_extract(o.payload, '$.identity.runId') NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
                   THEN json_extract(o.payload, '$.identity.runId')
                 END
          FROM native_outbox o
          WHERE o.id = OLD.outbox_id AND o.kind = 'schedule_run'
      ),
      digits(digit_index, value) AS (
          SELECT CAST(d.key AS INTEGER),
                 instr('0123456789ABCDEFGHJKMNPQRSTVWXYZ', substr(s.source_run_id, CAST(d.key AS INTEGER) + 1, 1)) - 1
          FROM owner_source s
          CROSS JOIN json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25]') d
          WHERE s.source_run_id IS NOT NULL
      ),
      bytes(byte_index, value) AS (
          SELECT CAST(b.key AS INTEGER),
                 CASE
                   WHEN ((2 + 8 * CAST(b.key AS INTEGER)) % 5) <= 2 THEN
                     (((SELECT value FROM digits WHERE digit_index = (2 + 8 * CAST(b.key AS INTEGER)) / 5) * 32
                       + (SELECT value FROM digits WHERE digit_index = (2 + 8 * CAST(b.key AS INTEGER)) / 5 + 1))
                      >> (2 - ((2 + 8 * CAST(b.key AS INTEGER)) % 5))) & 255
                   ELSE
                     (((SELECT value FROM digits WHERE digit_index = (2 + 8 * CAST(b.key AS INTEGER)) / 5) * 1024
                       + (SELECT value FROM digits WHERE digit_index = (2 + 8 * CAST(b.key AS INTEGER)) / 5 + 1) * 32
                       + (SELECT value FROM digits WHERE digit_index = (2 + 8 * CAST(b.key AS INTEGER)) / 5 + 2))
                      >> (7 - ((2 + 8 * CAST(b.key AS INTEGER)) % 5))) & 255
                 END
          FROM owner_source s
          CROSS JOIN json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]') b
          WHERE s.source_run_id IS NOT NULL
      ),
      run_id(value) AS (
          SELECT unhex(group_concat(printf('%02x', value), '' ORDER BY byte_index))
          FROM bytes
      )
      SELECT 1 FROM run_id source JOIN native_run_status status ON status.run_id = source.value
  ) THEN RAISE(ABORT, 'native schedule owner must be retained: run status reference') END;
  SELECT CASE WHEN NOT EXISTS (
      SELECT 1 FROM native_outbox o
      WHERE o.id = OLD.outbox_id AND o.kind = 'schedule_run'
        AND o.attempts = 0 AND o.claim_token IS NULL AND o.claim_until IS NULL
        AND o.claim_until_ms IS NULL AND o.outcome IS NULL AND o.completed_at IS NULL
        AND o.prepared_payload IS NULL AND o.prepared_sha256 IS NULL
        AND o.recovery_halt IS NULL AND o.had_unknown = 0
  ) THEN RAISE(ABORT, 'native schedule owner must be retained: source is not pristine') END;
END;

-- Parent deletion removes an owner only after the guard above proves the
-- legacy source is pristine and has no SQL run or receipt references.
CREATE TRIGGER native_schedule_owner_cleanup_before_delete
BEFORE DELETE ON native_outbox
WHEN OLD.kind = 'schedule_run'
BEGIN
    DELETE FROM native_run_owners WHERE outbox_id = OLD.id;
END;
