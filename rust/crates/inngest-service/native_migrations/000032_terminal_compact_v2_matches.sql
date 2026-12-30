-- Bounded V32 compact terminal decision seal. V1 match_evidence remains
-- untouched, and V31 empty receipts remain replayable. SQL binds durable IDs,
-- tenant/source/witness/child/status facts, and batch provenance at insertion.
-- SHA-256 contents and canonical ULID string-to-byte parsing remain Rust-only
-- validation boundaries. Batch queue IDs also use Go-compatible xxhash/base36,
-- which SQLite does not expose here. The trusted Rust writer checks the exact
-- source event and batch IDs plus the derived queue ID before this seal; replay
-- repeats those checks before a decision is used.
-- V32 continues V31's compact evidence sidecar and V1 seal unchanged. It
-- records the complete decision set that was current when the sidecar was
-- inserted. Replay validates only this durable evidence and its links; it
-- never consults the mutable function registry.
CREATE VIEW native_terminal_v2_matches(
  run_id, ordinal, item, generated_index, function_id, disposition_kind, scheduled_json
) AS
SELECT e.run_id,
       CAST(m.key AS INTEGER) AS ordinal,
       m.value AS item,
       CAST(json_extract(m.value,'$.generated_index') AS INTEGER) AS generated_index,
       json_extract(m.value,'$.function_id') AS function_id,
       json_extract(m.value,'$.disposition.kind') AS disposition_kind,
       CASE json_extract(m.value,'$.disposition.kind')
         WHEN 'scheduled' THEN json_extract(m.value,'$.disposition.scheduled')
         WHEN 'batch_scheduled' THEN json_extract(m.value,'$.disposition.scheduled.scheduled')
         WHEN 'batch_started_and_held' THEN json_extract(m.value,'$.disposition.scheduled.scheduled')
       END AS scheduled_json
FROM native_terminal_evidence_v2 e,
     json_each(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.matches') m
WHERE json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.v')=2;

-- The expected child links come from the sealed decision, not registrations.
-- target_id_json keeps byte-array wire IDs comparable with native_terminal_links.
CREATE VIEW native_terminal_v2_expected_links AS
SELECT d.run_id AS receipt_run_id, 'source' AS kind, 'parent' AS role,
       json_extract(d.payload,'$.source.authority.outbox_id') AS target_rowid,
       NULL AS target_id_json
FROM native_finalizations d
WHERE json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.v')=2
UNION ALL
SELECT d.run_id, 'status', 'parent', NULL,
       json_extract(d.payload,'$.source.run_id')
FROM native_finalizations d
WHERE json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.v')=2
UNION ALL
SELECT d.run_id, 'run', 'parent', json_extract(e.evidence,'$.parent_run.rowid'),
       json_extract(e.evidence,'$.parent_run.run_id')
FROM native_finalizations d JOIN native_terminal_evidence_v2 e ON e.run_id=d.run_id
WHERE json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.v')=2
UNION ALL
SELECT d.run_id, 'event', 'parent', json_extract(e.evidence,'$.parent_event.rowid'),
       json_extract(e.evidence,'$.parent_event.internal_id')
FROM native_finalizations d JOIN native_terminal_evidence_v2 e ON e.run_id=d.run_id
WHERE json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.v')=2
UNION ALL
SELECT d.run_id, 'finish', 'finish', json_extract(e.evidence,'$.finish.rowid'),
       json_extract(e.evidence,'$.finish.run_id')
FROM native_finalizations d JOIN native_terminal_evidence_v2 e ON e.run_id=d.run_id
WHERE json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.v')=2
UNION ALL
SELECT e.run_id, 'event', 'generated:'||g.key,
       json_extract(g.value,'$.rowid'), json_extract(g.value,'$.internal_id')
FROM native_terminal_evidence_v2 e,
     json_each(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.generated_events') g
UNION ALL
SELECT m.run_id, 'run', 'child:'||m.generated_index||':'||m.function_id,
       json_extract(m.scheduled_json,'$.run.rowid'),
       json_extract(m.scheduled_json,'$.run.run_id')
FROM native_terminal_v2_matches m WHERE m.scheduled_json IS NOT NULL
UNION ALL
SELECT m.run_id, 'source', 'child:'||m.generated_index||':'||m.function_id,
       json_extract(m.scheduled_json,'$.outbox.id'), NULL
FROM native_terminal_v2_matches m WHERE m.scheduled_json IS NOT NULL
UNION ALL
SELECT m.run_id, 'status', 'child:'||m.generated_index||':'||m.function_id,
       NULL, json_extract(m.scheduled_json,'$.run.run_id')
FROM native_terminal_v2_matches m WHERE m.scheduled_json IS NOT NULL;

DROP VIEW native_terminal_evidence_v2_invalid;
CREATE VIEW native_terminal_evidence_v2_invalid AS
SELECT d.run_id
FROM native_finalizations d
LEFT JOIN native_terminal_anchors a ON a.run_id=d.run_id AND a.receipt_rowid=d.rowid
LEFT JOIN native_terminal_evidence_v2 e ON e.run_id=d.run_id
WHERE json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.v')=2
 AND (
   e.run_id IS NULL OR a.run_id IS NULL OR a.legacy_unknown<>0 OR a.sealed<>1
   OR d.match_evidence IS NOT NULL
   OR json_type(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.lifecycle') IS NOT 'array'
   OR json_array_length(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.lifecycle')>2000
   OR json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.v') IS NOT 2
   OR json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.status') IS NOT
      json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.status')
   OR json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.finished_at_ms') IS NOT
      json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.finished_at_ms')
   OR (json_type(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.deferred_events') IS NOT 'array'
       AND json_type(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.deferred_events') IS NOT NULL)
   OR coalesce(json_array_length(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.deferred_events'),0)>20
   OR json_array_length(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.lifecycle')+
      coalesce(json_array_length(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.compact_projection.deferred_events'),0)>2020
   OR EXISTS(SELECT 1 FROM json_each(
        CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,
        '$.compact_projection.deferred_events') de
      WHERE json_type(de.value,'$.delivery_event_json') IS 'text'
        AND json_type(CASE
          WHEN json_valid(json_extract(de.value,'$.delivery_event_json'))
            THEN json_extract(de.value,'$.delivery_event_json')
          ELSE '{}' END,'$.v') IS NOT NULL)
   OR NOT json_valid(e.evidence)
   OR length(CAST(e.evidence AS BLOB))>4194304
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END) IS NOT 'object'
   OR EXISTS(SELECT 1 FROM json_tree(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END) jt
      WHERE jt.parent IS NOT NULL GROUP BY jt.parent,jt.key HAVING count(*)>1)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.v') IS NOT 2
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.matches') IS NOT 'array'
   OR (SELECT count(*) FROM json_each(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END))<>7
   OR EXISTS(SELECT 1 FROM json_each(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END)
      WHERE key NOT IN ('v','terminal_sha256','parent_run','parent_event','finish','generated_events','matches'))
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.generated_events') IS NOT 'array'
   OR json_array_length(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.generated_events') <>
      (SELECT count(*) FROM native_terminal_v2_expected_generated g WHERE g.run_id=d.run_id)
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run') IS NOT 'object'
   OR (SELECT count(*) FROM json_each(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run'))<>7
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.rowid') IS NOT 'integer'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.run_id') IS NOT 'array'
   OR json_array_length(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.run_id')<>16
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.event_id') IS NOT 'array'
   OR json_array_length(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.event_id')<>16
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.function_id') IS NOT 'text'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.function_version') IS NOT 'integer'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.workspace_id') IS NOT 'text'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.row_sha256') IS NOT 'text'
   OR length(json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.row_sha256'))<>64
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.row_sha256') GLOB '*[^0-9a-f]*'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event') IS NOT 'object'
   OR (SELECT count(*) FROM json_each(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event'))<>4
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.rowid') IS NOT 'integer'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.internal_id') IS NOT 'array'
   OR json_array_length(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.internal_id')<>16
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.event_id') IS NOT 'text'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.row_sha256') IS NOT 'text'
   OR length(json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.row_sha256'))<>64
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.row_sha256') GLOB '*[^0-9a-f]*'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish') IS NOT 'object'
   OR (SELECT count(*) FROM json_each(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish'))<>6
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.rowid') IS NOT 'integer'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.run_id') IS NOT 'array'
   OR json_array_length(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.run_id')<>16
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.status') IS NOT 'text'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.completed_step_count') IS NOT 'integer'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.created_at') IS NOT 'text'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.output_sha256') IS NOT 'text'
   OR length(json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.output_sha256'))<>64
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.output_sha256') GLOB '*[^0-9a-f]*'
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.terminal_sha256') IS NOT 'text'
   OR length(json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.terminal_sha256'))<>64
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.terminal_sha256') GLOB '*[^0-9a-f]*'
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.rowid') IS NOT (
      SELECT rowid FROM function_runs WHERE run_id IS d.run_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.run_id') IS NOT (
      SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+1,1))-1)*16+
                              instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+2,1))-1)
      FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.event_id') IS NOT (
      SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(n.event_internal_id),2*key+1,1))-1)*16+
                              instr('0123456789ABCDEF',substr(hex(n.event_internal_id),2*key+2,1))-1)
      FROM native_run_status n,json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')
      WHERE n.run_id IS d.run_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.function_id') IS NOT (
      SELECT function_id FROM function_runs WHERE run_id IS d.run_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.function_version') IS NOT (
      SELECT function_version FROM function_runs WHERE run_id IS d.run_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.workspace_id') IS NOT (
      SELECT workspace_id FROM function_runs WHERE run_id IS d.run_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.rowid') IS NOT (
      SELECT target_rowid FROM native_terminal_links WHERE receipt_run_id=d.run_id AND kind='event' AND role='parent')
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.event_id') IS NOT (
      SELECT event_id FROM events WHERE rowid=(
        SELECT target_rowid FROM native_terminal_links WHERE receipt_run_id=d.run_id AND kind='event' AND role='parent'))
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.internal_id') IS NOT (
      SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(target_id),2*key+1,1))-1)*16+
                              instr('0123456789ABCDEF',substr(hex(target_id),2*key+2,1))-1)
      FROM native_terminal_links,json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')
      WHERE receipt_run_id=d.run_id AND kind='event' AND role='parent')
   OR NOT EXISTS(SELECT 1 FROM native_terminal_links l JOIN events v ON v.rowid=l.target_rowid
      WHERE l.receipt_run_id=d.run_id AND l.kind='event' AND l.role='parent'
        AND l.target_id IS v.internal_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.rowid') IS NOT (
      SELECT target_rowid FROM native_terminal_links WHERE receipt_run_id=d.run_id AND kind='finish' AND role='finish')
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.status') IS NOT (
      SELECT status FROM function_finishes WHERE run_id IS d.run_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.completed_step_count') IS NOT (
      SELECT completed_step_count FROM function_finishes WHERE run_id IS d.run_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.created_at') IS NOT (
      SELECT created_at FROM function_finishes WHERE run_id IS d.run_id)
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.run_id') IS NOT (
      SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+1,1))-1)*16+
                              instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+2,1))-1)
      FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
   OR json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.source.run_id') IS NOT
      json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.run_id')
   OR json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.status') IS NOT
      json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.status')
   OR json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.finished_at') IS NOT
      json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.finish.created_at')
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.event_id') IS NOT
      json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_event.internal_id')
   OR NOT EXISTS(SELECT 1 FROM native_outbox o
      WHERE o.id=json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.source.authority.outbox_id')
        AND o.account_id IS CASE json_extract(json_extract(d.payload,'$.source.source_payload'),'$.v')
          WHEN 1 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.identity.accountId')
          WHEN 2 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.identity.accountId')
          WHEN 3 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.schedule.identity.accountId')
          WHEN 4 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.schedule.identity.accountId') END
        AND o.workspace_id IS CASE json_extract(json_extract(d.payload,'$.source.source_payload'),'$.v')
          WHEN 1 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.identity.envId')
          WHEN 2 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.identity.envId')
          WHEN 3 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.schedule.identity.envId')
          WHEN 4 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.schedule.identity.envId') END
        AND o.kind IS 'schedule_run'
        AND o.payload IS json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.source.source_payload')
        AND o.prepared_sha256 IS json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.source.schedule_sha256'))
   OR NOT EXISTS(SELECT 1 FROM native_run_status n
      WHERE n.run_id IS d.run_id AND n.status IS lower(json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.status'))
        AND n.function_id IS json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.function_id'))
   OR (SELECT count(*) FROM native_terminal_links l WHERE l.receipt_run_id=d.run_id)<>
      5 + (SELECT count(*) FROM native_terminal_v2_expected_generated g WHERE g.run_id=d.run_id)
      + 3 * (SELECT count(*) FROM native_terminal_v2_matches m WHERE m.run_id=d.run_id AND m.scheduled_json IS NOT NULL)
   OR EXISTS(SELECT 1 FROM native_terminal_skipped s WHERE s.receipt_run_id=d.run_id)
   OR NOT EXISTS(SELECT 1 FROM native_terminal_links l
      WHERE l.receipt_run_id=d.run_id AND l.kind='source' AND l.role='parent'
        AND l.target_rowid=json_extract(d.payload,'$.source.authority.outbox_id') AND l.target_id IS NULL)
   OR NOT EXISTS(SELECT 1 FROM native_terminal_links l
      WHERE l.receipt_run_id=d.run_id AND l.kind='status' AND l.role='parent'
        AND l.target_rowid IS NULL AND l.target_id IS d.run_id)
   OR NOT EXISTS(SELECT 1 FROM native_terminal_links l JOIN function_runs r ON r.rowid=l.target_rowid
      WHERE l.receipt_run_id=d.run_id AND l.kind='run' AND l.role='parent'
        AND l.target_id IS d.run_id AND r.run_id IS d.run_id)
   OR NOT EXISTS(SELECT 1 FROM native_terminal_links l JOIN events v ON v.rowid=l.target_rowid
      WHERE l.receipt_run_id=d.run_id AND l.kind='event' AND l.role='parent'
        AND l.target_id IS v.internal_id AND v.internal_id IS (
          SELECT n.event_internal_id FROM native_run_status n WHERE n.run_id IS d.run_id))
   OR NOT EXISTS(SELECT 1 FROM native_terminal_links l JOIN function_finishes f ON f.rowid=l.target_rowid
      WHERE l.receipt_run_id=d.run_id AND l.kind='finish' AND l.role='finish'
        AND l.target_id IS f.run_id AND f.run_id IS d.run_id)
   OR EXISTS(SELECT 1 FROM json_each(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.generated_events') m
      WHERE json_type(m.value) IS NOT 'object'
        OR (SELECT count(*) FROM json_each(m.value))<>5
        OR json_extract(m.value,'$.generated_index') IS NOT m.key
        OR json_type(m.value,'$.rowid') IS NOT 'integer' OR json_extract(m.value,'$.rowid')<=0
        OR json_type(m.value,'$.internal_id') IS NOT 'array' OR json_array_length(m.value,'$.internal_id')<>16
        OR json_type(m.value,'$.external_id') IS NOT 'text' OR length(json_extract(m.value,'$.external_id'))=0
        OR json_type(m.value,'$.event_sha256') IS NOT 'text'
        OR length(json_extract(m.value,'$.event_sha256'))<>64
        OR json_extract(m.value,'$.event_sha256') GLOB '*[^0-9a-f]*'
        OR NOT EXISTS(SELECT 1 FROM native_terminal_v2_expected_generated x
           WHERE x.run_id=d.run_id AND x.generated_index=m.key
             AND x.external_id IS json_extract(m.value,'$.external_id'))
        OR NOT EXISTS(SELECT 1 FROM events v
           WHERE v.rowid IS json_extract(m.value,'$.rowid')
             AND v.event_id IS json_extract(m.value,'$.external_id')
             AND json_extract(m.value,'$.internal_id') IS (
               SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(v.internal_id),2*key+1,1))-1)*16+
                                       instr('0123456789ABCDEF',substr(hex(v.internal_id),2*key+2,1))-1)
               FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')))
        OR NOT EXISTS(SELECT 1 FROM native_terminal_links l
           WHERE l.receipt_run_id=d.run_id AND l.kind='event'
             AND l.role='generated:'||m.key AND l.target_rowid IS json_extract(m.value,'$.rowid')
             AND l.target_id IS (SELECT internal_id FROM events WHERE rowid=json_extract(m.value,'$.rowid'))))
   OR json_array_length(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.matches')>32768
   OR EXISTS(SELECT 1 FROM native_terminal_v2_matches m
      WHERE m.run_id=d.run_id AND (
        json_type(m.item) IS NOT 'object'
        OR (SELECT count(*) FROM json_each(m.item))<>7
        OR EXISTS(SELECT 1 FROM json_each(m.item)
           WHERE key NOT IN ('generated_index','function_id','app_id','function_version',
                             'configuration_sha256','matching_trigger_indices','disposition'))
        OR json_type(m.item,'$.generated_index') IS NOT 'integer'
        OR m.generated_index<0
        OR m.generated_index>=json_array_length(e.evidence,'$.generated_events')
        OR json_type(m.item,'$.function_id') IS NOT 'text'
        OR length(m.function_id)=0
        OR (json_type(m.item,'$.app_id') IS NOT 'text' AND json_type(m.item,'$.app_id') IS NOT 'null')
        OR (json_type(m.item,'$.function_version') IS NOT 'integer' AND json_type(m.item,'$.function_version') IS NOT 'null')
        OR json_type(m.item,'$.configuration_sha256') IS NOT 'text'
        OR length(json_extract(m.item,'$.configuration_sha256'))<>64
        OR json_extract(m.item,'$.configuration_sha256') GLOB '*[^0-9a-f]*'
        OR json_type(m.item,'$.matching_trigger_indices') IS NOT 'array'
        OR (json_array_length(m.item,'$.matching_trigger_indices')=0
            AND (m.disposition_kind IS NOT 'skipped'
                 OR json_extract(m.item,'$.disposition.reason') NOT IN
                    ('invalid_configuration','no_matching_trigger','invalid_function_version','unsupported_trigger')))
        OR EXISTS(SELECT 1 FROM json_each(m.item,'$.matching_trigger_indices') ti
           WHERE ti.type<>'integer' OR ti.value<0
             OR (ti.key>0 AND ti.value<=json_extract(m.item,'$.matching_trigger_indices['||(ti.key-1)||']')))
        OR json_type(m.item,'$.disposition') IS NOT 'object'
        OR json_type(m.item,'$.disposition.kind') IS NOT 'text'
        OR m.disposition_kind NOT IN ('skipped','deduplicated','scheduled','batch_held',
                                      'batch_scheduled','batch_started_and_held')
        OR (m.disposition_kind='skipped' AND (
             (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
             OR json_type(m.item,'$.disposition.reason') IS NOT 'text'
             OR json_extract(m.item,'$.disposition.reason') NOT IN
                ('invalid_configuration','no_matching_trigger','invalid_function_version',
                 'unsupported_trigger','unsupported_connect','invalid_app',
                 'unsupported_configuration','batch_schedule_skipped',
                 'unsupported_representation','source_oversize')
             OR (json_extract(m.item,'$.disposition.reason') IN ('invalid_configuration','no_matching_trigger')
                 AND json_array_length(m.item,'$.matching_trigger_indices')<>0)))
        OR (m.disposition_kind='deduplicated' AND (
             (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
             OR json_type(m.item,'$.disposition.reservation') IS NOT 'object'
             OR (SELECT count(*) FROM json_each(m.item,'$.disposition.reservation'))<>7
             OR json_type(m.item,'$.disposition.reservation.account_id') IS NOT 'text'
             OR json_type(m.item,'$.disposition.reservation.workspace_id') IS NOT 'text'
             OR json_type(m.item,'$.disposition.reservation.function_id') IS NOT 'text'
             OR json_type(m.item,'$.disposition.reservation.event_id') IS NOT 'text'
             OR json_type(m.item,'$.disposition.reservation.run_id') IS NOT 'array'
             OR json_array_length(m.item,'$.disposition.reservation.run_id')<>16
             OR json_type(m.item,'$.disposition.reservation.created_at_ms') IS NOT 'integer'
             OR json_type(m.item,'$.disposition.reservation.expires_at_ms') IS NOT 'integer'))
        OR (m.disposition_kind='scheduled' AND (
             (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
             OR json_type(m.item,'$.disposition.scheduled') IS NOT 'object'))
        OR (m.disposition_kind='batch_held' AND (
             (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
             OR json_type(m.item,'$.disposition.batch_id') IS NOT 'text'
             OR length(json_extract(m.item,'$.disposition.batch_id'))<>26))
        OR (m.disposition_kind='batch_scheduled' AND (
             (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
             OR json_type(m.item,'$.disposition.scheduled') IS NOT 'object'
             OR (SELECT count(*) FROM json_each(m.item,'$.disposition.scheduled'))<>2
             OR json_type(m.item,'$.disposition.scheduled.batch_id') IS NOT 'text'
             OR length(json_extract(m.item,'$.disposition.scheduled.batch_id'))<>26
             OR json_type(m.item,'$.disposition.scheduled.scheduled') IS NOT 'object'
             OR json_type(m.item,'$.disposition.scheduled.scheduled.reservation') IS NOT 'null'))
        OR (m.disposition_kind='batch_started_and_held' AND (
             (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>3
             OR json_type(m.item,'$.disposition.held_batch_id') IS NOT 'text'
             OR length(json_extract(m.item,'$.disposition.held_batch_id'))<>26
             OR (json_type(m.item,'$.disposition.scheduled') IS NOT 'object'
                 AND json_type(m.item,'$.disposition.scheduled') IS NOT 'null')
             OR (json_type(m.item,'$.disposition.scheduled')='object' AND (
                 (SELECT count(*) FROM json_each(m.item,'$.disposition.scheduled'))<>2
                 OR json_type(m.item,'$.disposition.scheduled.batch_id') IS NOT 'text'
                 OR length(json_extract(m.item,'$.disposition.scheduled.batch_id'))<>26
                 OR json_extract(m.item,'$.disposition.scheduled.batch_id') IS json_extract(m.item,'$.disposition.held_batch_id')
                 OR json_type(m.item,'$.disposition.scheduled.scheduled') IS NOT 'object'
                 OR json_type(m.item,'$.disposition.scheduled.scheduled.reservation') IS NOT 'null'))))
        OR (m.scheduled_json IS NOT NULL AND (
             json_type(m.scheduled_json) IS NOT 'object'
             OR (SELECT count(*) FROM json_each(m.scheduled_json))<>5
             OR (json_type(m.scheduled_json,'$.reservation') IS NOT 'object'
                 AND json_type(m.scheduled_json,'$.reservation') IS NOT 'null')
             OR json_type(m.scheduled_json,'$.run') IS NOT 'object'
             OR (SELECT count(*) FROM json_each(m.scheduled_json,'$.run'))<>7
             OR json_type(m.scheduled_json,'$.run.rowid') IS NOT 'integer'
             OR json_type(m.scheduled_json,'$.run.run_id') IS NOT 'array'
             OR json_array_length(m.scheduled_json,'$.run.run_id')<>16
             OR json_type(m.scheduled_json,'$.run.event_id') IS NOT 'array'
             OR json_array_length(m.scheduled_json,'$.run.event_id')<>16
             OR json_type(m.scheduled_json,'$.run.function_id') IS NOT 'text'
             OR json_type(m.scheduled_json,'$.run.function_version') IS NOT 'integer'
             OR json_type(m.scheduled_json,'$.run.workspace_id') IS NOT 'text'
             OR json_type(m.scheduled_json,'$.run.row_sha256') IS NOT 'text'
             OR length(json_extract(m.scheduled_json,'$.run.row_sha256'))<>64
             OR json_extract(m.scheduled_json,'$.run.row_sha256') GLOB '*[^0-9a-f]*'
             OR json_type(m.scheduled_json,'$.internal_event_id') IS NOT 'array'
             OR json_array_length(m.scheduled_json,'$.internal_event_id')<>16
             OR json_type(m.scheduled_json,'$.outbox') IS NOT 'object'
             OR (SELECT count(*) FROM json_each(m.scheduled_json,'$.outbox'))<>6
             OR json_type(m.scheduled_json,'$.outbox.id') IS NOT 'integer'
             OR json_type(m.scheduled_json,'$.outbox.account_id') IS NOT 'text'
             OR json_type(m.scheduled_json,'$.outbox.workspace_id') IS NOT 'text'
             OR json_type(m.scheduled_json,'$.outbox.dedupe_key') IS NOT 'text'
             OR json_type(m.scheduled_json,'$.outbox.kind') IS NOT 'text'
             OR json_type(m.scheduled_json,'$.outbox.payload_sha256') IS NOT 'text'
             OR length(json_extract(m.scheduled_json,'$.outbox.payload_sha256'))<>64
             OR json_extract(m.scheduled_json,'$.outbox.payload_sha256') GLOB '*[^0-9a-f]*'
             OR json_type(m.scheduled_json,'$.source_sha256') IS NOT 'text'
             OR length(json_extract(m.scheduled_json,'$.source_sha256'))<>64
             OR json_extract(m.scheduled_json,'$.source_sha256') GLOB '*[^0-9a-f]*'
             OR (m.disposition_kind='scheduled' AND json_type(m.scheduled_json,'$.reservation') IS NOT 'object')
             OR (m.disposition_kind IN ('batch_scheduled','batch_started_and_held')
                 AND json_type(m.scheduled_json,'$.reservation') IS NOT 'null')
             OR (json_type(m.scheduled_json,'$.reservation')='object' AND (
                 (SELECT count(*) FROM json_each(m.scheduled_json,'$.reservation'))<>7
                 OR json_type(m.scheduled_json,'$.reservation.account_id') IS NOT 'text'
                 OR json_type(m.scheduled_json,'$.reservation.workspace_id') IS NOT 'text'
                 OR json_type(m.scheduled_json,'$.reservation.function_id') IS NOT 'text'
                 OR json_type(m.scheduled_json,'$.reservation.event_id') IS NOT 'text'
                 OR json_type(m.scheduled_json,'$.reservation.run_id') IS NOT 'array'
                 OR json_array_length(m.scheduled_json,'$.reservation.run_id')<>16
                 OR json_type(m.scheduled_json,'$.reservation.created_at_ms') IS NOT 'integer'
                 OR json_type(m.scheduled_json,'$.reservation.expires_at_ms') IS NOT 'integer'))))))
   OR EXISTS(SELECT 1 FROM native_terminal_v2_matches m
       JOIN native_terminal_v2_matches p ON p.run_id=m.run_id AND p.ordinal=m.ordinal-1
      WHERE m.run_id=d.run_id AND
        (p.generated_index>m.generated_index OR
         (p.generated_index=m.generated_index AND p.function_id COLLATE BINARY >= m.function_id COLLATE BINARY)))
   OR EXISTS(SELECT 1 FROM native_terminal_v2_expected_links x
      WHERE x.receipt_run_id=d.run_id AND NOT EXISTS(SELECT 1 FROM native_terminal_links l
        WHERE l.receipt_run_id=x.receipt_run_id AND l.kind=x.kind AND l.role=x.role
          AND l.target_rowid IS x.target_rowid
          AND (CASE WHEN l.target_id IS NULL THEN NULL ELSE
             (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+
                                      instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1)
              FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) END) IS x.target_id_json))
   OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.receipt_run_id=d.run_id
      AND NOT EXISTS(SELECT 1 FROM native_terminal_v2_expected_links x
        WHERE x.receipt_run_id=l.receipt_run_id AND x.kind=l.kind AND x.role=l.role
          AND x.target_rowid IS l.target_rowid
          AND x.target_id_json IS CASE WHEN l.target_id IS NULL THEN NULL ELSE
             (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+
                                      instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1)
              FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) END))
 );

-- Insertion and anchor sealing are one SQLite statement/transaction. The
-- V1 trigger remains the only writer of match_evidence; V2 requires that field
-- to stay NULL and records one ordered decision per active registration/event.
DROP TRIGGER native_terminal_evidence_v2_insert;
CREATE TRIGGER native_terminal_evidence_v2_insert
BEFORE INSERT ON native_terminal_evidence_v2
BEGIN
 SELECT CASE WHEN NOT json_valid(NEW.evidence) OR NOT EXISTS(
   SELECT 1 FROM native_finalizations d JOIN native_terminal_anchors a
     ON a.run_id=d.run_id AND a.receipt_rowid=d.rowid
   WHERE d.run_id=NEW.run_id AND d.match_evidence IS NULL
     AND a.legacy_unknown=0 AND a.sealed=0
     AND json_valid(d.payload) AND json_extract(d.payload,'$.v')=2
 ) THEN RAISE(ABORT,'invalid compact terminal evidence anchor') END;
 SELECT CASE WHEN
   json_type(NEW.evidence) IS NOT 'object'
   OR EXISTS(SELECT 1 FROM json_tree(CASE WHEN json_valid(NEW.evidence) THEN NEW.evidence ELSE '{}' END) jt
      WHERE jt.parent IS NOT NULL GROUP BY jt.parent,jt.key HAVING count(*)>1)
   OR json_extract(NEW.evidence,'$.v') IS NOT 2
   OR (SELECT count(*) FROM json_each(NEW.evidence))<>7
   OR EXISTS(SELECT 1 FROM json_each(NEW.evidence)
      WHERE key NOT IN ('v','terminal_sha256','parent_run','parent_event','finish','generated_events','matches'))
   OR json_type(NEW.evidence,'$.terminal_sha256') IS NOT 'text'
   OR length(CAST(NEW.evidence AS BLOB))>4194304
   OR length(json_extract(NEW.evidence,'$.terminal_sha256'))<>64
   OR json_extract(NEW.evidence,'$.terminal_sha256') GLOB '*[^0-9a-f]*'
   OR json_type(NEW.evidence,'$.matches') IS NOT 'array'
   OR json_type(NEW.evidence,'$.generated_events') IS NOT 'array'
   OR json_array_length(NEW.evidence,'$.generated_events')>2020
   OR json_type(NEW.evidence,'$.parent_run') IS NOT 'object'
   OR (SELECT count(*) FROM json_each(NEW.evidence,'$.parent_run'))<>7
   OR json_type(NEW.evidence,'$.parent_run.rowid') IS NOT 'integer'
   OR json_type(NEW.evidence,'$.parent_run.run_id') IS NOT 'array'
   OR json_array_length(NEW.evidence,'$.parent_run.run_id')<>16
   OR json_type(NEW.evidence,'$.parent_run.event_id') IS NOT 'array'
   OR json_array_length(NEW.evidence,'$.parent_run.event_id')<>16
   OR json_type(NEW.evidence,'$.parent_run.function_id') IS NOT 'text'
   OR json_type(NEW.evidence,'$.parent_run.function_version') IS NOT 'integer'
   OR json_type(NEW.evidence,'$.parent_run.workspace_id') IS NOT 'text'
   OR json_type(NEW.evidence,'$.parent_run.row_sha256') IS NOT 'text'
   OR length(json_extract(NEW.evidence,'$.parent_run.row_sha256'))<>64
   OR json_extract(NEW.evidence,'$.parent_run.row_sha256') GLOB '*[^0-9a-f]*'
   OR json_type(NEW.evidence,'$.parent_event') IS NOT 'object'
   OR (SELECT count(*) FROM json_each(NEW.evidence,'$.parent_event'))<>4
   OR json_type(NEW.evidence,'$.parent_event.rowid') IS NOT 'integer'
   OR json_type(NEW.evidence,'$.parent_event.internal_id') IS NOT 'array'
   OR json_array_length(NEW.evidence,'$.parent_event.internal_id')<>16
   OR json_type(NEW.evidence,'$.parent_event.event_id') IS NOT 'text'
   OR json_type(NEW.evidence,'$.parent_event.row_sha256') IS NOT 'text'
   OR length(json_extract(NEW.evidence,'$.parent_event.row_sha256'))<>64
   OR json_extract(NEW.evidence,'$.parent_event.row_sha256') GLOB '*[^0-9a-f]*'
   OR json_type(NEW.evidence,'$.finish') IS NOT 'object'
   OR (SELECT count(*) FROM json_each(NEW.evidence,'$.finish'))<>6
   OR json_type(NEW.evidence,'$.finish.rowid') IS NOT 'integer'
   OR json_type(NEW.evidence,'$.finish.run_id') IS NOT 'array'
   OR json_array_length(NEW.evidence,'$.finish.run_id')<>16
   OR json_type(NEW.evidence,'$.finish.status') IS NOT 'text'
   OR json_type(NEW.evidence,'$.finish.completed_step_count') IS NOT 'integer'
   OR json_type(NEW.evidence,'$.finish.created_at') IS NOT 'text'
   OR json_type(NEW.evidence,'$.finish.output_sha256') IS NOT 'text'
   OR length(json_extract(NEW.evidence,'$.finish.output_sha256'))<>64
   OR json_extract(NEW.evidence,'$.finish.output_sha256') GLOB '*[^0-9a-f]*'
   OR EXISTS(SELECT 1 FROM native_finalizations d
      WHERE d.run_id=NEW.run_id AND (
        json_type(d.payload,'$.compact_projection.lifecycle') IS NOT 'array'
        OR json_array_length(d.payload,'$.compact_projection.lifecycle')>2000
        OR json_extract(d.payload,'$.compact_projection.v') IS NOT 2
        OR json_extract(d.payload,'$.compact_projection.status') IS NOT json_extract(d.payload,'$.status')
        OR json_extract(d.payload,'$.compact_projection.finished_at_ms') IS NOT json_extract(d.payload,'$.finished_at_ms')
        OR (json_type(d.payload,'$.compact_projection.deferred_events') IS NOT 'array'
            AND json_type(d.payload,'$.compact_projection.deferred_events') IS NOT NULL)
        OR coalesce(json_array_length(d.payload,'$.compact_projection.deferred_events'),0)>20
        OR json_array_length(d.payload,'$.compact_projection.lifecycle')+
           coalesce(json_array_length(d.payload,'$.compact_projection.deferred_events'),0)>2020
        OR json_array_length(NEW.evidence,'$.generated_events') <>
          (SELECT count(*) FROM native_terminal_v2_expected_generated g WHERE g.run_id=d.run_id)
        OR (SELECT count(*) FROM native_terminal_links l WHERE l.receipt_run_id=d.run_id)<>
          5 + (SELECT count(*) FROM native_terminal_v2_expected_generated g WHERE g.run_id=d.run_id)
          + 3 * (SELECT count(*) FROM json_each(NEW.evidence,'$.matches') m
                 WHERE json_extract(m.value,'$.disposition.kind') IN ('scheduled','batch_scheduled')
                    OR (json_extract(m.value,'$.disposition.kind')='batch_started_and_held'
                        AND json_type(m.value,'$.disposition.scheduled')='object'))
        OR EXISTS(SELECT 1 FROM native_terminal_skipped s WHERE s.receipt_run_id=d.run_id)
        OR json_extract(NEW.evidence,'$.parent_run.rowid') IS NOT (
          SELECT rowid FROM function_runs WHERE run_id IS d.run_id)
        OR json_extract(NEW.evidence,'$.parent_run.run_id') IS NOT (
          SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+1,1))-1)*16+
                                  instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+2,1))-1)
          FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
        OR json_extract(NEW.evidence,'$.parent_run.event_id') IS NOT (
          SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(n.event_internal_id),2*key+1,1))-1)*16+
                                  instr('0123456789ABCDEF',substr(hex(n.event_internal_id),2*key+2,1))-1)
          FROM native_run_status n,
               json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')
          WHERE n.run_id IS d.run_id)
        OR json_extract(NEW.evidence,'$.parent_run.function_id') IS NOT (
          SELECT function_id FROM function_runs WHERE run_id IS d.run_id)
        OR json_extract(NEW.evidence,'$.parent_run.function_version') IS NOT (
          SELECT function_version FROM function_runs WHERE run_id IS d.run_id)
        OR json_extract(NEW.evidence,'$.parent_run.workspace_id') IS NOT (
          SELECT workspace_id FROM function_runs WHERE run_id IS d.run_id)
        OR NOT EXISTS(SELECT 1 FROM native_run_status n
          WHERE n.run_id IS d.run_id
            AND n.status IS lower(json_extract(d.payload,'$.status'))
            AND n.function_id IS json_extract(NEW.evidence,'$.parent_run.function_id'))
        OR json_extract(NEW.evidence,'$.parent_event.rowid') IS NOT (
          SELECT target_rowid FROM native_terminal_links WHERE receipt_run_id=d.run_id AND kind='event' AND role='parent')
        OR json_extract(NEW.evidence,'$.parent_event.internal_id') IS NOT (
          SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(target_id),2*key+1,1))-1)*16+
                                  instr('0123456789ABCDEF',substr(hex(target_id),2*key+2,1))-1)
          FROM native_terminal_links,json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')
          WHERE receipt_run_id=d.run_id AND kind='event' AND role='parent')
        OR json_extract(NEW.evidence,'$.parent_event.event_id') IS NOT (
          SELECT event_id FROM events WHERE rowid=(
            SELECT target_rowid FROM native_terminal_links
            WHERE receipt_run_id=d.run_id AND kind='event' AND role='parent'))
        OR json_extract(NEW.evidence,'$.finish.rowid') IS NOT (
          SELECT target_rowid FROM native_terminal_links WHERE receipt_run_id=d.run_id AND kind='finish' AND role='finish')
        OR json_extract(NEW.evidence,'$.finish.run_id') IS NOT (
          SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+1,1))-1)*16+
                                  instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+2,1))-1)
          FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
        OR json_extract(NEW.evidence,'$.finish.status') IS NOT (
          SELECT status FROM function_finishes WHERE run_id IS d.run_id)
        OR json_extract(NEW.evidence,'$.finish.completed_step_count') IS NOT (
          SELECT completed_step_count FROM function_finishes WHERE run_id IS d.run_id)
        OR json_extract(NEW.evidence,'$.finish.created_at') IS NOT (
          SELECT created_at FROM function_finishes WHERE run_id IS d.run_id)
        OR json_extract(NEW.evidence,'$.finish.run_id') IS NOT (
          SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+1,1))-1)*16+
                                  instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+2,1))-1)
          FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
        OR json_extract(d.payload,'$.source.run_id') IS NOT json_extract(NEW.evidence,'$.parent_run.run_id')
        OR json_extract(d.payload,'$.status') IS NOT json_extract(NEW.evidence,'$.finish.status')
        OR json_extract(d.payload,'$.finished_at') IS NOT json_extract(NEW.evidence,'$.finish.created_at')
        OR json_extract(NEW.evidence,'$.parent_run.event_id') IS NOT json_extract(NEW.evidence,'$.parent_event.internal_id')
        OR NOT EXISTS(SELECT 1 FROM native_outbox o
          WHERE o.id=json_extract(d.payload,'$.source.authority.outbox_id')
            AND o.account_id IS CASE json_extract(json_extract(d.payload,'$.source.source_payload'),'$.v')
              WHEN 1 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.identity.accountId')
              WHEN 2 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.identity.accountId')
              WHEN 3 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.schedule.identity.accountId')
              WHEN 4 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.schedule.identity.accountId') END
            AND o.workspace_id IS CASE json_extract(json_extract(d.payload,'$.source.source_payload'),'$.v')
              WHEN 1 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.identity.envId')
              WHEN 2 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.identity.envId')
              WHEN 3 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.schedule.identity.envId')
              WHEN 4 THEN json_extract(json_extract(d.payload,'$.source.source_payload'),'$.schedule.identity.envId') END
            AND o.kind IS 'schedule_run'
            AND o.payload IS json_extract(d.payload,'$.source.source_payload')
            AND o.prepared_sha256 IS json_extract(d.payload,'$.source.schedule_sha256'))
      ))
   OR EXISTS(SELECT 1 FROM json_each(NEW.evidence,'$.generated_events') m
      WHERE json_type(m.value) IS NOT 'object'
        OR (SELECT count(*) FROM json_each(m.value))<>5
        OR json_extract(m.value,'$.generated_index') IS NOT m.key
        OR json_type(m.value,'$.rowid') IS NOT 'integer' OR json_extract(m.value,'$.rowid')<=0
        OR json_type(m.value,'$.internal_id') IS NOT 'array' OR json_array_length(m.value,'$.internal_id')<>16
        OR json_type(m.value,'$.external_id') IS NOT 'text' OR length(json_extract(m.value,'$.external_id'))=0
        OR json_type(m.value,'$.event_sha256') IS NOT 'text'
        OR length(json_extract(m.value,'$.event_sha256'))<>64
        OR json_extract(m.value,'$.event_sha256') GLOB '*[^0-9a-f]*'
        OR NOT EXISTS(SELECT 1 FROM native_terminal_v2_expected_generated x
           WHERE x.run_id=NEW.run_id AND x.generated_index=m.key
             AND x.external_id IS json_extract(m.value,'$.external_id'))
        OR NOT EXISTS(SELECT 1 FROM events v
           WHERE v.rowid IS json_extract(m.value,'$.rowid')
             AND v.event_id IS json_extract(m.value,'$.external_id')
             AND json_extract(m.value,'$.internal_id') IS (
               SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(v.internal_id),2*key+1,1))-1)*16+
                                       instr('0123456789ABCDEF',substr(hex(v.internal_id),2*key+2,1))-1)
               FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')))
        OR NOT EXISTS(SELECT 1 FROM native_terminal_links l
           WHERE l.receipt_run_id=NEW.run_id AND l.kind='event'
             AND l.role='generated:'||m.key AND l.target_rowid IS json_extract(m.value,'$.rowid')
             AND l.target_id IS (SELECT internal_id FROM events WHERE rowid=json_extract(m.value,'$.rowid'))))
 THEN RAISE(ABORT,'invalid compact terminal evidence manifest') END;
 WITH active AS (
   SELECT f.id, f.app_id, f.config, a.method
   FROM functions f LEFT JOIN apps a ON a.id=f.app_id
   WHERE f.archived_at IS NULL AND a.archived_at IS NULL
 ), matches(ordinal,item,generated_index,function_id,disposition_kind,scheduled_json,
           scheduled_batch_id,held_batch_id) AS (
   SELECT CAST(m.key AS INTEGER) AS ordinal, m.value AS item,
          CAST(json_extract(m.value,'$.generated_index') AS INTEGER) AS generated_index,
          json_extract(m.value,'$.function_id') AS function_id,
          json_extract(m.value,'$.disposition.kind') AS disposition_kind,
          CASE json_extract(m.value,'$.disposition.kind')
            WHEN 'scheduled' THEN json_extract(m.value,'$.disposition.scheduled')
            WHEN 'batch_scheduled' THEN json_extract(m.value,'$.disposition.scheduled.scheduled')
            WHEN 'batch_started_and_held' THEN json_extract(m.value,'$.disposition.scheduled.scheduled')
          END AS scheduled_json,
          CASE json_extract(m.value,'$.disposition.kind')
            WHEN 'batch_scheduled' THEN json_extract(m.value,'$.disposition.scheduled.batch_id')
            WHEN 'batch_started_and_held' THEN json_extract(m.value,'$.disposition.scheduled.batch_id')
          END AS scheduled_batch_id,
          CASE json_extract(m.value,'$.disposition.kind')
            WHEN 'batch_held' THEN json_extract(m.value,'$.disposition.batch_id')
            WHEN 'batch_started_and_held' THEN json_extract(m.value,'$.disposition.held_batch_id')
          END AS held_batch_id
   FROM json_each(NEW.evidence,'$.matches') m
 ), parent AS (
   SELECT d.payload,
          json_extract(d.payload,'$.source.source_payload') AS source_payload,
          json_extract(d.payload,'$.source.authority.outbox_id') AS outbox_id,
          json_extract(d.payload,'$.source.source_sha256') AS source_sha256,
          json_extract(d.payload,'$.source.schedule_sha256') AS schedule_sha256,
          json_extract(d.payload,'$.status') AS status,
          json_extract(d.payload,'$.finished_at_ms') AS finished_at_ms,
          json_extract(NEW.evidence,'$.terminal_sha256') AS terminal_sha256
   FROM native_finalizations d WHERE d.run_id=NEW.run_id
 ), parent_identity AS (
   SELECT
     CASE json_extract(source_payload,'$.v')
       WHEN 1 THEN json_extract(source_payload,'$.identity.accountId')
       WHEN 2 THEN json_extract(source_payload,'$.identity.accountId')
       WHEN 3 THEN json_extract(source_payload,'$.schedule.identity.accountId')
       WHEN 4 THEN json_extract(source_payload,'$.schedule.identity.accountId') END AS account_id,
     CASE json_extract(source_payload,'$.v')
       WHEN 1 THEN json_extract(source_payload,'$.identity.envId')
       WHEN 2 THEN json_extract(source_payload,'$.identity.envId')
       WHEN 3 THEN json_extract(source_payload,'$.schedule.identity.envId')
       WHEN 4 THEN json_extract(source_payload,'$.schedule.identity.envId') END AS workspace_id,
     CASE json_extract(source_payload,'$.v')
       WHEN 1 THEN json_extract(source_payload,'$.identity.runId')
       WHEN 2 THEN json_extract(source_payload,'$.identity.runId')
       WHEN 3 THEN json_extract(source_payload,'$.schedule.identity.runId')
       WHEN 4 THEN json_extract(source_payload,'$.schedule.identity.runId') END AS run_id
   FROM parent
 ), generated AS (
   SELECT g.generated_index, g.external_id, g.internal_id,
          json_extract(NEW.evidence,'$.generated_events['||g.generated_index||'].rowid') AS rowid,
          CASE WHEN g.generated_index<coalesce(
              json_array_length(p.payload,'$.compact_projection.lifecycle'),0)
            THEN '{"id":'||json_quote(g.external_id)||',"name":'||json_quote(ev.event_name)||
              ',"data":'||ev.event_data||',"ts":'||p.finished_at_ms||'}'
            ELSE json_extract(p.payload,'$.compact_projection.deferred_events['||
              (g.generated_index-coalesce(
                json_array_length(p.payload,'$.compact_projection.lifecycle'),0))||
              '].delivery_event_json') END AS event_json
   FROM native_terminal_v2_expected_generated g
   JOIN events ev ON ev.rowid=json_extract(NEW.evidence,'$.generated_events['||g.generated_index||'].rowid')
   CROSS JOIN parent p
   WHERE g.run_id=NEW.run_id
 ), registration_stats AS (
   SELECT count(*) AS registration_count,
          coalesce(sum(length(CAST(id AS BLOB)) + coalesce(length(CAST(app_id AS BLOB)),0)
                       + length(CAST(config AS BLOB)) + coalesce(length(CAST(method AS BLOB)),0)),0) AS registration_bytes
   FROM active
 )
 SELECT CASE WHEN
   (SELECT registration_count FROM registration_stats)>32768
   OR (SELECT registration_bytes FROM registration_stats)>4194304
   OR (SELECT count(*) FROM matches)<>(SELECT count(*) FROM generated)*(SELECT registration_count FROM registration_stats)
   OR EXISTS(SELECT 1 FROM generated g
      WHERE json_type(CASE WHEN json_valid(g.event_json) THEN g.event_json ELSE '{}' END,'$.v') IS NOT NULL)
   OR json_array_length(NEW.evidence,'$.matches')>32768
   OR EXISTS(SELECT 1 FROM matches m WHERE
      json_type(m.item) IS NOT 'object'
      OR (SELECT count(*) FROM json_each(m.item))<>7
      OR EXISTS(SELECT 1 FROM json_each(m.item)
         WHERE key NOT IN ('generated_index','function_id','app_id','function_version',
                           'configuration_sha256','matching_trigger_indices','disposition'))
      OR json_type(m.item,'$.generated_index') IS NOT 'integer'
      OR m.generated_index<0 OR m.generated_index>2019
      OR NOT EXISTS(SELECT 1 FROM generated g WHERE g.generated_index=m.generated_index)
      OR json_type(m.item,'$.function_id') IS NOT 'text' OR length(m.function_id)=0
      OR (json_type(m.item,'$.app_id') IS NOT 'text' AND json_type(m.item,'$.app_id') IS NOT 'null')
      OR (json_type(m.item,'$.function_version') IS NOT 'integer' AND json_type(m.item,'$.function_version') IS NOT 'null')
      OR json_type(m.item,'$.configuration_sha256') IS NOT 'text'
      OR length(json_extract(m.item,'$.configuration_sha256'))<>64
      OR json_extract(m.item,'$.configuration_sha256') GLOB '*[^0-9a-f]*'
      OR json_type(m.item,'$.matching_trigger_indices') IS NOT 'array'
      OR (json_array_length(m.item,'$.matching_trigger_indices')=0
          AND (m.disposition_kind IS NOT 'skipped'
               OR json_extract(m.item,'$.disposition.reason') NOT IN
                  ('invalid_configuration','no_matching_trigger','invalid_function_version','unsupported_trigger')))
      OR json_type(m.item,'$.disposition') IS NOT 'object'
      OR json_type(m.item,'$.disposition.kind') IS NOT 'text'
      OR m.disposition_kind NOT IN ('skipped','deduplicated','scheduled','batch_held',
                                    'batch_scheduled','batch_started_and_held')
      OR EXISTS(SELECT 1 FROM json_each(m.item,'$.matching_trigger_indices') ti
         WHERE ti.type<>'integer' OR ti.value<0
            OR (ti.key>0 AND ti.value<=json_extract(m.item,'$.matching_trigger_indices['||(ti.key-1)||']')))
      OR (m.disposition_kind='skipped' AND (
           (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
           OR json_type(m.item,'$.disposition.reason') IS NOT 'text'
           OR json_extract(m.item,'$.disposition.reason') NOT IN
             ('invalid_configuration','no_matching_trigger','invalid_function_version',
              'unsupported_trigger','unsupported_connect','invalid_app','unsupported_configuration',
              'batch_schedule_skipped','unsupported_representation','source_oversize')
           OR (json_extract(m.item,'$.disposition.reason') IN ('invalid_configuration','no_matching_trigger')
               AND json_array_length(m.item,'$.matching_trigger_indices')<>0)))
      OR (m.disposition_kind='deduplicated' AND (
           (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
           OR json_type(m.item,'$.disposition.reservation') IS NOT 'object'
           OR (SELECT count(*) FROM json_each(m.item,'$.disposition.reservation'))<>7
           OR json_type(m.item,'$.disposition.reservation.account_id') IS NOT 'text'
           OR json_type(m.item,'$.disposition.reservation.workspace_id') IS NOT 'text'
           OR json_type(m.item,'$.disposition.reservation.function_id') IS NOT 'text'
           OR json_type(m.item,'$.disposition.reservation.event_id') IS NOT 'text'
           OR json_type(m.item,'$.disposition.reservation.run_id') IS NOT 'array'
           OR json_array_length(m.item,'$.disposition.reservation.run_id')<>16
           OR json_type(m.item,'$.disposition.reservation.created_at_ms') IS NOT 'integer'
           OR json_type(m.item,'$.disposition.reservation.expires_at_ms') IS NOT 'integer'))
      OR (m.disposition_kind='scheduled' AND (
           (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
           OR json_type(m.item,'$.disposition.scheduled') IS NOT 'object'))
      OR (m.disposition_kind='batch_held' AND (
           (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
           OR json_type(m.item,'$.disposition.batch_id') IS NOT 'text'
           OR length(json_extract(m.item,'$.disposition.batch_id'))<>26))
      OR (m.disposition_kind='batch_scheduled' AND (
           (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>2
           OR json_type(m.item,'$.disposition.scheduled') IS NOT 'object'
           OR (SELECT count(*) FROM json_each(m.item,'$.disposition.scheduled'))<>2
           OR json_type(m.item,'$.disposition.scheduled.batch_id') IS NOT 'text'
           OR length(json_extract(m.item,'$.disposition.scheduled.batch_id'))<>26
           OR json_type(m.item,'$.disposition.scheduled.scheduled') IS NOT 'object'
           OR json_type(m.item,'$.disposition.scheduled.scheduled.reservation') IS NOT 'null'))
      OR (m.disposition_kind='batch_started_and_held' AND (
           (SELECT count(*) FROM json_each(m.item,'$.disposition'))<>3
           OR json_type(m.item,'$.disposition.held_batch_id') IS NOT 'text'
           OR length(json_extract(m.item,'$.disposition.held_batch_id'))<>26
           OR (json_type(m.item,'$.disposition.scheduled') IS NOT 'object'
               AND json_type(m.item,'$.disposition.scheduled') IS NOT 'null')
           OR (json_type(m.item,'$.disposition.scheduled')='object' AND (
               (SELECT count(*) FROM json_each(m.item,'$.disposition.scheduled'))<>2
               OR json_type(m.item,'$.disposition.scheduled.batch_id') IS NOT 'text'
               OR length(json_extract(m.item,'$.disposition.scheduled.batch_id'))<>26
               OR json_extract(m.item,'$.disposition.scheduled.batch_id') IS json_extract(m.item,'$.disposition.held_batch_id')
               OR json_type(m.item,'$.disposition.scheduled.scheduled') IS NOT 'object'
               OR json_type(m.item,'$.disposition.scheduled.scheduled.reservation') IS NOT 'null'))))
      OR (m.scheduled_json IS NOT NULL AND (
           json_type(m.scheduled_json) IS NOT 'object'
           OR (SELECT count(*) FROM json_each(m.scheduled_json))<>5
           OR (json_type(m.scheduled_json,'$.reservation') IS NOT 'object'
               AND json_type(m.scheduled_json,'$.reservation') IS NOT 'null')
           OR json_type(m.scheduled_json,'$.run') IS NOT 'object'
           OR (SELECT count(*) FROM json_each(m.scheduled_json,'$.run'))<>7
           OR json_type(m.scheduled_json,'$.run.rowid') IS NOT 'integer'
           OR json_type(m.scheduled_json,'$.run.run_id') IS NOT 'array'
           OR json_array_length(m.scheduled_json,'$.run.run_id')<>16
           OR json_type(m.scheduled_json,'$.run.event_id') IS NOT 'array'
           OR json_array_length(m.scheduled_json,'$.run.event_id')<>16
           OR json_type(m.scheduled_json,'$.run.function_id') IS NOT 'text'
           OR json_type(m.scheduled_json,'$.run.function_version') IS NOT 'integer'
           OR json_type(m.scheduled_json,'$.run.workspace_id') IS NOT 'text'
           OR json_type(m.scheduled_json,'$.run.row_sha256') IS NOT 'text'
           OR length(json_extract(m.scheduled_json,'$.run.row_sha256'))<>64
           OR json_extract(m.scheduled_json,'$.run.row_sha256') GLOB '*[^0-9a-f]*'
           OR json_type(m.scheduled_json,'$.internal_event_id') IS NOT 'array'
           OR json_array_length(m.scheduled_json,'$.internal_event_id')<>16
           OR json_type(m.scheduled_json,'$.outbox') IS NOT 'object'
           OR (SELECT count(*) FROM json_each(m.scheduled_json,'$.outbox'))<>6
           OR json_type(m.scheduled_json,'$.outbox.id') IS NOT 'integer'
           OR json_type(m.scheduled_json,'$.outbox.account_id') IS NOT 'text'
           OR json_type(m.scheduled_json,'$.outbox.workspace_id') IS NOT 'text'
           OR json_type(m.scheduled_json,'$.outbox.dedupe_key') IS NOT 'text'
           OR json_type(m.scheduled_json,'$.outbox.kind') IS NOT 'text'
           OR json_type(m.scheduled_json,'$.outbox.payload_sha256') IS NOT 'text'
           OR length(json_extract(m.scheduled_json,'$.outbox.payload_sha256'))<>64
           OR json_extract(m.scheduled_json,'$.outbox.payload_sha256') GLOB '*[^0-9a-f]*'
           OR json_type(m.scheduled_json,'$.source_sha256') IS NOT 'text'
           OR length(json_extract(m.scheduled_json,'$.source_sha256'))<>64
           OR json_extract(m.scheduled_json,'$.source_sha256') GLOB '*[^0-9a-f]*'
           OR (m.disposition_kind='scheduled' AND json_type(m.scheduled_json,'$.reservation') IS NOT 'object')
           OR (m.disposition_kind IN ('batch_scheduled','batch_started_and_held')
               AND json_type(m.scheduled_json,'$.reservation') IS NOT 'null')
           OR (json_type(m.scheduled_json,'$.reservation')='object' AND (
               (SELECT count(*) FROM json_each(m.scheduled_json,'$.reservation'))<>7
               OR json_type(m.scheduled_json,'$.reservation.account_id') IS NOT 'text'
               OR json_type(m.scheduled_json,'$.reservation.workspace_id') IS NOT 'text'
               OR json_type(m.scheduled_json,'$.reservation.function_id') IS NOT 'text'
               OR json_type(m.scheduled_json,'$.reservation.event_id') IS NOT 'text'
               OR json_type(m.scheduled_json,'$.reservation.run_id') IS NOT 'array'
               OR json_array_length(m.scheduled_json,'$.reservation.run_id')<>16
               OR json_type(m.scheduled_json,'$.reservation.created_at_ms') IS NOT 'integer'
               OR json_type(m.scheduled_json,'$.reservation.expires_at_ms') IS NOT 'integer')))))
   OR EXISTS(SELECT 1 FROM matches m
      JOIN matches p ON p.ordinal=m.ordinal-1
      WHERE p.generated_index>m.generated_index OR
            (p.generated_index=m.generated_index AND p.function_id COLLATE BINARY>=m.function_id COLLATE BINARY))
   OR EXISTS(SELECT 1 FROM matches m LEFT JOIN active f ON f.id IS m.function_id
      WHERE f.id IS NULL
         OR json_extract(m.item,'$.app_id') IS NOT f.app_id
         OR json_extract(m.item,'$.function_version') IS NOT
            CASE WHEN json_valid(f.config)
                       AND json_type(CASE WHEN json_valid(f.config) THEN f.config ELSE '{}' END,'$.fv')='integer'
                       AND json_extract(CASE WHEN json_valid(f.config) THEN f.config ELSE '{}' END,'$.fv') BETWEEN 0 AND 4294967295
                 THEN json_extract(f.config,'$.fv') END
         OR EXISTS(SELECT 1 FROM json_each(m.item,'$.matching_trigger_indices') ti
              WHERE (json_type(CASE WHEN json_valid(f.config) THEN f.config ELSE '{}' END,'$.triggers')='array'
                       AND ti.value>=json_array_length(CASE WHEN json_valid(f.config) THEN f.config ELSE '{}' END,'$.triggers'))
                 OR (json_type(CASE WHEN json_valid(f.config) THEN f.config ELSE '{}' END,'$.triggers') IS NOT 'array')))
   OR EXISTS(SELECT 1 FROM matches m JOIN matches p
         ON p.generated_index=m.generated_index AND p.function_id IS m.function_id AND p.ordinal<m.ordinal)
   OR EXISTS(SELECT 1 FROM matches m
      JOIN generated g ON g.generated_index=m.generated_index
      WHERE m.disposition_kind='deduplicated' AND NOT EXISTS(
        SELECT 1 FROM native_function_event_dedupe r CROSS JOIN parent_identity p
        WHERE r.account_id IS p.account_id AND r.workspace_id IS p.workspace_id
          AND r.function_id IS m.function_id AND r.event_id IS g.external_id
          AND r.created_at_ms IS json_extract(m.item,'$.disposition.reservation.created_at_ms')
          AND r.expires_at_ms IS json_extract(m.item,'$.disposition.reservation.expires_at_ms')
          AND r.expires_at_ms>=json_extract((SELECT payload FROM parent),'$.finished_at_ms')
          AND json_extract(m.item,'$.disposition.reservation.account_id') IS r.account_id
          AND json_extract(m.item,'$.disposition.reservation.workspace_id') IS r.workspace_id
          AND json_extract(m.item,'$.disposition.reservation.function_id') IS r.function_id
          AND json_extract(m.item,'$.disposition.reservation.event_id') IS r.event_id
          AND json_extract(m.item,'$.disposition.reservation.run_id') IS
            (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(r.run_id),2*key+1,1))-1)*16+
                                     instr('0123456789ABCDEF',substr(hex(r.run_id),2*key+2,1))-1)
             FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
          AND json_extract(m.item,'$.disposition.reservation.run_id') IS
            (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(r.run_id),2*key+1,1))-1)*16+
                                     instr('0123456789ABCDEF',substr(hex(r.run_id),2*key+2,1))-1)
             FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))))
   OR EXISTS(SELECT 1 FROM matches m WHERE m.scheduled_json IS NOT NULL AND (
       NOT EXISTS(SELECT 1 FROM native_terminal_links l
          WHERE l.receipt_run_id=NEW.run_id AND l.kind='source'
            AND l.role='child:'||m.generated_index||':'||m.function_id
            AND l.target_rowid IS json_extract(m.scheduled_json,'$.outbox.id') AND l.target_id IS NULL)
       OR NOT EXISTS(SELECT 1 FROM native_terminal_links l
          WHERE l.receipt_run_id=NEW.run_id AND l.kind='run'
            AND l.role='child:'||m.generated_index||':'||m.function_id
            AND l.target_rowid IS json_extract(m.scheduled_json,'$.run.rowid')
            AND l.target_id IS (SELECT run_id FROM function_runs WHERE rowid=json_extract(m.scheduled_json,'$.run.rowid'))
            AND json_extract(m.scheduled_json,'$.run.run_id') IS
              (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+
                                       instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1)
               FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')))
       OR NOT EXISTS(SELECT 1 FROM native_terminal_links l
          WHERE l.receipt_run_id=NEW.run_id AND l.kind='status'
            AND l.role='child:'||m.generated_index||':'||m.function_id
            AND l.target_rowid IS NULL
            AND l.target_id IS (SELECT run_id FROM function_runs WHERE rowid=json_extract(m.scheduled_json,'$.run.rowid'))
            AND json_extract(m.scheduled_json,'$.run.run_id') IS
              (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+
                                       instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1)
               FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')))))
   OR EXISTS(SELECT 1 FROM matches m
      WHERE m.disposition_kind IN ('scheduled','batch_scheduled','batch_started_and_held')
        AND m.scheduled_json IS NOT NULL
        AND NOT EXISTS(
          SELECT 1 FROM native_outbox o
          JOIN function_runs f ON 1=1
          JOIN native_run_status n ON n.run_id=f.run_id
          JOIN generated g ON g.generated_index=m.generated_index
          JOIN events ev ON ev.rowid=g.rowid
          CROSS JOIN parent_identity p
          WHERE f.rowid IS json_extract(m.scheduled_json,'$.run.rowid')
            AND o.id IS json_extract(m.scheduled_json,'$.outbox.id')
            AND o.account_id IS json_extract(m.scheduled_json,'$.outbox.account_id')
            AND o.workspace_id IS json_extract(m.scheduled_json,'$.outbox.workspace_id')
            AND o.dedupe_key IS json_extract(m.scheduled_json,'$.outbox.dedupe_key')
            AND o.kind IS json_extract(m.scheduled_json,'$.outbox.kind')
            AND o.kind='schedule_run'
            AND o.account_id IS p.account_id AND o.workspace_id IS p.workspace_id
            AND typeof(o.payload)='text' AND json_valid(o.payload)
            AND json_type(o.payload,'$.v') IS 'integer'
            AND (json_extract(o.payload,'$.v') IN (2,4)
                 OR (json_extract(o.payload,'$.v')=1
                     AND m.disposition_kind='batch_started_and_held'))
            AND o.dedupe_key IS 'schedule:'||CASE json_extract(o.payload,'$.v')
              WHEN 1 THEN json_extract(o.payload,'$.identity.runId')
              WHEN 2 THEN json_extract(o.payload,'$.identity.runId')
              WHEN 4 THEN json_extract(o.payload,'$.schedule.identity.runId') END
            AND CASE json_extract(o.payload,'$.v')
              WHEN 1 THEN json_extract(o.payload,'$.identity.functionId')
              WHEN 2 THEN json_extract(o.payload,'$.identity.functionId')
              WHEN 4 THEN json_extract(o.payload,'$.schedule.identity.functionId') END IS m.function_id
            AND CASE json_extract(o.payload,'$.v')
              WHEN 1 THEN json_extract(o.payload,'$.identity.appId')
              WHEN 2 THEN json_extract(o.payload,'$.identity.appId')
              WHEN 4 THEN json_extract(o.payload,'$.schedule.identity.appId') END IS json_extract(m.item,'$.app_id')
            AND CASE json_extract(o.payload,'$.v')
              WHEN 1 THEN json_extract(o.payload,'$.identity.accountId')
              WHEN 2 THEN json_extract(o.payload,'$.identity.accountId')
              WHEN 4 THEN json_extract(o.payload,'$.schedule.identity.accountId') END IS p.account_id
            AND CASE json_extract(o.payload,'$.v')
              WHEN 1 THEN json_extract(o.payload,'$.identity.envId')
              WHEN 2 THEN json_extract(o.payload,'$.identity.envId')
              WHEN 4 THEN json_extract(o.payload,'$.schedule.identity.envId') END IS p.workspace_id
            AND CASE json_extract(o.payload,'$.v')
              WHEN 1 THEN json_extract(o.payload,'$.function.version')
              WHEN 2 THEN json_extract(o.payload,'$.function.version')
              WHEN 4 THEN json_extract(o.payload,'$.schedule.function.version') END IS json_extract(m.item,'$.function_version')
            AND CASE json_extract(o.payload,'$.v')
              WHEN 1 THEN json_extract(o.payload,'$.identity.functionId')
              WHEN 2 THEN json_extract(o.payload,'$.identity.functionId')
              WHEN 4 THEN json_extract(o.payload,'$.schedule.identity.functionId') END IS m.function_id
            AND typeof(o.prepared_payload)='text' AND json_valid(o.prepared_payload)
            AND typeof(o.prepared_sha256)='text' AND length(o.prepared_sha256)=64
            AND o.prepared_sha256 NOT GLOB '*[^0-9a-f]*'
            AND json(json_extract(o.prepared_payload,'$.source')) IS json(o.payload)
            AND json_extract(o.prepared_payload,'$.source.v') IS json_extract(o.payload,'$.v')
            AND json_type(o.prepared_payload,'$.item_id') IS 'text'
            AND length(json_extract(o.prepared_payload,'$.item_id'))>0
            AND json_type(o.prepared_payload,'$.queue_args') IS 'array'
            AND json_type(o.prepared_payload,'$.queue_args[0]') IS 'text'
            AND json_valid(json_extract(o.prepared_payload,'$.queue_args[0]'))
            AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.id') IS
                json_extract(o.prepared_payload,'$.item_id')
            AND json_extract(o.prepared_payload,'$.source_sha256') IS json_extract(m.scheduled_json,'$.source_sha256')
            AND json_extract(m.scheduled_json,'$.source_sha256') IS json_extract(m.scheduled_json,'$.outbox.payload_sha256')
            AND f.run_id IS NOT NULL
            AND json_extract(m.scheduled_json,'$.run.rowid') IS f.rowid
            AND json_extract(m.scheduled_json,'$.run.function_id') IS f.function_id
            AND json_extract(m.scheduled_json,'$.run.function_version') IS f.function_version
            AND json_extract(m.scheduled_json,'$.run.workspace_id') IS f.workspace_id
            AND json_extract(m.scheduled_json,'$.run.run_id') IS
              (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(f.run_id),2*key+1,1))-1)*16+
                                       instr('0123456789ABCDEF',substr(hex(f.run_id),2*key+2,1))-1)
               FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
            AND json_extract(m.scheduled_json,'$.run.event_id') IS
              (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(f.event_id),2*key+1,1))-1)*16+
                                       instr('0123456789ABCDEF',substr(hex(f.event_id),2*key+2,1))-1)
               FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
            AND json_extract(m.scheduled_json,'$.internal_event_id') IS
              (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(f.event_id),2*key+1,1))-1)*16+
                                       instr('0123456789ABCDEF',substr(hex(f.event_id),2*key+2,1))-1)
               FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
            AND f.function_id IS m.function_id AND n.function_id IS f.function_id
            AND n.event_internal_id IS f.event_id AND n.status='queued'
            AND ((m.disposition_kind='scheduled' AND json_extract(o.payload,'$.v')=2
                    AND f.batch_id IS NULL
                    AND json_extract(o.payload,'$.internal_event_id') IS g.internal_id
                    AND json_type(o.payload,'$.event_json') IS 'text'
                    AND json_extract(o.payload,'$.event_json') IS g.event_json
                    AND json_valid(json_extract(o.payload,'$.event_json'))
                    AND json_extract(json_extract(o.payload,'$.event_json'),'$.id') IS g.external_id
                    AND json_extract(json_extract(o.payload,'$.event_json'),'$.name') IS ev.event_name
                    AND json(json_extract(json_extract(o.payload,'$.event_json'),'$.data')) IS json(ev.event_data)
                    AND (SELECT count(*) FROM json_each(o.payload,'$.provenance'))=11
                    AND json_type(o.payload,'$.provenance.v') IS 'integer'
                    AND json_extract(o.payload,'$.provenance.v') IS 2
                    AND json_extract(o.payload,'$.provenance.parent_run_id') IS p.run_id
                    AND json_extract(o.payload,'$.provenance.parent_outbox_id') IS (SELECT outbox_id FROM parent)
                    AND json_extract(o.payload,'$.provenance.parent_source_sha256') IS (SELECT source_sha256 FROM parent)
                    AND json_extract(o.payload,'$.provenance.parent_schedule_sha256') IS (SELECT schedule_sha256 FROM parent)
                    AND json_extract(o.payload,'$.provenance.terminal_sha256') IS (SELECT terminal_sha256 FROM parent)
                    AND json_extract(o.payload,'$.provenance.status') IS (SELECT status FROM parent)
                    AND json_type(o.payload,'$.provenance.generated_index') IS 'integer'
                    AND json_extract(o.payload,'$.provenance.generated_index') IS m.generated_index
                    AND json_extract(o.payload,'$.provenance.event_rowid') IS g.rowid
                    AND json_extract(o.payload,'$.provenance.external_event_id') IS g.external_id
                    AND json_extract(o.payload,'$.provenance.internal_event_id') IS g.internal_id)
                 OR (m.disposition_kind IN ('batch_scheduled','batch_started_and_held')
                    AND json_extract(o.payload,'$.v')=4
                    AND f.batch_id IS NOT NULL
                    AND json_type(o.payload,'$.schedule.batch') IS 'object'
                    AND json_type(o.payload,'$.schedule.batch.events') IS 'array'
                    AND json_type(o.payload,'$.members') IS 'array'
                    AND json_array_length(o.payload,'$.members')=json_array_length(o.payload,'$.schedule.batch.events')+1
                    AND json_type(o.payload,'$.schedule.internal_event_id') IS 'text'
                    AND json_type(o.payload,'$.schedule.event.id') IS 'text'
                    AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.evtID') IS
                        json_extract(o.payload,'$.schedule.internal_event_id')
                    AND json_type(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.eventIDs') IS 'array'
                    AND json_array_length(
                          json_extract(o.prepared_payload,'$.queue_args[0]'),
                          '$.data.identifier.eventIDs')=json_array_length(o.payload,'$.schedule.batch.events')+1
                    AND NOT EXISTS(
                      SELECT 1 FROM json_each(
                        json_extract(o.prepared_payload,'$.queue_args[0]'),
                        '$.data.identifier.eventIDs') qi
                      WHERE (CAST(qi.key AS INTEGER)=0
                             AND qi.value IS NOT json_extract(o.payload,'$.schedule.internal_event_id'))
                         OR EXISTS(
                           SELECT 1 FROM json_each(o.payload,'$.schedule.batch.events') be
                           WHERE CAST(qi.key AS INTEGER)=CAST(be.key AS INTEGER)+1
                             AND qi.value IS NOT json_extract(be.value,'$.internal_event_id')))
                    AND NOT EXISTS(
                      SELECT 1 FROM json_each(o.payload,'$.schedule.batch.events') be
                      WHERE json_type(be.value,'$.internal_event_id') IS NOT 'text'
                         OR json_type(be.value,'$.event.id') IS NOT 'text')
                    AND (SELECT count(DISTINCT internal_event_id) FROM (
                      SELECT json_extract(o.payload,'$.schedule.internal_event_id') AS internal_event_id
                      UNION ALL
                      SELECT json_extract(be.value,'$.internal_event_id')
                      FROM json_each(o.payload,'$.schedule.batch.events') be
                    ))=json_array_length(o.payload,'$.schedule.batch.events')+1
                    AND (SELECT count(DISTINCT event_id) FROM (
                      SELECT json_extract(o.payload,'$.schedule.event.id') AS event_id
                      UNION ALL
                      SELECT json_extract(be.value,'$.event.id')
                      FROM json_each(o.payload,'$.schedule.batch.events') be
                    ))=json_array_length(o.payload,'$.schedule.batch.events')+1
                    AND json_extract(o.payload,'$.schedule.batch.id') IS m.scheduled_batch_id)
                 OR (m.disposition_kind='batch_started_and_held'
                    AND json_extract(o.payload,'$.v')=1
                    AND f.batch_id IS NOT NULL
                    AND json_type(o.payload,'$.batch') IS 'object'
                    AND json_type(o.payload,'$.batch.id') IS 'text'
                    AND json_type(o.payload,'$.batch.events') IS 'array'
                    AND json_type(o.payload,'$.internal_event_id') IS 'text'
                    AND json_type(o.payload,'$.event.id') IS 'text'
                    AND json_extract(o.payload,'$.batch.id') IS m.scheduled_batch_id
                    AND json_type(o.payload,'$.members') IS NULL
                    AND json_type(o.payload,'$.provenance') IS NULL
                    AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.runID') IS
                        json_extract(o.payload,'$.identity.runId')
                    AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.wID') IS
                        json_extract(o.payload,'$.identity.functionId')
                    AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.wv') IS
                        json_extract(o.payload,'$.function.version')
                    AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.evtID') IS
                        json_extract(o.payload,'$.internal_event_id')
                    AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.aID') IS
                        json_extract(o.payload,'$.identity.accountId')
                    AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.wsID') IS
                        json_extract(o.payload,'$.identity.envId')
                    AND json_extract(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.appID') IS
                        json_extract(o.payload,'$.identity.appId')
                    AND json_type(json_extract(o.prepared_payload,'$.queue_args[0]'),'$.data.identifier.eventIDs') IS 'array'
                    AND json_array_length(
                          json_extract(o.prepared_payload,'$.queue_args[0]'),
                          '$.data.identifier.eventIDs')=json_array_length(o.payload,'$.batch.events')+1
                    AND NOT EXISTS(
                      SELECT 1 FROM json_each(
                        json_extract(o.prepared_payload,'$.queue_args[0]'),
                        '$.data.identifier.eventIDs') qi
                      WHERE (CAST(qi.key AS INTEGER)=0
                             AND qi.value IS NOT json_extract(o.payload,'$.internal_event_id'))
                         OR EXISTS(
                           SELECT 1 FROM json_each(o.payload,'$.batch.events') be
                           WHERE CAST(qi.key AS INTEGER)=CAST(be.key AS INTEGER)+1
                             AND qi.value IS NOT json_extract(be.value,'$.internal_event_id')))
                    AND NOT EXISTS(
                      SELECT 1 FROM json_each(o.payload,'$.batch.events') be
                      WHERE json_type(be.value,'$.internal_event_id') IS NOT 'text'
                         OR json_type(be.value,'$.event.id') IS NOT 'text'
                         OR json_type(be.value,'$.provenance') IS NOT NULL
                         OR json_type(be.value,'$.event.provenance') IS NOT NULL)
                    AND (SELECT count(DISTINCT internal_event_id) FROM (
                      SELECT json_extract(o.payload,'$.internal_event_id') AS internal_event_id
                      UNION ALL
                      SELECT json_extract(be.value,'$.internal_event_id')
                      FROM json_each(o.payload,'$.batch.events') be
                    ))=json_array_length(o.payload,'$.batch.events')+1
                    AND (SELECT count(DISTINCT event_id) FROM (
                      SELECT json_extract(o.payload,'$.event.id') AS event_id
                      UNION ALL
                      SELECT json_extract(be.value,'$.event.id')
                      FROM json_each(o.payload,'$.batch.events') be
                    ))=json_array_length(o.payload,'$.batch.events')+1))
            AND (m.disposition_kind<>'batch_scheduled' OR
                 (SELECT count(*) FROM json_each(o.payload,'$.members') bm
                 WHERE (
                   (CAST(bm.key AS INTEGER)=0
                    AND json_extract(o.payload,'$.schedule.internal_event_id') IS g.internal_id
                    AND json_extract(o.payload,'$.schedule.event.id') IS g.external_id)
                   OR EXISTS(
                     SELECT 1 FROM json_each(o.payload,'$.schedule.batch.events') be
                     WHERE CAST(be.key AS INTEGER)+1=CAST(bm.key AS INTEGER)
                       AND json_extract(be.value,'$.internal_event_id') IS g.internal_id
                       AND json_extract(be.value,'$.event.id') IS g.external_id))
                   AND json_type(bm.value,'$.event_json') IS 'text'
                   AND json_extract(bm.value,'$.event_json') IS g.event_json
                   AND json_type(bm.value,'$.provenance') IS 'object'
                   AND (SELECT count(*) FROM json_each(bm.value,'$.provenance'))=11
                   AND json_type(bm.value,'$.provenance.v') IS 'integer'
                   AND json_extract(bm.value,'$.provenance.v') IS 2
                   AND json_extract(bm.value,'$.provenance.parent_run_id') IS
                       (SELECT run_id FROM parent_identity)
                   AND json_extract(bm.value,'$.provenance.parent_outbox_id') IS
                       (SELECT outbox_id FROM parent)
                   AND json_extract(bm.value,'$.provenance.parent_source_sha256') IS
                       (SELECT source_sha256 FROM parent)
                   AND json_extract(bm.value,'$.provenance.parent_schedule_sha256') IS
                       (SELECT schedule_sha256 FROM parent)
                   AND json_extract(bm.value,'$.provenance.terminal_sha256') IS
                       (SELECT terminal_sha256 FROM parent)
                   AND json_extract(bm.value,'$.provenance.status') IS
                       (SELECT status FROM parent)
                   AND json_type(bm.value,'$.provenance.generated_index') IS 'integer'
                   AND json_extract(bm.value,'$.provenance.generated_index') IS m.generated_index
                   AND json_extract(bm.value,'$.provenance.event_rowid') IS g.rowid
                   AND json_extract(bm.value,'$.provenance.external_event_id') IS g.external_id
                   AND json_extract(bm.value,'$.provenance.internal_event_id') IS g.internal_id
                   AND json_extract(json_extract(bm.value,'$.event_json'),'$.id') IS g.external_id
                   AND json_extract(json_extract(bm.value,'$.event_json'),'$.name') IS ev.event_name
                   AND json(json_extract(json_extract(bm.value,'$.event_json'),'$.data')) IS json(ev.event_data))=1)
            -- A started-and-held receipt names the prior batch and run; the
            -- current generated event is validated against the held member below.
            AND (m.disposition_kind<>'batch_started_and_held' OR
                 (m.scheduled_batch_id IS NOT m.held_batch_id
                  AND json_extract(m.scheduled_json,'$.run.run_id') IS NOT
                      json_extract(NEW.evidence,'$.parent_run.run_id')))
            AND (m.disposition_kind<>'scheduled' OR EXISTS(
                 SELECT 1 FROM native_function_event_dedupe r
                 WHERE r.account_id IS json_extract(m.scheduled_json,'$.reservation.account_id')
                   AND r.workspace_id IS json_extract(m.scheduled_json,'$.reservation.workspace_id')
                   AND r.function_id IS m.function_id
                   AND r.event_id IS (SELECT external_id FROM native_terminal_v2_expected_generated g WHERE g.run_id=NEW.run_id AND g.generated_index=m.generated_index)
                   AND r.run_id IS f.run_id
                   AND json_extract(m.scheduled_json,'$.reservation.run_id') IS
                     (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(r.run_id),2*key+1,1))-1)*16+
                                              instr('0123456789ABCDEF',substr(hex(r.run_id),2*key+2,1))-1)
                      FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
                   AND r.created_at_ms IS json_extract(m.scheduled_json,'$.reservation.created_at_ms')
                   AND r.expires_at_ms IS json_extract(m.scheduled_json,'$.reservation.expires_at_ms')
                   AND r.created_at_ms>=json_extract((SELECT payload FROM parent),'$.finished_at_ms')
                   AND r.expires_at_ms>=json_extract((SELECT payload FROM parent),'$.finished_at_ms')))
        ))
   OR EXISTS(SELECT 1 FROM matches m
      JOIN generated g ON g.generated_index=m.generated_index
      JOIN events ev ON ev.rowid=g.rowid
      WHERE m.disposition_kind IN ('batch_held','batch_started_and_held')
        AND NOT EXISTS(SELECT 1 FROM native_batches b
          JOIN native_batch_items bi ON bi.batch_id=b.batch_id
          WHERE b.batch_id IS m.held_batch_id AND b.function_id IS m.function_id
            AND bi.event_id IS g.external_id
            AND bi.event_internal_id IS ev.internal_id
            AND typeof(bi.event)='text' AND json_valid(bi.event)
            AND json_type(bi.event) IS 'object'
            -- Event.Map adds user and may add only nonempty meta.sessions here.
            -- Terminal lifecycle and deferred producers never set the event v.
            AND json_type(bi.event,'$.v') IS NULL
            AND json_type(g.event_json,'$.v') IS NULL
            AND (SELECT count(*) FROM json_each(bi.event))=
                5+CASE WHEN json_type(g.event_json,'$.meta.sessions') IS 'object' THEN 1 ELSE 0 END
            AND json_extract(bi.event,'$.id') IS g.external_id
            AND json_extract(bi.event,'$.name') IS ev.event_name
            AND json(json_extract(bi.event,'$.data')) IS json(ev.event_data)
            AND json_extract(bi.event,'$.id') IS json_extract(g.event_json,'$.id')
            AND json_extract(bi.event,'$.name') IS json_extract(g.event_json,'$.name')
            AND json(json_extract(bi.event,'$.data')) IS
                json(json_extract(g.event_json,'$.data'))
            AND json_type(bi.event,'$.ts') IS 'integer'
            AND json_extract(bi.event,'$.ts') IS (SELECT finished_at_ms FROM parent)
            AND json_extract(bi.event,'$.ts') IS json_extract(g.event_json,'$.ts')
            AND json_type(bi.event,'$.user') IS 'object'
            AND (SELECT count(*) FROM json_each(bi.event,'$.user'))=0
            AND ((json_type(g.event_json,'$.meta.sessions') IS 'object'
                  AND json_type(bi.event,'$.meta') IS 'object'
                  AND (SELECT count(*) FROM json_each(bi.event,'$.meta'))=1
                  AND json_type(bi.event,'$.meta.sessions') IS 'object'
                  AND json(json_extract(bi.event,'$.meta.sessions')) IS
                      json(json_extract(g.event_json,'$.meta.sessions')))
                 OR (json_type(g.event_json,'$.meta.sessions') IS NOT 'object'
                     AND json_type(bi.event,'$.meta') IS NULL))
            AND typeof(bi.source_provenance)='text' AND json_valid(bi.source_provenance)
            AND (SELECT count(*) FROM json_each(bi.source_provenance))=2
            AND json_type(bi.source_provenance,'$.event_json') IS 'text'
            AND json_extract(bi.source_provenance,'$.event_json') IS g.event_json
            AND json_valid(json_extract(bi.source_provenance,'$.event_json'))
            AND json_extract(json_extract(bi.source_provenance,'$.event_json'),'$.id') IS g.external_id
            AND json_extract(json_extract(bi.source_provenance,'$.event_json'),'$.name') IS ev.event_name
            AND json(json_extract(json_extract(bi.source_provenance,'$.event_json'),'$.data')) IS json(ev.event_data)
            AND (SELECT count(*) FROM json_each(bi.source_provenance,'$.provenance'))=11
            AND json_type(bi.source_provenance,'$.provenance.v') IS 'integer'
            AND json_extract(bi.source_provenance,'$.provenance.v') IS 2
            AND json_extract(bi.source_provenance,'$.provenance.parent_run_id') IS (SELECT run_id FROM parent_identity)
            AND json_extract(bi.source_provenance,'$.provenance.parent_outbox_id') IS (SELECT outbox_id FROM parent)
            AND json_extract(bi.source_provenance,'$.provenance.parent_source_sha256') IS (SELECT source_sha256 FROM parent)
            AND json_extract(bi.source_provenance,'$.provenance.parent_schedule_sha256') IS (SELECT schedule_sha256 FROM parent)
            AND json_extract(bi.source_provenance,'$.provenance.terminal_sha256') IS (SELECT terminal_sha256 FROM parent)
            AND json_extract(bi.source_provenance,'$.provenance.status') IS (SELECT status FROM parent)
            AND json_type(bi.source_provenance,'$.provenance.generated_index') IS 'integer'
            AND json_extract(bi.source_provenance,'$.provenance.generated_index') IS m.generated_index
            AND json_extract(bi.source_provenance,'$.provenance.event_rowid') IS g.rowid
            AND json_extract(bi.source_provenance,'$.provenance.external_event_id') IS g.external_id
            AND json_extract(bi.source_provenance,'$.provenance.internal_event_id') IS g.internal_id)
        -- A later generated member can take this open batch. In that case the
        -- held decision remains durable in the same receipt's V4 schedule
        -- manifest, even though taking the batch removed its live item row.
        AND NOT EXISTS(SELECT 1 FROM matches taken
          JOIN native_outbox o ON o.id IS json_extract(taken.scheduled_json,'$.outbox.id')
          WHERE taken.generated_index>m.generated_index
            AND taken.function_id IS m.function_id
            AND taken.disposition_kind IN ('batch_scheduled','batch_started_and_held')
            AND taken.scheduled_batch_id IS m.held_batch_id
            AND json_extract(o.payload,'$.v') IS 4
            AND json_extract(o.payload,'$.schedule.batch.id') IS m.held_batch_id
            AND EXISTS(SELECT 1 FROM json_each(o.payload,'$.members') bm
              WHERE (
                (CAST(bm.key AS INTEGER)=0
                 AND json_extract(o.payload,'$.schedule.internal_event_id') IS g.internal_id
                 AND json_extract(o.payload,'$.schedule.event.id') IS g.external_id)
                OR EXISTS(SELECT 1 FROM json_each(o.payload,'$.schedule.batch.events') be
                  WHERE CAST(be.key AS INTEGER)+1=CAST(bm.key AS INTEGER)
                    AND json_extract(be.value,'$.internal_event_id') IS g.internal_id
                    AND json_extract(be.value,'$.event.id') IS g.external_id))
                AND json_type(bm.value,'$.event_json') IS 'text'
                AND json_extract(bm.value,'$.event_json') IS g.event_json
                AND json_type(bm.value,'$.provenance') IS 'object'
                AND (SELECT count(*) FROM json_each(bm.value,'$.provenance'))=11
                AND json_type(bm.value,'$.provenance.v') IS 'integer'
                AND json_extract(bm.value,'$.provenance.v') IS 2
                AND json_extract(bm.value,'$.provenance.parent_run_id') IS
                    (SELECT run_id FROM parent_identity)
                AND json_extract(bm.value,'$.provenance.parent_outbox_id') IS
                    (SELECT outbox_id FROM parent)
                AND json_extract(bm.value,'$.provenance.parent_source_sha256') IS
                    (SELECT source_sha256 FROM parent)
                AND json_extract(bm.value,'$.provenance.parent_schedule_sha256') IS
                    (SELECT schedule_sha256 FROM parent)
                AND json_extract(bm.value,'$.provenance.terminal_sha256') IS
                    (SELECT terminal_sha256 FROM parent)
                AND json_extract(bm.value,'$.provenance.status') IS
                    (SELECT status FROM parent)
                AND json_type(bm.value,'$.provenance.generated_index') IS 'integer'
                AND json_extract(bm.value,'$.provenance.generated_index') IS m.generated_index
                AND json_extract(bm.value,'$.provenance.event_rowid') IS g.rowid
                AND json_extract(bm.value,'$.provenance.external_event_id') IS g.external_id
                AND json_extract(bm.value,'$.provenance.internal_event_id') IS g.internal_id)))
 THEN RAISE(ABORT,'invalid compact terminal evidence decisions') END;
END;
