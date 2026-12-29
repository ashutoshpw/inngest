-- Inactive V2 terminal evidence sidecar. The V1 match_evidence bytes and
-- native_terminal_seal trigger remain untouched. This phase accepts only an
-- empty decision list; any future V2 matcher needs a separate disposition seal.
CREATE TABLE native_terminal_evidence_v2 (
 run_id BLOB PRIMARY KEY NOT NULL
   CHECK(typeof(run_id)='blob' AND length(run_id)=16),
 evidence TEXT NOT NULL CHECK(typeof(evidence)='text' AND json_valid(evidence)
   AND length(CAST(evidence AS BLOB))<=4194304)
) WITHOUT ROWID;

-- The compact payload names fanout IDs once. This view gives SQL an ordered
-- index/ID manifest without materializing generated event JSON.
CREATE VIEW native_terminal_v2_expected_generated AS
SELECT d.run_id, CAST(g.key AS INTEGER) generated_index,
 json_extract(g.value,'$.external_id') external_id,
 json_extract(g.value,'$.internal_id') internal_id
FROM native_finalizations d,
 json_each(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,
           '$.compact_projection.lifecycle') g
WHERE json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.v')=2
UNION ALL
SELECT d.run_id,
 json_array_length(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,
                   '$.compact_projection.lifecycle') + CAST(g.key AS INTEGER),
 json_extract(g.value,'$.external_id'),
 json_extract(g.value,'$.internal_id')
FROM native_finalizations d,
 json_each(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,
           '$.compact_projection.deferred_events') g
WHERE json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.v')=2;

-- This diagnostic view is also used by transaction-bound storage validation.
-- SHA-256 commitments are intentionally not treated as SQL proof: the Rust
-- replay reader must reopen the validated compact payload and recompute each
-- event commitment against the current physical row before using it. In
-- particular, SQL binds the evidence's byte ID to the row but does not parse
-- the payload's canonical ULID string into that ID. Rust must expand each
-- payload event through TerminalPayloadView::generated_at and compare both
-- payload IDs, row bytes, and the per-index commitment before any authority
-- effect. This sidecar is not itself an authorization to schedule.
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
   OR NOT json_valid(e.evidence)
   OR length(CAST(e.evidence AS BLOB))>4194304
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END) IS NOT 'object'
   OR json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.v') IS NOT 2
   OR json_type(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.matches') IS NOT 'array'
   OR json_array_length(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.matches')<>0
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
        AND o.payload IS json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.source.source_payload')
        AND o.prepared_sha256 IS json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.source.schedule_sha256'))
   OR NOT EXISTS(SELECT 1 FROM native_run_status n
      WHERE n.run_id IS d.run_id AND n.status IS lower(json_extract(CASE WHEN json_valid(d.payload) THEN d.payload ELSE '{}' END,'$.status'))
        AND n.function_id IS json_extract(CASE WHEN json_valid(e.evidence) THEN e.evidence ELSE '{}' END,'$.parent_run.function_id'))
   OR (SELECT count(*) FROM native_terminal_links l WHERE l.receipt_run_id=d.run_id)<>
      5 + (SELECT count(*) FROM native_terminal_v2_expected_generated g WHERE g.run_id=d.run_id)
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
 );

-- Insertion and anchor sealing are one SQLite statement/transaction. The
-- V1 trigger remains the only writer of match_evidence; V2 requires that field
-- to stay NULL and only accepts a v=2 payload with matches=[].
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
   OR json_extract(NEW.evidence,'$.v') IS NOT 2
   OR (SELECT count(*) FROM json_each(NEW.evidence))<>7
   OR EXISTS(SELECT 1 FROM json_each(NEW.evidence)
      WHERE key NOT IN ('v','terminal_sha256','parent_run','parent_event','finish','generated_events','matches'))
   OR json_type(NEW.evidence,'$.terminal_sha256') IS NOT 'text'
   OR length(CAST(NEW.evidence AS BLOB))>4194304
   OR length(json_extract(NEW.evidence,'$.terminal_sha256'))<>64
   OR json_extract(NEW.evidence,'$.terminal_sha256') GLOB '*[^0-9a-f]*'
   OR json_type(NEW.evidence,'$.matches') IS NOT 'array'
   OR json_array_length(NEW.evidence,'$.matches')<>0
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
END;

CREATE TRIGGER native_terminal_evidence_v2_anchor
AFTER INSERT ON native_terminal_evidence_v2
BEGIN
 UPDATE native_terminal_anchors SET sealed=1 WHERE run_id=NEW.run_id;
END;

CREATE TRIGGER native_terminal_evidence_v2_update
BEFORE UPDATE ON native_terminal_evidence_v2
BEGIN SELECT RAISE(ABORT,'compact terminal evidence is immutable'); END;
CREATE TRIGGER native_terminal_evidence_v2_delete
BEFORE DELETE ON native_terminal_evidence_v2
BEGIN SELECT RAISE(ABORT,'compact terminal evidence is retained'); END;

-- Forward replacement only: the V1 seal trigger remains unchanged. Its
-- match_evidence write and the V2 sidecar insert are mutually exclusive.
DROP TRIGGER native_terminal_anchor_update;
CREATE TRIGGER native_terminal_anchor_update BEFORE UPDATE ON native_terminal_anchors
WHEN NEW.run_id IS NOT OLD.run_id OR NEW.receipt_rowid IS NOT OLD.receipt_rowid
 OR NEW.legacy_unknown IS NOT OLD.legacy_unknown OR OLD.sealed<>0 OR NEW.sealed<>1
 OR OLD.legacy_unknown<>0 OR NOT EXISTS(SELECT 1 FROM native_finalizations f
    WHERE f.run_id=OLD.run_id AND f.rowid=OLD.receipt_rowid
      AND (f.match_evidence IS NOT NULL OR EXISTS(
        SELECT 1 FROM native_terminal_evidence_v2 e WHERE e.run_id=f.run_id)))
BEGIN SELECT RAISE(ABORT,'terminal physical anchor is immutable'); END;

DROP TRIGGER native_terminal_receipt_update;
CREATE TRIGGER native_terminal_receipt_update BEFORE UPDATE ON native_finalizations
WHEN NEW.rowid IS NOT OLD.rowid OR NEW.created_at IS NOT OLD.created_at
 OR ((NEW.payload IS NOT OLD.payload OR NEW.match_evidence IS NOT OLD.match_evidence)
     AND (OLD.match_evidence IS NOT NULL OR EXISTS(
       SELECT 1 FROM native_terminal_evidence_v2 e WHERE e.run_id=OLD.run_id)))
 OR (NEW.reconciled_at IS NOT OLD.reconciled_at AND
   (OLD.reconciled_at IS NOT NULL OR typeof(NEW.reconciled_at)<>'text' OR length(NEW.reconciled_at)=0
     OR (OLD.match_evidence IS NULL AND NOT EXISTS(
       SELECT 1 FROM native_terminal_evidence_v2 e WHERE e.run_id=OLD.run_id))
     OR NOT EXISTS(SELECT 1 FROM native_terminal_anchors WHERE run_id=OLD.run_id AND sealed=1 AND legacy_unknown=0)))
BEGIN SELECT RAISE(ABORT,'terminal receipt identity and reconciliation are immutable'); END;
