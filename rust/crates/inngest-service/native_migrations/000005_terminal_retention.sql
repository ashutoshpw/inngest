-- Locator indexes only: native_finalizations remains the sole receipt.
-- Legacy dependencies are unknown, never an empty set. No GC or native authority.
CREATE TABLE native_terminal_anchors (
 run_id BLOB PRIMARY KEY NOT NULL,
 receipt_rowid INTEGER NOT NULL UNIQUE,
 legacy_unknown INTEGER NOT NULL CHECK (legacy_unknown IN (0,1)),
 sealed INTEGER NOT NULL DEFAULT 0 CHECK (sealed IN (0,1))
) WITHOUT ROWID;
INSERT INTO native_terminal_anchors(run_id,receipt_rowid,legacy_unknown)
 SELECT run_id,rowid,1 FROM native_finalizations;
CREATE INDEX native_terminal_unresolved ON native_terminal_anchors(run_id)
 WHERE legacy_unknown = 1 OR sealed = 0;
CREATE TABLE native_terminal_links (
 receipt_run_id BLOB NOT NULL CHECK(typeof(receipt_run_id)='blob' AND length(receipt_run_id)=16),
 kind TEXT NOT NULL CHECK(kind IN ('source','status','run','event','finish')),
 role TEXT NOT NULL CHECK(length(role)>0),
 target_rowid INTEGER,
 target_id BLOB,
 PRIMARY KEY(receipt_run_id,kind,role),
 CHECK ((kind='source' AND typeof(target_rowid)='integer' AND target_rowid>0 AND target_id IS NULL)
 OR (kind='status' AND target_rowid IS NULL AND typeof(target_id)='blob' AND length(target_id)=16)
 OR (kind IN ('run','event','finish') AND typeof(target_rowid)='integer'
     AND typeof(target_id)='blob' AND length(target_id)=16))
) WITHOUT ROWID;
CREATE UNIQUE INDEX native_terminal_link_rows ON native_terminal_links(receipt_run_id,kind,target_rowid) WHERE target_rowid IS NOT NULL;
CREATE INDEX native_terminal_target_rows ON native_terminal_links(kind,target_rowid);
CREATE INDEX native_terminal_target_ids ON native_terminal_links(kind,target_id);
CREATE TABLE native_terminal_skipped (
 receipt_run_id BLOB NOT NULL, role TEXT NOT NULL, run_rowid INTEGER NOT NULL,
 PRIMARY KEY(receipt_run_id,role), UNIQUE(receipt_run_id,run_rowid)
) WITHOUT ROWID;
-- Physical inventory is maintained for five dependency tables, including rows
-- with no known terminal association. This closes opaque legacy REPLACE victims.
CREATE TABLE native_terminal_inventory (
 kind TEXT NOT NULL CHECK(kind IN ('source','status','run','event','finish')),
 target_rowid INTEGER NOT NULL CHECK(typeof(target_rowid)='integer'),
 PRIMARY KEY(kind,target_rowid)
) WITHOUT ROWID;

INSERT INTO native_terminal_inventory SELECT 'source',rowid FROM native_outbox;

INSERT INTO native_terminal_inventory SELECT 'status',rowid FROM native_run_status;

INSERT INTO native_terminal_inventory SELECT 'run',rowid FROM function_runs;

INSERT INTO native_terminal_inventory SELECT 'event',rowid FROM events;

INSERT INTO native_terminal_inventory SELECT 'finish',rowid FROM function_finishes;

CREATE VIEW native_terminal_physical_rows AS SELECT 'source' kind,rowid target_rowid FROM native_outbox UNION ALL SELECT 'status' kind,rowid target_rowid FROM native_run_status UNION ALL SELECT 'run' kind,rowid target_rowid FROM function_runs UNION ALL SELECT 'event' kind,rowid target_rowid FROM events UNION ALL SELECT 'finish' kind,rowid target_rowid FROM function_finishes;

CREATE TRIGGER native_terminal_inventory_insert BEFORE INSERT ON native_terminal_inventory
WHEN EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind=NEW.kind AND target_rowid=NEW.target_rowid)
 OR NOT EXISTS(SELECT 1 FROM native_terminal_physical_rows WHERE kind=NEW.kind AND target_rowid=NEW.target_rowid)
BEGIN SELECT RAISE(ABORT,'invalid terminal physical inventory insertion'); END;
CREATE TRIGGER native_terminal_inventory_delete BEFORE DELETE ON native_terminal_inventory
WHEN EXISTS(SELECT 1 FROM native_terminal_physical_rows WHERE kind=OLD.kind AND target_rowid=OLD.target_rowid)
BEGIN SELECT RAISE(ABORT,'terminal physical inventory cannot hide an existing row'); END;
CREATE TRIGGER native_terminal_inventory_update BEFORE UPDATE ON native_terminal_inventory
BEGIN SELECT RAISE(ABORT,'terminal physical inventory is immutable'); END;
CREATE TRIGGER native_terminal_anchor_insert BEFORE INSERT ON native_terminal_anchors
WHEN NEW.legacy_unknown<>0 OR NEW.sealed<>0
 OR NOT EXISTS(SELECT 1 FROM native_finalizations WHERE run_id IS NEW.run_id AND rowid=NEW.receipt_rowid)
 OR EXISTS(SELECT 1 FROM native_terminal_anchors WHERE run_id IS NEW.run_id OR receipt_rowid=NEW.receipt_rowid)
BEGIN SELECT RAISE(ABORT,'invalid terminal physical anchor'); END;
CREATE TRIGGER native_terminal_anchor_delete BEFORE DELETE ON native_terminal_anchors
BEGIN SELECT RAISE(ABORT,'terminal physical anchor must be retained'); END;
CREATE TRIGGER native_terminal_anchor_update BEFORE UPDATE ON native_terminal_anchors
WHEN NEW.run_id IS NOT OLD.run_id OR NEW.receipt_rowid IS NOT OLD.receipt_rowid
 OR NEW.legacy_unknown IS NOT OLD.legacy_unknown OR OLD.sealed<>0 OR NEW.sealed<>1
 OR OLD.legacy_unknown<>0 OR NOT EXISTS(SELECT 1 FROM native_finalizations WHERE run_id=OLD.run_id AND match_evidence IS NOT NULL)
BEGIN SELECT RAISE(ABORT,'terminal physical anchor is immutable'); END;
CREATE TRIGGER native_terminal_receipt_insert BEFORE INSERT ON native_finalizations
WHEN EXISTS(SELECT 1 FROM native_finalizations WHERE run_id IS NEW.run_id)
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_finalizations WHERE run_id IS NEW.run_id
   AND payload IS NEW.payload AND (NEW.match_evidence IS NULL OR match_evidence IS NEW.match_evidence)
   AND (NEW.reconciled_at IS NULL OR reconciled_at IS NEW.reconciled_at))
 THEN RAISE(IGNORE) ELSE RAISE(ABORT,'conflicting terminal receipt') END;
END;
CREATE TRIGGER native_terminal_receipt_anchor AFTER INSERT ON native_finalizations
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM function_finishes WHERE run_id IS NEW.run_id) THEN RAISE(ABORT,'terminal receipt cannot adopt a foreign finish') END;
 SELECT CASE WHEN NEW.match_evidence IS NOT NULL OR NEW.reconciled_at IS NOT NULL
   OR typeof(NEW.run_id)<>'blob' OR length(NEW.run_id)<>16
   OR EXISTS(SELECT 1 FROM native_terminal_anchors a WHERE a.run_id=NEW.run_id OR NOT EXISTS(
      SELECT 1 FROM native_finalizations r WHERE r.run_id IS a.run_id AND r.rowid=a.receipt_rowid))
 THEN RAISE(ABORT,'terminal receipt physical identity must be retained') END;
 INSERT INTO native_terminal_anchors(run_id,receipt_rowid,legacy_unknown) VALUES(NEW.run_id,NEW.rowid,0);
END;
CREATE TRIGGER native_terminal_receipt_delete BEFORE DELETE ON native_finalizations
BEGIN SELECT RAISE(ABORT,'terminal receipt must be retained'); END;
CREATE TRIGGER native_terminal_receipt_update BEFORE UPDATE ON native_finalizations
WHEN NEW.rowid IS NOT OLD.rowid OR NEW.created_at IS NOT OLD.created_at
 OR (NEW.reconciled_at IS NOT OLD.reconciled_at AND
   (OLD.reconciled_at IS NOT NULL OR typeof(NEW.reconciled_at)<>'text' OR length(NEW.reconciled_at)=0
     OR OLD.match_evidence IS NULL OR NOT EXISTS(SELECT 1 FROM native_terminal_anchors WHERE run_id=OLD.run_id AND sealed=1 AND legacy_unknown=0)))
BEGIN SELECT RAISE(ABORT,'terminal receipt identity and reconciliation are immutable'); END;

CREATE VIEW native_terminal_documents AS
SELECT r.run_id, CASE WHEN json_valid(r.payload) THEN r.payload ELSE '{}' END payload,
 CASE WHEN json_valid(r.match_evidence) THEN r.match_evidence ELSE '{}' END evidence
FROM native_finalizations r;
CREATE VIEW native_terminal_matches AS
SELECT d.run_id, m.key ordinal, m.value item,
 'child:'||json_extract(m.value,'$.generated_index')||':'||json_extract(m.value,'$.function_id') role
FROM native_terminal_documents d, json_each(d.evidence,'$.matches') m;
CREATE VIEW native_terminal_snapshots AS
SELECT run_id,'run' kind,'parent' role,json_extract(evidence,'$.parent_run') snapshot FROM native_terminal_documents
UNION ALL SELECT run_id,'event','parent',json_extract(evidence,'$.parent_event') FROM native_terminal_documents
UNION ALL SELECT run_id,'finish','finish',json_extract(evidence,'$.finish') FROM native_terminal_documents
UNION ALL SELECT d.run_id,'event','generated:'||json_extract(g.value,'$.generated_index'),g.value
 FROM native_terminal_documents d,json_each(d.evidence,'$.generated_events') g
UNION ALL SELECT run_id,'run',role,json_extract(item,'$.disposition.run_association')
 FROM native_terminal_matches WHERE json_extract(item,'$.disposition.kind')='scheduled';
CREATE VIEW native_terminal_expected_links AS
SELECT run_id receipt_run_id,'source' kind,'parent' role,json_extract(payload,'$.source.authority.outbox_id') target_rowid,NULL target_json FROM native_terminal_documents
UNION ALL SELECT run_id,'status','parent',NULL,json_extract(payload,'$.source.run_id') FROM native_terminal_documents
UNION ALL SELECT run_id,kind,role,json_extract(snapshot,'$.rowid'),
 CASE kind WHEN 'event' THEN json_extract(snapshot,'$.internal_id') ELSE json_extract(snapshot,'$.run_id') END FROM native_terminal_snapshots
UNION ALL SELECT run_id,'source',role,json_extract(item,'$.disposition.outbox.id'),NULL FROM native_terminal_matches WHERE json_extract(item,'$.disposition.kind')='scheduled'
UNION ALL SELECT run_id,'status',role,NULL,json_extract(item,'$.disposition.run_association.run_id') FROM native_terminal_matches WHERE json_extract(item,'$.disposition.kind')='scheduled';

CREATE VIEW native_terminal_invalid_snapshots AS SELECT s.run_id,s.kind,s.role FROM native_terminal_snapshots s WHERE s.kind='run' AND NOT EXISTS(SELECT 1 FROM function_runs t WHERE t.rowid=json_extract(s.snapshot,'$.rowid') AND (((typeof(t.run_id)='blob' AND length(t.run_id)=16 AND json_type(s.snapshot,'$.run_id')='array' AND json_extract(s.snapshot,'$.run_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.run_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.run_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.run_id)<>'blob' AND json_type(s.snapshot,'$.run_id')=CASE typeof(t.run_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.run_id') IS t.run_id))) AND (((typeof(t.run_started_at)='blob' AND length(t.run_started_at)=16 AND json_type(s.snapshot,'$.run_started_at')='array' AND json_extract(s.snapshot,'$.run_started_at')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.run_started_at),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.run_started_at),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.run_started_at)<>'blob' AND json_type(s.snapshot,'$.run_started_at')=CASE typeof(t.run_started_at) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.run_started_at') IS t.run_started_at))) AND (((typeof(t.function_id)='blob' AND length(t.function_id)=16 AND json_type(s.snapshot,'$.function_id')='array' AND json_extract(s.snapshot,'$.function_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.function_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.function_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.function_id)<>'blob' AND json_type(s.snapshot,'$.function_id')=CASE typeof(t.function_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.function_id') IS t.function_id))) AND (((typeof(t.function_version)='blob' AND length(t.function_version)=16 AND json_type(s.snapshot,'$.function_version')='array' AND json_extract(s.snapshot,'$.function_version')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.function_version),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.function_version),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.function_version)<>'blob' AND json_type(s.snapshot,'$.function_version')=CASE typeof(t.function_version) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.function_version') IS t.function_version))) AND (((typeof(t.trigger_type)='blob' AND length(t.trigger_type)=16 AND json_type(s.snapshot,'$.trigger_type')='array' AND json_extract(s.snapshot,'$.trigger_type')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.trigger_type),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.trigger_type),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.trigger_type)<>'blob' AND json_type(s.snapshot,'$.trigger_type')=CASE typeof(t.trigger_type) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.trigger_type') IS t.trigger_type))) AND (((typeof(t.event_id)='blob' AND length(t.event_id)=16 AND json_type(s.snapshot,'$.event_id')='array' AND json_extract(s.snapshot,'$.event_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.event_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.event_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.event_id)<>'blob' AND json_type(s.snapshot,'$.event_id')=CASE typeof(t.event_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.event_id') IS t.event_id))) AND (((typeof(t.batch_id)='blob' AND length(t.batch_id)=16 AND json_type(s.snapshot,'$.batch_id')='array' AND json_extract(s.snapshot,'$.batch_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.batch_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.batch_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.batch_id)<>'blob' AND json_type(s.snapshot,'$.batch_id')=CASE typeof(t.batch_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.batch_id') IS t.batch_id))) AND (((typeof(t.original_run_id)='blob' AND length(t.original_run_id)=16 AND json_type(s.snapshot,'$.original_run_id')='array' AND json_extract(s.snapshot,'$.original_run_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.original_run_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.original_run_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.original_run_id)<>'blob' AND json_type(s.snapshot,'$.original_run_id')=CASE typeof(t.original_run_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.original_run_id') IS t.original_run_id))) AND (((typeof(t.cron)='blob' AND length(t.cron)=16 AND json_type(s.snapshot,'$.cron')='array' AND json_extract(s.snapshot,'$.cron')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.cron),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.cron),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.cron)<>'blob' AND json_type(s.snapshot,'$.cron')=CASE typeof(t.cron) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.cron') IS t.cron))) AND (((typeof(t.workspace_id)='blob' AND length(t.workspace_id)=16 AND json_type(s.snapshot,'$.workspace_id')='array' AND json_extract(s.snapshot,'$.workspace_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.workspace_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.workspace_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.workspace_id)<>'blob' AND json_type(s.snapshot,'$.workspace_id')=CASE typeof(t.workspace_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.workspace_id') IS t.workspace_id))) AND (json_type(s.snapshot,'$.original_row_json')='text') AND (json_valid(json_extract(s.snapshot,'$.original_row_json'))) AND (json_array_length(json_extract(s.snapshot,'$.original_row_json'))=10) AND (json(json_extract(s.snapshot,'$.original_row_json'))=json_extract(s.snapshot,'$.original_row_json')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[0]') IS json_type(s.snapshot,'$.run_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[0]') IS json_extract(s.snapshot,'$.run_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[1]') IS json_type(s.snapshot,'$.run_started_at') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[1]') IS json_extract(s.snapshot,'$.run_started_at')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[2]') IS json_type(s.snapshot,'$.function_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[2]') IS json_extract(s.snapshot,'$.function_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[3]') IS json_type(s.snapshot,'$.function_version') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[3]') IS json_extract(s.snapshot,'$.function_version')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[4]') IS json_type(s.snapshot,'$.trigger_type') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[4]') IS json_extract(s.snapshot,'$.trigger_type')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[5]') IS json_type(s.snapshot,'$.event_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[5]') IS json_extract(s.snapshot,'$.event_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[6]') IS json_type(s.snapshot,'$.batch_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[6]') IS json_extract(s.snapshot,'$.batch_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[7]') IS json_type(s.snapshot,'$.original_run_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[7]') IS json_extract(s.snapshot,'$.original_run_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[8]') IS json_type(s.snapshot,'$.cron') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[8]') IS json_extract(s.snapshot,'$.cron')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[9]') IS json_type(s.snapshot,'$.workspace_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[9]') IS json_extract(s.snapshot,'$.workspace_id'))) UNION ALL SELECT s.run_id,s.kind,s.role FROM native_terminal_snapshots s WHERE s.kind='event' AND NOT EXISTS(SELECT 1 FROM events t WHERE t.rowid=json_extract(s.snapshot,'$.rowid') AND (((typeof(t.internal_id)='blob' AND length(t.internal_id)=16 AND json_type(s.snapshot,'$.internal_id')='array' AND json_extract(s.snapshot,'$.internal_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.internal_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.internal_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.internal_id)<>'blob' AND json_type(s.snapshot,'$.internal_id')=CASE typeof(t.internal_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.internal_id') IS t.internal_id))) AND (((typeof(t.account_id)='blob' AND length(t.account_id)=16 AND json_type(s.snapshot,'$.account_id')='array' AND json_extract(s.snapshot,'$.account_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.account_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.account_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.account_id)<>'blob' AND json_type(s.snapshot,'$.account_id')=CASE typeof(t.account_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.account_id') IS t.account_id))) AND (((typeof(t.workspace_id)='blob' AND length(t.workspace_id)=16 AND json_type(s.snapshot,'$.workspace_id')='array' AND json_extract(s.snapshot,'$.workspace_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.workspace_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.workspace_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.workspace_id)<>'blob' AND json_type(s.snapshot,'$.workspace_id')=CASE typeof(t.workspace_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.workspace_id') IS t.workspace_id))) AND (((typeof(t.source)='blob' AND length(t.source)=16 AND json_type(s.snapshot,'$.source')='array' AND json_extract(s.snapshot,'$.source')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.source),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.source),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.source)<>'blob' AND json_type(s.snapshot,'$.source')=CASE typeof(t.source) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.source') IS t.source))) AND (((typeof(t.source_id)='blob' AND length(t.source_id)=16 AND json_type(s.snapshot,'$.source_id')='array' AND json_extract(s.snapshot,'$.source_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.source_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.source_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.source_id)<>'blob' AND json_type(s.snapshot,'$.source_id')=CASE typeof(t.source_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.source_id') IS t.source_id))) AND (((typeof(t.received_at)='blob' AND length(t.received_at)=16 AND json_type(s.snapshot,'$.received_at')='array' AND json_extract(s.snapshot,'$.received_at')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.received_at),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.received_at),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.received_at)<>'blob' AND json_type(s.snapshot,'$.received_at')=CASE typeof(t.received_at) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.received_at') IS t.received_at))) AND (((typeof(t.event_id)='blob' AND length(t.event_id)=16 AND json_type(s.snapshot,'$.event_id')='array' AND json_extract(s.snapshot,'$.event_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.event_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.event_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.event_id)<>'blob' AND json_type(s.snapshot,'$.event_id')=CASE typeof(t.event_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.event_id') IS t.event_id))) AND (((typeof(t.event_name)='blob' AND length(t.event_name)=16 AND json_type(s.snapshot,'$.event_name')='array' AND json_extract(s.snapshot,'$.event_name')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.event_name),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.event_name),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.event_name)<>'blob' AND json_type(s.snapshot,'$.event_name')=CASE typeof(t.event_name) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.event_name') IS t.event_name))) AND (((typeof(t.event_data)='blob' AND length(t.event_data)=16 AND json_type(s.snapshot,'$.event_data')='array' AND json_extract(s.snapshot,'$.event_data')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.event_data),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.event_data),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.event_data)<>'blob' AND json_type(s.snapshot,'$.event_data')=CASE typeof(t.event_data) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.event_data') IS t.event_data))) AND (((typeof(t.event_user)='blob' AND length(t.event_user)=16 AND json_type(s.snapshot,'$.event_user')='array' AND json_extract(s.snapshot,'$.event_user')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.event_user),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.event_user),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.event_user)<>'blob' AND json_type(s.snapshot,'$.event_user')=CASE typeof(t.event_user) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.event_user') IS t.event_user))) AND (((typeof(t.event_v)='blob' AND length(t.event_v)=16 AND json_type(s.snapshot,'$.event_v')='array' AND json_extract(s.snapshot,'$.event_v')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.event_v),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.event_v),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.event_v)<>'blob' AND json_type(s.snapshot,'$.event_v')=CASE typeof(t.event_v) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.event_v') IS t.event_v))) AND (((typeof(t.event_ts)='blob' AND length(t.event_ts)=16 AND json_type(s.snapshot,'$.event_ts')='array' AND json_extract(s.snapshot,'$.event_ts')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.event_ts),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.event_ts),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.event_ts)<>'blob' AND json_type(s.snapshot,'$.event_ts')=CASE typeof(t.event_ts) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.event_ts') IS t.event_ts))) AND (json_type(s.snapshot,'$.original_row_json')='text') AND (json_valid(json_extract(s.snapshot,'$.original_row_json'))) AND (json_array_length(json_extract(s.snapshot,'$.original_row_json'))=12) AND (json(json_extract(s.snapshot,'$.original_row_json'))=json_extract(s.snapshot,'$.original_row_json')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[0]') IS json_type(s.snapshot,'$.internal_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[0]') IS json_extract(s.snapshot,'$.internal_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[1]') IS json_type(s.snapshot,'$.account_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[1]') IS json_extract(s.snapshot,'$.account_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[2]') IS json_type(s.snapshot,'$.workspace_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[2]') IS json_extract(s.snapshot,'$.workspace_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[3]') IS json_type(s.snapshot,'$.source') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[3]') IS json_extract(s.snapshot,'$.source')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[4]') IS json_type(s.snapshot,'$.source_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[4]') IS json_extract(s.snapshot,'$.source_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[5]') IS json_type(s.snapshot,'$.received_at') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[5]') IS json_extract(s.snapshot,'$.received_at')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[6]') IS json_type(s.snapshot,'$.event_id') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[6]') IS json_extract(s.snapshot,'$.event_id')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[7]') IS json_type(s.snapshot,'$.event_name') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[7]') IS json_extract(s.snapshot,'$.event_name')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[8]') IS json_type(s.snapshot,'$.event_data') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[8]') IS json_extract(s.snapshot,'$.event_data')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[9]') IS json_type(s.snapshot,'$.event_user') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[9]') IS json_extract(s.snapshot,'$.event_user')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[10]') IS json_type(s.snapshot,'$.event_v') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[10]') IS json_extract(s.snapshot,'$.event_v')) AND (json_type(json_extract(s.snapshot,'$.original_row_json'),'$[11]') IS json_type(s.snapshot,'$.event_ts') AND json_extract(json_extract(s.snapshot,'$.original_row_json'),'$[11]') IS json_extract(s.snapshot,'$.event_ts'))) UNION ALL SELECT s.run_id,s.kind,s.role FROM native_terminal_snapshots s WHERE s.kind='finish' AND NOT EXISTS(SELECT 1 FROM function_finishes t WHERE t.rowid=json_extract(s.snapshot,'$.rowid') AND (((typeof(t.run_id)='blob' AND length(t.run_id)=16 AND json_type(s.snapshot,'$.run_id')='array' AND json_extract(s.snapshot,'$.run_id')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.run_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.run_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.run_id)<>'blob' AND json_type(s.snapshot,'$.run_id')=CASE typeof(t.run_id) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.run_id') IS t.run_id))) AND (((typeof(t.status)='blob' AND length(t.status)=16 AND json_type(s.snapshot,'$.status')='array' AND json_extract(s.snapshot,'$.status')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.status),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.status),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.status)<>'blob' AND json_type(s.snapshot,'$.status')=CASE typeof(t.status) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.status') IS t.status))) AND (((typeof(t.output)='blob' AND length(t.output)=16 AND json_type(s.snapshot,'$.output')='array' AND json_extract(s.snapshot,'$.output')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.output),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.output),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.output)<>'blob' AND json_type(s.snapshot,'$.output')=CASE typeof(t.output) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.output') IS t.output))) AND (((typeof(t.completed_step_count)='blob' AND length(t.completed_step_count)=16 AND json_type(s.snapshot,'$.completed_step_count')='array' AND json_extract(s.snapshot,'$.completed_step_count')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.completed_step_count),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.completed_step_count),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.completed_step_count)<>'blob' AND json_type(s.snapshot,'$.completed_step_count')=CASE typeof(t.completed_step_count) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.completed_step_count') IS t.completed_step_count))) AND (((typeof(t.created_at)='blob' AND length(t.created_at)=16 AND json_type(s.snapshot,'$.created_at')='array' AND json_extract(s.snapshot,'$.created_at')=(SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(t.created_at),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(t.created_at),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))) OR (typeof(t.created_at)<>'blob' AND json_type(s.snapshot,'$.created_at')=CASE typeof(t.created_at) WHEN 'text' THEN 'text' WHEN 'integer' THEN 'integer' WHEN 'null' THEN 'null' ELSE 'unsupported' END AND json_extract(s.snapshot,'$.created_at') IS t.created_at))));

CREATE TRIGGER native_terminal_link_insert BEFORE INSERT ON native_terminal_links
WHEN NOT EXISTS(SELECT 1 FROM native_terminal_anchors WHERE run_id=NEW.receipt_run_id AND legacy_unknown=0 AND sealed=0)
 OR EXISTS(SELECT 1 FROM native_terminal_links WHERE receipt_run_id=NEW.receipt_run_id AND kind=NEW.kind AND (role=NEW.role OR target_rowid=NEW.target_rowid))
 OR NOT ((NEW.kind='source' AND typeof(NEW.target_rowid)='integer' AND NEW.target_rowid>0 AND NEW.target_id IS NULL) OR (NEW.kind='status' AND NEW.target_rowid IS NULL AND typeof(NEW.target_id)='blob' AND length(NEW.target_id)=16) OR (NEW.kind IN ('run','event','finish') AND typeof(NEW.target_rowid)='integer' AND typeof(NEW.target_id)='blob' AND length(NEW.target_id)=16))
BEGIN SELECT RAISE(ABORT,'invalid terminal retention association'); END;
CREATE TRIGGER native_terminal_link_update BEFORE UPDATE ON native_terminal_links
BEGIN SELECT RAISE(ABORT,'terminal retention associations are immutable'); END;
CREATE TRIGGER native_terminal_link_delete BEFORE DELETE ON native_terminal_links
BEGIN SELECT RAISE(ABORT,'terminal retention associations must be retained'); END;

CREATE VIEW native_terminal_invalid_associations AS SELECT d.run_id FROM native_terminal_documents d WHERE EXISTS(SELECT 1 FROM native_terminal_expected_links e WHERE e.receipt_run_id=d.run_id AND NOT EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.receipt_run_id=e.receipt_run_id AND l.kind=e.kind AND l.role=e.role AND l.target_rowid IS e.target_rowid AND (CASE WHEN l.target_id IS NULL THEN NULL ELSE (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) END) IS e.target_json)) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.receipt_run_id=d.run_id AND NOT EXISTS(SELECT 1 FROM native_terminal_expected_links e WHERE e.receipt_run_id=l.receipt_run_id AND e.kind=l.kind AND e.role=l.role AND e.target_rowid IS l.target_rowid AND e.target_json IS (CASE WHEN l.target_id IS NULL THEN NULL ELSE (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) END)));

CREATE TRIGGER native_terminal_seal AFTER UPDATE OF match_evidence ON native_finalizations
WHEN OLD.match_evidence IS NULL AND NEW.match_evidence IS NOT NULL
BEGIN
 SELECT CASE WHEN NOT json_valid(NEW.payload) OR NOT json_valid(NEW.match_evidence) THEN RAISE(ABORT,'incomplete or mismatched terminal retention seal') END;
 SELECT CASE WHEN (NOT json_valid(NEW.payload))
 OR (NOT json_valid(NEW.match_evidence))
 OR (json_extract(NEW.payload,'$.v') IS NOT 1)
 OR (json_extract(NEW.match_evidence,'$.v') IS NOT 1)
 OR (json_type(NEW.match_evidence,'$.terminal_sha256') IS NOT 'text')
 OR (length(json_extract(NEW.match_evidence,'$.terminal_sha256')) IS NOT 64)
 OR (json_extract(NEW.match_evidence,'$.terminal_sha256') GLOB '*[^0-9a-f]*')
 OR (json_type(NEW.match_evidence,'$.matches') IS NOT 'array')
 OR (json_type(NEW.match_evidence,'$.generated_events') IS NOT 'array')
 OR (json_type(NEW.payload,'$.generated_events') IS NOT 'array')
 OR (json_array_length(NEW.payload,'$.generated_events')<>json_array_length(NEW.match_evidence,'$.generated_events'))
 OR (NOT EXISTS(SELECT 1 FROM native_terminal_anchors WHERE run_id=NEW.run_id AND legacy_unknown=0 AND sealed=0))
 OR (EXISTS(SELECT 1 FROM native_terminal_invalid_snapshots WHERE run_id=NEW.run_id))
 OR (json_type(NEW.payload) IS NOT 'object')
 OR (json_type(NEW.match_evidence) IS NOT 'object')
 OR (json_type(NEW.payload,'$.metadata_identifier') IS NOT 'text')
 OR (length(json_extract(NEW.payload,'$.metadata_identifier'))=0)
 OR (json_type(NEW.payload,'$.finished_at_ms') IS NOT 'integer')
 OR (json_type(NEW.payload,'$.finished_at') IS NOT 'text')
 OR (json_type(NEW.payload,'$.finish_output') IS NOT 'text')
 OR (json_extract(NEW.payload,'$.status') NOT IN ('Completed','Failed'))
 OR (json_type(NEW.payload,'$.completed_step_count') IS NOT 'integer')
 OR (json_extract(NEW.payload,'$.completed_step_count') IS NOT 0)
 OR (json_type(NEW.payload,'$.output') IS NOT 'object')
 OR (json_extract(NEW.payload,'$.output.representation') NOT IN ('Absent','Empty','Object','RawJson','Text'))
 OR (json_type(NEW.payload,'$.output.representation') IS NOT 'text')
 OR ((json_type(NEW.payload,'$.error_json') IS NOT 'null' AND json_type(NEW.payload,'$.error_json') IS NOT 'text'))
 OR (json_extract(NEW.payload,'$.source.authority.kind') IS NOT 'schedule')
 OR (json_type(NEW.payload,'$.source.authority.outbox_id') IS NOT 'integer')
 OR (json_type(NEW.payload,'$.source.source_payload') IS NOT 'text')
 OR (json_type(NEW.payload,'$.source.source_sha256') IS NOT 'text')
 OR (length(json_extract(NEW.payload,'$.source.source_sha256')) IS NOT 64)
 OR (json_extract(NEW.payload,'$.source.source_sha256') GLOB '*[^0-9a-f]*')
 OR (json_type(NEW.payload,'$.source.schedule_sha256') IS NOT 'text')
 OR (length(json_extract(NEW.payload,'$.source.schedule_sha256')) IS NOT 64)
 OR (json_extract(NEW.payload,'$.source.schedule_sha256') GLOB '*[^0-9a-f]*')
 OR (json_array_length(NEW.payload,'$.generated_events')>2)
 OR (EXISTS(SELECT 1 FROM native_terminal_snapshots WHERE run_id=NEW.run_id AND json_type(snapshot,'$.rowid') IS NOT 'integer'))
 OR ((SELECT count(*) FROM json_each(NEW.payload))<>11)
 OR (EXISTS(SELECT 1 FROM json_each(NEW.payload) WHERE key NOT IN ('v','source','metadata_identifier','status','completed_step_count','finished_at_ms','finished_at','output','error_json','finish_output','generated_events') GROUP BY key UNION ALL SELECT 1 FROM json_each(NEW.payload) GROUP BY key HAVING count(*)>1))
 OR ((SELECT count(*) FROM json_each(NEW.match_evidence))<>7)
 OR (EXISTS(SELECT 1 FROM json_each(NEW.match_evidence) WHERE key NOT IN ('v','terminal_sha256','parent_run','parent_event','finish','generated_events','matches') GROUP BY key UNION ALL SELECT 1 FROM json_each(NEW.match_evidence) GROUP BY key HAVING count(*)>1))
 OR (EXISTS(SELECT 1 FROM json_each(NEW.payload,'$.generated_events') g WHERE json_type(g.value,'$.generated_index') IS NOT 'integer' OR json_extract(g.value,'$.generated_index') IS NOT g.key OR json_type(g.value,'$.external_id') IS NOT 'text' OR json_type(g.value,'$.internal_id') IS NOT 'text' OR json_type(g.value,'$.publication_json') IS NOT 'text' OR json_type(g.value,'$.delivery_event_json') IS NOT 'text' OR json_type(g.value,'$.sql_data_json') IS NOT 'text' OR json_type(g.value,'$.sql_user_json') IS NOT 'text' OR NOT json_valid(json_extract(g.value,'$.publication_json')) OR NOT json_valid(json_extract(g.value,'$.delivery_event_json'))))
 OR (EXISTS(SELECT 1 FROM native_terminal_links WHERE receipt_run_id=NEW.run_id AND NOT ((kind='source' AND typeof(target_rowid)='integer' AND target_rowid>0 AND target_id IS NULL) OR (kind='status' AND target_rowid IS NULL AND typeof(target_id)='blob' AND length(target_id)=16) OR (kind IN ('run','event','finish') AND typeof(target_rowid)='integer' AND typeof(target_id)='blob' AND length(target_id)=16))))
 OR (EXISTS(SELECT 1 FROM native_terminal_expected_links e WHERE e.receipt_run_id=NEW.run_id AND NOT EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.receipt_run_id=e.receipt_run_id AND l.kind=e.kind AND l.role=e.role AND l.target_rowid IS e.target_rowid AND (CASE WHEN l.target_id IS NULL THEN NULL ELSE (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) END) IS e.target_json)))
 OR (EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.receipt_run_id=NEW.run_id AND NOT EXISTS(SELECT 1 FROM native_terminal_expected_links e WHERE e.receipt_run_id=l.receipt_run_id AND e.kind=l.kind AND e.role=l.role AND e.target_rowid IS l.target_rowid AND e.target_json IS (CASE WHEN l.target_id IS NULL THEN NULL ELSE (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) END))))
 OR (json_extract(NEW.match_evidence,'$.parent_run.run_id') IS NOT json_extract(NEW.payload,'$.source.run_id'))
 OR (json_extract(NEW.match_evidence,'$.finish.run_id') IS NOT json_extract(NEW.payload,'$.source.run_id'))
 OR (json_extract(NEW.match_evidence,'$.parent_run.event_id') IS NOT json_extract(NEW.match_evidence,'$.parent_event.internal_id'))
 OR (json_extract(NEW.match_evidence,'$.finish.completed_step_count') IS NOT 0)
 OR (json_extract(NEW.match_evidence,'$.finish.status') IS NOT json_extract(NEW.payload,'$.status'))
 OR (json_extract(NEW.match_evidence,'$.finish.output') IS NOT json_extract(NEW.payload,'$.finish_output'))
 OR (json_extract(NEW.match_evidence,'$.finish.created_at') IS NOT json_extract(NEW.payload,'$.finished_at'))
 OR ((SELECT count(*) FROM function_finishes WHERE run_id=NEW.run_id)<>1)
 OR ((SELECT count(*) FROM function_runs WHERE run_id=NEW.run_id)<>1)
 OR (NOT EXISTS(SELECT 1 FROM native_outbox o WHERE o.id=json_extract(NEW.payload,'$.source.authority.outbox_id') AND o.payload IS json_extract(NEW.payload,'$.source.source_payload') AND o.prepared_sha256 IS json_extract(NEW.payload,'$.source.schedule_sha256')))
 OR (NOT EXISTS(SELECT 1 FROM native_run_status n JOIN function_runs f ON f.run_id=n.run_id WHERE n.run_id=NEW.run_id AND n.function_id IS f.function_id AND n.event_internal_id IS f.event_id AND n.status=lower(json_extract(NEW.payload,'$.status'))))
 OR (EXISTS(SELECT 1 FROM native_terminal_matches WHERE run_id=NEW.run_id GROUP BY json_extract(item,'$.generated_index'),json_extract(item,'$.function_id') HAVING count(*)<>1))
 OR (EXISTS(SELECT 1 FROM native_terminal_matches m WHERE m.run_id=NEW.run_id AND (json_type(item,'$.generated_index') IS NOT 'integer' OR json_extract(item,'$.generated_index')<0 OR json_extract(item,'$.generated_index')>=json_array_length(NEW.match_evidence,'$.generated_events') OR json_type(item,'$.function_id') IS NOT 'text' OR (json_type(item,'$.app_id') IS NOT 'text' AND json_type(item,'$.app_id') IS NOT 'null') OR (json_type(item,'$.function_version') IS NOT 'integer' AND json_type(item,'$.function_version') IS NOT 'null') OR json_type(item,'$.configuration_sha256') IS NOT 'text' OR length(json_extract(item,'$.configuration_sha256'))<>64 OR json_extract(item,'$.configuration_sha256') GLOB '*[^0-9a-f]*' OR json_type(item,'$.matching_trigger_indices') IS NOT 'array' OR json_extract(item,'$.disposition.kind') NOT IN ('skipped','deduplicated','scheduled') OR json_type(item,'$.disposition.kind') IS NOT 'text' OR EXISTS(SELECT 1 FROM json_each(item,'$.matching_trigger_indices') ti WHERE ti.type<>'integer' OR ti.value<0 OR (ti.key>0 AND ti.value<=json_extract(item,'$.matching_trigger_indices['||(ti.key-1)||']'))))))
 OR (EXISTS(SELECT 1 FROM native_terminal_matches m JOIN native_terminal_matches prior ON prior.run_id=m.run_id AND prior.ordinal=m.ordinal-1 WHERE m.run_id=NEW.run_id AND (json_extract(prior.item,'$.generated_index')>json_extract(m.item,'$.generated_index') OR (json_extract(prior.item,'$.generated_index')=json_extract(m.item,'$.generated_index') AND json_extract(prior.item,'$.function_id')>=json_extract(m.item,'$.function_id')))))
 OR (EXISTS(SELECT 1 FROM native_terminal_matches WHERE run_id=NEW.run_id AND json_extract(item,'$.disposition.kind')='skipped' AND (json_type(item,'$.disposition.reason') IS NOT 'text' OR length(json_extract(item,'$.disposition.reason'))=0)))
 OR (EXISTS(SELECT 1 FROM native_terminal_matches WHERE run_id=NEW.run_id AND json_extract(item,'$.disposition.kind') IN ('scheduled','deduplicated') AND (json_type(item,'$.disposition.reservation.created_at_ms') IS NOT 'integer' OR json_type(item,'$.disposition.reservation.expires_at_ms') IS NOT 'integer')))
 OR (EXISTS(SELECT 1 FROM native_terminal_matches WHERE run_id=NEW.run_id AND json_extract(item,'$.disposition.kind')='scheduled' AND NOT EXISTS(SELECT 1 FROM native_function_event_dedupe d WHERE d.account_id IS json_extract(item,'$.disposition.reservation.account_id') AND d.workspace_id IS json_extract(item,'$.disposition.reservation.workspace_id') AND d.function_id IS json_extract(item,'$.disposition.reservation.function_id') AND d.event_id IS json_extract(item,'$.disposition.reservation.event_id') AND (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) IS json_extract(item,'$.disposition.reservation.run_id') AND d.created_at_ms IS json_extract(item,'$.disposition.reservation.created_at_ms') AND d.expires_at_ms IS json_extract(item,'$.disposition.reservation.expires_at_ms'))))
 OR (EXISTS(SELECT 1 FROM native_terminal_matches WHERE run_id=NEW.run_id AND json_extract(item,'$.disposition.kind')='deduplicated' AND NOT EXISTS(SELECT 1 FROM native_function_event_dedupe d WHERE d.account_id IS json_extract(item,'$.disposition.reservation.account_id') AND d.workspace_id IS json_extract(item,'$.disposition.reservation.workspace_id') AND d.function_id IS json_extract(item,'$.disposition.reservation.function_id') AND d.event_id IS json_extract(item,'$.disposition.reservation.event_id') AND (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(d.run_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) IS json_extract(item,'$.disposition.reservation.run_id') AND d.created_at_ms IS json_extract(item,'$.disposition.reservation.created_at_ms') AND d.expires_at_ms IS json_extract(item,'$.disposition.reservation.expires_at_ms'))))
 OR (EXISTS(SELECT 1 FROM native_terminal_matches WHERE run_id=NEW.run_id AND json_extract(item,'$.disposition.kind')='scheduled' AND NOT EXISTS(SELECT 1 FROM native_outbox o,native_run_status n WHERE o.id=json_extract(item,'$.disposition.outbox.id') AND o.account_id IS json_extract(item,'$.disposition.outbox.account_id') AND o.workspace_id IS json_extract(item,'$.disposition.outbox.workspace_id') AND o.dedupe_key IS json_extract(item,'$.disposition.outbox.dedupe_key') AND o.kind IS json_extract(item,'$.disposition.outbox.kind') AND o.payload IS json_extract(item,'$.disposition.outbox.payload') AND o.kind='schedule_run' AND o.payload IS json_extract(item,'$.disposition.source_payload') AND n.function_id IS json_extract(item,'$.function_id') AND n.status='queued' AND (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(n.run_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(n.run_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) IS json_extract(item,'$.disposition.run_association.run_id') AND (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(n.event_internal_id),2*key+1,1))-1)*16+instr('0123456789ABCDEF',substr(hex(n.event_internal_id),2*key+2,1))-1) FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]')) IS json_extract(item,'$.disposition.internal_event_id') AND json_extract(item,'$.disposition.run_association.event_id') IS json_extract(item,'$.disposition.internal_event_id') AND json_extract(item,'$.disposition.internal_event_id') IS json_extract(NEW.match_evidence,'$.generated_events['||json_extract(item,'$.generated_index')||'].internal_id') AND json_extract(item,'$.disposition.reservation.run_id') IS json_extract(item,'$.disposition.run_association.run_id') AND json_extract(item,'$.disposition.reservation.function_id') IS json_extract(item,'$.function_id') AND json_extract(item,'$.disposition.run_association.function_id') IS json_extract(item,'$.function_id') AND json_extract(item,'$.disposition.run_association.function_version') IS json_extract(item,'$.function_version') AND (SELECT count(*) FROM function_runs f WHERE f.run_id=n.run_id)=1)))
 OR (EXISTS(SELECT 1 FROM json_each(NEW.match_evidence,'$.generated_events') g WHERE json_extract(g.value,'$.generated_index') IS NOT g.key OR json_extract(g.value,'$.publication_json') IS NOT json_extract(NEW.payload,'$.generated_events['||g.key||'].publication_json') OR json_extract(g.value,'$.delivery_event_json') IS NOT json_extract(NEW.payload,'$.generated_events['||g.key||'].delivery_event_json') OR json_extract(g.value,'$.event_data') IS NOT json_extract(NEW.payload,'$.generated_events['||g.key||'].sql_data_json') OR json_extract(g.value,'$.event_user') IS NOT json_extract(NEW.payload,'$.generated_events['||g.key||'].sql_user_json')))
 THEN RAISE(ABORT,'incomplete or mismatched terminal retention seal') END;
 UPDATE native_terminal_anchors SET sealed=1 WHERE run_id=NEW.run_id;
END;

CREATE TRIGGER native_terminal_skipped_update BEFORE UPDATE ON native_terminal_skipped
BEGIN SELECT RAISE(ABORT,'terminal skipped disposition is immutable'); END;
CREATE TRIGGER native_terminal_skipped_delete BEFORE DELETE ON native_terminal_skipped
BEGIN SELECT RAISE(ABORT,'terminal skipped disposition must be retained'); END;
CREATE TRIGGER native_terminal_skipped_insert BEFORE INSERT ON native_terminal_skipped
WHEN EXISTS(SELECT 1 FROM native_terminal_skipped WHERE receipt_run_id=NEW.receipt_run_id AND (role=NEW.role OR run_rowid=NEW.run_rowid))
 OR EXISTS(SELECT 1 FROM function_runs WHERE rowid=NEW.run_rowid)
 OR NOT EXISTS(SELECT 1 FROM native_terminal_links r JOIN native_terminal_links st ON st.receipt_run_id=r.receipt_run_id AND st.role=r.role AND st.kind='status'
 JOIN native_run_status n ON n.run_id=st.target_id JOIN native_terminal_links so ON so.receipt_run_id=r.receipt_run_id AND so.role=r.role AND so.kind='source'
 JOIN native_outbox o ON o.id=so.target_rowid WHERE r.receipt_run_id=NEW.receipt_run_id AND r.role=NEW.role AND r.kind='run' AND r.role<>'parent'
 AND r.target_rowid=NEW.run_rowid AND n.status='skipped' AND o.outcome='skipped' AND o.completed_at IS NOT NULL
 AND NOT EXISTS(SELECT 1 FROM function_finishes WHERE run_id=r.target_id))
BEGIN SELECT RAISE(ABORT,'invalid terminal skipped disposition'); END;

CREATE TRIGGER native_terminal_source_update BEFORE UPDATE ON native_outbox WHEN (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='source' AND target_rowid=OLD.rowid)) AND (NEW.id IS NOT OLD.id OR NEW.account_id IS NOT OLD.account_id OR NEW.workspace_id IS NOT OLD.workspace_id OR NEW.dedupe_key IS NOT OLD.dedupe_key OR NEW.kind IS NOT OLD.kind OR NEW.payload IS NOT OLD.payload)
BEGIN SELECT RAISE(ABORT,'terminal retained source identity or content is immutable'); END;

CREATE TRIGGER native_terminal_source_delete BEFORE DELETE ON native_outbox WHEN EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='source' AND target_rowid=OLD.rowid)
BEGIN SELECT RAISE(ABORT,'terminal retained source must be retained'); END;

CREATE TRIGGER native_terminal_source_insert AFTER INSERT ON native_outbox
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='source' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='source' AND NOT EXISTS(SELECT 1 FROM native_outbox n WHERE n.rowid=l.target_rowid)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND (EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='source' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='source' AND NOT EXISTS(SELECT 1 FROM native_outbox n WHERE n.rowid=i.target_rowid))))
 THEN RAISE(ABORT,'terminal source replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='source' AND NOT EXISTS(SELECT 1 FROM native_outbox n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'source',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='source' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_source_after_update AFTER UPDATE ON native_outbox
BEGIN
 SELECT CASE WHEN 0 OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='source' AND NOT EXISTS(SELECT 1 FROM native_outbox n WHERE n.rowid=l.target_rowid)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND ((NEW.rowid<>OLD.rowid AND EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='source' AND target_rowid=NEW.rowid)) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='source' AND i.target_rowid<>OLD.rowid AND NOT EXISTS(SELECT 1 FROM native_outbox n WHERE n.rowid=i.target_rowid)))) THEN RAISE(ABORT,'terminal source replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='source' AND NOT EXISTS(SELECT 1 FROM native_outbox n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'source',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='source' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_source_after_delete AFTER DELETE ON native_outbox
BEGIN 
 DELETE FROM native_terminal_inventory WHERE kind='source' AND target_rowid=OLD.rowid; END;

CREATE TRIGGER native_terminal_status_update BEFORE UPDATE ON native_run_status WHEN (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='status' AND target_id IS OLD.run_id)) AND (NEW.run_id IS NOT OLD.run_id OR NEW.function_id IS NOT OLD.function_id OR NEW.event_internal_id IS NOT OLD.event_internal_id) OR ((EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='status' AND target_id IS OLD.run_id)) AND OLD.status IN ('completed','failed','skipped') AND NEW.status IS NOT OLD.status) OR EXISTS(SELECT 1 FROM native_terminal_links l JOIN native_terminal_anchors a ON a.run_id=l.receipt_run_id JOIN native_finalizations f ON f.run_id=a.run_id WHERE l.kind='status' AND l.role='parent' AND l.target_id IS OLD.run_id AND a.legacy_unknown=0 AND a.sealed=1 AND NEW.status IS NOT lower(json_extract(f.payload,'$.status'))) OR (OLD.status='skipped' AND NEW.status<>'skipped' AND EXISTS(SELECT 1 FROM native_terminal_links l JOIN native_terminal_skipped d ON d.receipt_run_id=l.receipt_run_id AND d.role=l.role WHERE l.kind='status' AND l.target_id IS OLD.run_id))
BEGIN SELECT RAISE(ABORT,'terminal retained status identity or content is immutable'); END;

CREATE TRIGGER native_terminal_status_delete BEFORE DELETE ON native_run_status WHEN EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='status' AND target_id IS OLD.run_id)
BEGIN SELECT RAISE(ABORT,'terminal retained status must be retained'); END;

CREATE TRIGGER native_terminal_status_insert AFTER INSERT ON native_run_status
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='status' AND target_id IS NEW.run_id) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='status' AND NOT EXISTS(SELECT 1 FROM native_run_status n WHERE n.run_id=l.target_id)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND (EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='status' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='status' AND NOT EXISTS(SELECT 1 FROM native_run_status n WHERE n.rowid=i.target_rowid))))
 THEN RAISE(ABORT,'terminal status replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='status' AND NOT EXISTS(SELECT 1 FROM native_run_status n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'status',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='status' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_status_after_update AFTER UPDATE ON native_run_status
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='status' AND target_id IS NEW.run_id AND OLD.run_id IS NOT NEW.run_id) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='status' AND NOT EXISTS(SELECT 1 FROM native_run_status n WHERE n.run_id=l.target_id)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND ((NEW.rowid<>OLD.rowid AND EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='status' AND target_rowid=NEW.rowid)) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='status' AND i.target_rowid<>OLD.rowid AND NOT EXISTS(SELECT 1 FROM native_run_status n WHERE n.rowid=i.target_rowid)))) THEN RAISE(ABORT,'terminal status replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='status' AND NOT EXISTS(SELECT 1 FROM native_run_status n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'status',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='status' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_status_after_delete AFTER DELETE ON native_run_status
BEGIN 
 DELETE FROM native_terminal_inventory WHERE kind='status' AND target_rowid=OLD.rowid; END;

CREATE TRIGGER native_terminal_run_update BEFORE UPDATE ON function_runs WHEN (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='run' AND target_rowid=OLD.rowid)) AND (NEW.run_id IS NOT OLD.run_id OR NEW.run_started_at IS NOT OLD.run_started_at OR NEW.function_id IS NOT OLD.function_id OR NEW.function_version IS NOT OLD.function_version OR NEW.trigger_type IS NOT OLD.trigger_type OR NEW.event_id IS NOT OLD.event_id OR NEW.batch_id IS NOT OLD.batch_id OR NEW.original_run_id IS NOT OLD.original_run_id OR NEW.cron IS NOT OLD.cron OR NEW.workspace_id IS NOT OLD.workspace_id OR NEW.rowid IS NOT OLD.rowid)
BEGIN SELECT RAISE(ABORT,'terminal retained run identity or content is immutable'); END;

CREATE TRIGGER native_terminal_run_delete BEFORE DELETE ON function_runs WHEN EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR (EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='run' AND target_rowid=OLD.rowid) AND NOT (EXISTS(SELECT 1 FROM native_terminal_links r
 JOIN native_terminal_links o ON o.receipt_run_id=r.receipt_run_id AND o.role=r.role AND o.kind='source'
 JOIN native_terminal_links st ON st.receipt_run_id=r.receipt_run_id AND st.role=r.role AND st.kind='status'
 JOIN native_outbox src ON src.id=o.target_rowid
 JOIN native_run_status n ON n.run_id=st.target_id
 JOIN native_terminal_anchors a ON a.run_id=r.receipt_run_id AND a.sealed=1 AND a.legacy_unknown=0
 WHERE r.kind='run' AND r.role<>'parent' AND r.target_rowid=OLD.rowid AND r.target_id IS OLD.run_id
 AND n.run_id IS OLD.run_id AND n.function_id IS OLD.function_id AND n.event_internal_id IS OLD.event_id
 AND n.status='skipped' AND src.outcome='skipped' AND src.completed_at IS NOT NULL
 AND src.prepared_payload IS NOT NULL AND src.prepared_sha256 IS NOT NULL
 AND NOT EXISTS(SELECT 1 FROM function_finishes WHERE run_id=OLD.run_id) AND NOT EXISTS(SELECT 1 FROM native_terminal_links p WHERE p.kind='run' AND p.target_rowid=OLD.rowid AND p.role='parent'))))
BEGIN SELECT RAISE(ABORT,'terminal retained run must be retained'); END;

CREATE TRIGGER native_terminal_run_insert AFTER INSERT ON function_runs
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='run' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='run' AND NOT EXISTS(SELECT 1 FROM native_terminal_skipped d WHERE d.receipt_run_id=l.receipt_run_id AND d.role=l.role AND d.run_rowid=l.target_rowid) AND NOT EXISTS(SELECT 1 FROM function_runs n WHERE n.rowid=l.target_rowid)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND (EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='run' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='run' AND NOT EXISTS(SELECT 1 FROM function_runs n WHERE n.rowid=i.target_rowid)))) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='run' AND l.target_id IS NEW.run_id AND l.target_rowid<>NEW.rowid)
 THEN RAISE(ABORT,'terminal run replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='run' AND NOT EXISTS(SELECT 1 FROM function_runs n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'run',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='run' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_run_after_update AFTER UPDATE ON function_runs
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='run' AND target_rowid=NEW.rowid AND OLD.rowid IS NOT NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='run' AND NOT EXISTS(SELECT 1 FROM native_terminal_skipped d WHERE d.receipt_run_id=l.receipt_run_id AND d.role=l.role AND d.run_rowid=l.target_rowid) AND NOT EXISTS(SELECT 1 FROM function_runs n WHERE n.rowid=l.target_rowid)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND ((NEW.rowid<>OLD.rowid AND EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='run' AND target_rowid=NEW.rowid)) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='run' AND i.target_rowid<>OLD.rowid AND NOT EXISTS(SELECT 1 FROM function_runs n WHERE n.rowid=i.target_rowid)))) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='run' AND l.target_id IS NEW.run_id AND l.target_rowid<>NEW.rowid) THEN RAISE(ABORT,'terminal run replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='run' AND NOT EXISTS(SELECT 1 FROM function_runs n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'run',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='run' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_run_after_delete AFTER DELETE ON function_runs
BEGIN INSERT INTO native_terminal_skipped SELECT receipt_run_id,role,target_rowid FROM native_terminal_links WHERE kind='run' AND target_rowid=OLD.rowid AND role<>'parent';
 DELETE FROM native_terminal_inventory WHERE kind='run' AND target_rowid=OLD.rowid; END;

CREATE TRIGGER native_terminal_event_update BEFORE UPDATE ON events WHEN (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='event' AND target_rowid=OLD.rowid)) AND (NEW.internal_id IS NOT OLD.internal_id OR NEW.account_id IS NOT OLD.account_id OR NEW.workspace_id IS NOT OLD.workspace_id OR NEW.source IS NOT OLD.source OR NEW.source_id IS NOT OLD.source_id OR NEW.received_at IS NOT OLD.received_at OR NEW.event_id IS NOT OLD.event_id OR NEW.event_name IS NOT OLD.event_name OR NEW.event_data IS NOT OLD.event_data OR NEW.event_user IS NOT OLD.event_user OR NEW.event_v IS NOT OLD.event_v OR NEW.event_ts IS NOT OLD.event_ts OR NEW.rowid IS NOT OLD.rowid)
BEGIN SELECT RAISE(ABORT,'terminal retained event identity or content is immutable'); END;

CREATE TRIGGER native_terminal_event_delete BEFORE DELETE ON events WHEN EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='event' AND target_rowid=OLD.rowid)
BEGIN SELECT RAISE(ABORT,'terminal retained event must be retained'); END;

CREATE TRIGGER native_terminal_event_insert AFTER INSERT ON events
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='event' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='event' AND NOT EXISTS(SELECT 1 FROM events n WHERE n.rowid=l.target_rowid)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND (EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='event' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='event' AND NOT EXISTS(SELECT 1 FROM events n WHERE n.rowid=i.target_rowid)))) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='event' AND l.target_id IS NEW.internal_id AND l.target_rowid<>NEW.rowid)
 THEN RAISE(ABORT,'terminal event replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='event' AND NOT EXISTS(SELECT 1 FROM events n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'event',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='event' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_event_after_update AFTER UPDATE ON events
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='event' AND target_rowid=NEW.rowid AND OLD.rowid IS NOT NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='event' AND NOT EXISTS(SELECT 1 FROM events n WHERE n.rowid=l.target_rowid)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND ((NEW.rowid<>OLD.rowid AND EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='event' AND target_rowid=NEW.rowid)) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='event' AND i.target_rowid<>OLD.rowid AND NOT EXISTS(SELECT 1 FROM events n WHERE n.rowid=i.target_rowid)))) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='event' AND l.target_id IS NEW.internal_id AND l.target_rowid<>NEW.rowid) THEN RAISE(ABORT,'terminal event replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='event' AND NOT EXISTS(SELECT 1 FROM events n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'event',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='event' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_event_after_delete AFTER DELETE ON events
BEGIN 
 DELETE FROM native_terminal_inventory WHERE kind='event' AND target_rowid=OLD.rowid; END;

CREATE TRIGGER native_terminal_finish_update BEFORE UPDATE ON function_finishes WHEN (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='finish' AND target_rowid=OLD.rowid)) AND (NEW.run_id IS NOT OLD.run_id OR NEW.status IS NOT OLD.status OR NEW.output IS NOT OLD.output OR NEW.completed_step_count IS NOT OLD.completed_step_count OR NEW.created_at IS NOT OLD.created_at OR NEW.rowid IS NOT OLD.rowid)
BEGIN SELECT RAISE(ABORT,'terminal retained finish identity or content is immutable'); END;

CREATE TRIGGER native_terminal_finish_delete BEFORE DELETE ON function_finishes WHEN EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='finish' AND target_rowid=OLD.rowid)
BEGIN SELECT RAISE(ABORT,'terminal retained finish must be retained'); END;

CREATE TRIGGER native_terminal_finish_insert AFTER INSERT ON function_finishes
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='finish' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='finish' AND NOT EXISTS(SELECT 1 FROM function_finishes n WHERE n.rowid=l.target_rowid)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND (EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='finish' AND target_rowid=NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='finish' AND NOT EXISTS(SELECT 1 FROM function_finishes n WHERE n.rowid=i.target_rowid)))) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='finish' AND l.target_id IS NEW.run_id AND l.target_rowid<>NEW.rowid) OR (EXISTS(SELECT 1 FROM native_finalizations WHERE run_id IS NEW.run_id) AND (SELECT count(*) FROM function_finishes WHERE run_id IS NEW.run_id)>1)
 THEN RAISE(ABORT,'terminal finish replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='finish' AND NOT EXISTS(SELECT 1 FROM function_finishes n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'finish',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='finish' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_finish_after_update AFTER UPDATE ON function_finishes
BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='finish' AND target_rowid=NEW.rowid AND OLD.rowid IS NOT NEW.rowid) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='finish' AND NOT EXISTS(SELECT 1 FROM function_finishes n WHERE n.rowid=l.target_rowid)) OR (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) AND ((NEW.rowid<>OLD.rowid AND EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='finish' AND target_rowid=NEW.rowid)) OR EXISTS(SELECT 1 FROM native_terminal_inventory i WHERE i.kind='finish' AND i.target_rowid<>OLD.rowid AND NOT EXISTS(SELECT 1 FROM function_finishes n WHERE n.rowid=i.target_rowid)))) OR EXISTS(SELECT 1 FROM native_terminal_links l WHERE l.kind='finish' AND l.target_id IS NEW.run_id AND l.target_rowid<>NEW.rowid) OR (EXISTS(SELECT 1 FROM native_finalizations WHERE run_id IS NEW.run_id) AND (SELECT count(*) FROM function_finishes WHERE run_id IS NEW.run_id)>1) THEN RAISE(ABORT,'terminal finish replacement victim must be retained') END;
 DELETE FROM native_terminal_inventory WHERE kind='finish' AND NOT EXISTS(SELECT 1 FROM function_finishes n WHERE n.rowid=target_rowid);
 INSERT INTO native_terminal_inventory SELECT 'finish',NEW.rowid WHERE NOT EXISTS(SELECT 1 FROM native_terminal_inventory WHERE kind='finish' AND target_rowid=NEW.rowid);
END;

CREATE TRIGGER native_terminal_finish_after_delete AFTER DELETE ON function_finishes
BEGIN 
 DELETE FROM native_terminal_inventory WHERE kind='finish' AND target_rowid=OLD.rowid; END;
