-- Function cancellation (Go inngest.Function.Cancel / state.Pause.Cancel).
-- executor.createCancellationPauses writes one cancel pause per `cancel`
-- entry when a run is scheduled; HandlePauses cancels the run when a matching
-- event arrives. Cancel pauses share native_pauses with waitForEvent/invoke
-- pauses and carry no step.
ALTER TABLE native_pauses ADD COLUMN cancel INTEGER NOT NULL DEFAULT 0
    CHECK (cancel IN (0, 1));

-- Every pause of a run is removed when the run ends (Go: a finished run's
-- cancel pauses are deleted on their next match; Cancel consumes the rest).
CREATE INDEX native_pauses_run_idx ON native_pauses (run_id);

-- A run may now end Cancelled (Go enums.StepStatusCancelled): the terminal
-- seal admits the status and a retained cancelled status is immutable like
-- the other terminal statuses. Only these status lists change.
DROP TRIGGER native_terminal_seal;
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
 OR (json_extract(NEW.payload,'$.status') NOT IN ('Completed','Failed','Cancelled'))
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


DROP TRIGGER native_terminal_status_update;
CREATE TRIGGER native_terminal_status_update BEFORE UPDATE ON native_run_status WHEN (EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='status' AND target_id IS OLD.run_id)) AND (NEW.run_id IS NOT OLD.run_id OR NEW.function_id IS NOT OLD.function_id OR NEW.event_internal_id IS NOT OLD.event_internal_id) OR ((EXISTS(SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown = 1 OR sealed = 0) OR EXISTS(SELECT 1 FROM native_terminal_links WHERE kind='status' AND target_id IS OLD.run_id)) AND OLD.status IN ('completed','failed','cancelled','skipped') AND NEW.status IS NOT OLD.status) OR EXISTS(SELECT 1 FROM native_terminal_links l JOIN native_terminal_anchors a ON a.run_id=l.receipt_run_id JOIN native_finalizations f ON f.run_id=a.run_id WHERE l.kind='status' AND l.role='parent' AND l.target_id IS OLD.run_id AND a.legacy_unknown=0 AND a.sealed=1 AND NEW.status IS NOT lower(json_extract(f.payload,'$.status'))) OR (OLD.status='skipped' AND NEW.status<>'skipped' AND EXISTS(SELECT 1 FROM native_terminal_links l JOIN native_terminal_skipped d ON d.receipt_run_id=l.receipt_run_id AND d.role=l.role WHERE l.kind='status' AND l.target_id IS OLD.run_id))
BEGIN SELECT RAISE(ABORT,'terminal retained status identity or content is immutable'); END;
