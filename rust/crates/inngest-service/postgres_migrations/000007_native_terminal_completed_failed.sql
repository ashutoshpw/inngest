-- Allow sealed terminal evidence for successful and failed direct runs.
-- Cancellation still requires at least one retained consumed-cancel pause;
-- non-cancel terminals must not retain cancellation pause links.

CREATE OR REPLACE FUNCTION native_terminal_projection_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    sealed_anchor native_terminal_anchors%ROWTYPE;
    terminal_status TEXT;
BEGIN
    IF TG_TABLE_NAME = 'native_terminal_links' THEN
        IF TG_OP <> 'INSERT' THEN
            RAISE EXCEPTION 'native terminal links are immutable';
        END IF;
        SELECT * INTO sealed_anchor FROM native_terminal_anchors
        WHERE run_id = NEW.receipt_run_id FOR UPDATE;
        IF sealed_anchor.run_id IS NULL OR sealed_anchor.sealed THEN
            RAISE EXCEPTION 'terminal links must be written before the anchor is sealed';
        END IF;
        RETURN NEW;
    ELSIF TG_TABLE_NAME = 'native_terminal_anchors' THEN
        IF TG_OP = 'INSERT' THEN
            IF NEW.sealed OR NEW.legacy_unknown OR NOT EXISTS (
                SELECT 1 FROM native_finalizations f
                WHERE f.run_id = NEW.run_id AND f.receipt_id = NEW.receipt_id
                  AND f.match_evidence IS NULL AND f.receipt_binding IS NULL
            ) THEN
                RAISE EXCEPTION 'invalid initial native terminal anchor';
            END IF;
            RETURN NEW;
        ELSIF TG_OP = 'UPDATE' THEN
            SELECT status INTO terminal_status FROM native_run_status WHERE run_id = NEW.run_id;
            IF OLD.sealed OR NOT NEW.sealed OR NEW.legacy_unknown
               OR NEW.run_id IS DISTINCT FROM OLD.run_id
               OR NEW.receipt_id IS DISTINCT FROM OLD.receipt_id
               OR NEW.source_outbox_id IS DISTINCT FROM OLD.source_outbox_id
               OR NEW.source_sha256 IS DISTINCT FROM OLD.source_sha256
               OR NEW.schedule_sha256 IS DISTINCT FROM OLD.schedule_sha256
               OR NEW.terminal_sha256 IS DISTINCT FROM OLD.terminal_sha256
               OR NEW.evidence_sha256 IS DISTINCT FROM OLD.evidence_sha256
               OR NOT EXISTS (
                    SELECT 1 FROM native_finalizations f
                    WHERE f.run_id = NEW.run_id AND f.receipt_id = NEW.receipt_id
                      AND f.match_evidence_sha256 = NEW.evidence_sha256
                      AND f.receipt_binding IS NOT NULL
               )
               OR NOT EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'source' AND l.role = 'parent')
               OR NOT EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'status' AND l.role = 'parent')
               OR NOT EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'run' AND l.role = 'parent')
               OR NOT EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'event' AND l.role = 'parent')
               OR NOT EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'finish' AND l.role = 'finish')
               OR NOT EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'trace_run' AND l.role = 'terminal')
               OR NOT EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'trace_root' AND l.role = 'terminal')
               OR COALESCE(terminal_status, '') NOT IN ('cancelled', 'completed', 'failed')
               OR (terminal_status = 'cancelled' AND NOT EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'pause' AND l.role LIKE 'cancel:%'))
               OR (terminal_status IN ('completed', 'failed') AND EXISTS (SELECT 1 FROM native_terminal_links l
                    WHERE l.receipt_run_id = NEW.run_id AND l.kind = 'pause'))
            THEN
                RAISE EXCEPTION 'native terminal anchor cannot seal incomplete terminal evidence';
            END IF;
            RETURN NEW;
        ELSE
            RAISE EXCEPTION 'native terminal anchors cannot be deleted';
        END IF;
    ELSIF TG_TABLE_NAME = 'native_finalizations' THEN
        IF TG_OP <> 'UPDATE'
           OR NEW.receipt_id IS DISTINCT FROM OLD.receipt_id
           OR NEW.run_id IS DISTINCT FROM OLD.run_id
           OR NEW.payload IS DISTINCT FROM OLD.payload
           OR NEW.payload_sha256 IS DISTINCT FROM OLD.payload_sha256
           OR NEW.created_at_ms IS DISTINCT FROM OLD.created_at_ms
           OR OLD.match_evidence IS NOT NULL
           OR OLD.receipt_binding IS NOT NULL
           OR NEW.match_evidence IS NULL OR NEW.receipt_binding IS NULL
           OR NEW.match_evidence_sha256 IS NULL OR NEW.receipt_binding_sha256 IS NULL
           OR NEW.reconciled_at_ms IS DISTINCT FROM OLD.reconciled_at_ms
        THEN
            RAISE EXCEPTION 'native terminal receipt is immutable except for one proof seal';
        END IF;
        RETURN NEW;
    ELSIF TG_TABLE_NAME = 'native_pauses' THEN
        IF EXISTS (SELECT 1 FROM native_terminal_links l
                   WHERE l.kind = 'pause' AND l.pause_run_id = OLD.run_id
                     AND l.pause_step_id = OLD.step_id)
        THEN
            RAISE EXCEPTION 'terminal cancellation pause evidence is retained';
        END IF;
        RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
    ELSE
        RAISE EXCEPTION 'unexpected native terminal guard target';
    END IF;
END;
$$;
