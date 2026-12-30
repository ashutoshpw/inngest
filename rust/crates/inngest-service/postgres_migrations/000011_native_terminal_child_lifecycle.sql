-- Retained child status links bind the run identity and row, while allowing
-- the child run to make its normal monotonic lifecycle transitions.
CREATE OR REPLACE FUNCTION native_terminal_row_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    finish_count BIGINT;
    finish_status TEXT;
BEGIN
    IF TG_TABLE_NAME = 'native_run_status' THEN
        IF EXISTS (SELECT 1 FROM native_terminal_links l
                   WHERE l.kind = 'status' AND l.status_run_id = OLD.run_id
                     AND l.role = 'parent') THEN
            IF TG_OP = 'DELETE' OR NEW.run_id IS DISTINCT FROM OLD.run_id
               OR NEW.function_id IS DISTINCT FROM OLD.function_id
               OR NEW.event_internal_id IS DISTINCT FROM OLD.event_internal_id
               OR NEW.status IS DISTINCT FROM OLD.status
               OR NEW.blocked_reason IS DISTINCT FROM OLD.blocked_reason
            THEN RAISE EXCEPTION 'terminal native run status is retained'; END IF;
        ELSIF EXISTS (SELECT 1 FROM native_terminal_links l
                      WHERE l.kind = 'status' AND l.status_run_id = OLD.run_id
                        AND l.role LIKE 'child:%') THEN
            IF TG_OP = 'DELETE' OR NEW.run_id IS DISTINCT FROM OLD.run_id
               OR NEW.function_id IS DISTINCT FROM OLD.function_id
               OR NEW.event_internal_id IS DISTINCT FROM OLD.event_internal_id
               OR NEW.blocked_reason IS DISTINCT FROM OLD.blocked_reason
               OR NEW.status NOT IN ('queued', 'running', 'completed', 'failed', 'cancelled')
            THEN RAISE EXCEPTION 'terminal child run identity is retained'; END IF;

            IF NEW.status IN ('completed', 'failed', 'cancelled') THEN
                finish_status := CASE NEW.status
                    WHEN 'completed' THEN 'Completed'
                    WHEN 'failed' THEN 'Failed'
                    WHEN 'cancelled' THEN 'Cancelled'
                END;
                SELECT count(*) INTO finish_count FROM function_finishes f
                WHERE f.run_id = NEW.run_id AND f.status = finish_status;
                IF finish_count <> 1 THEN
                    RAISE EXCEPTION 'terminal child status requires one matching finish';
                END IF;
            ELSIF EXISTS (SELECT 1 FROM function_finishes f WHERE f.run_id = NEW.run_id) THEN
                RAISE EXCEPTION 'non-terminal child status cannot retain a finish';
            END IF;

            IF NOT (
                NEW.status = OLD.status
                OR (OLD.status = 'queued' AND NEW.status = 'running')
                OR (OLD.status IN ('queued', 'running')
                    AND NEW.status IN ('completed', 'failed', 'cancelled'))
            ) THEN
                RAISE EXCEPTION 'terminal child status must advance monotonically';
            END IF;
        ELSIF EXISTS (SELECT 1 FROM native_terminal_links l
                      WHERE l.kind = 'status' AND l.status_run_id = OLD.run_id) THEN
            IF TG_OP = 'DELETE' OR NEW.run_id IS DISTINCT FROM OLD.run_id
               OR NEW.function_id IS DISTINCT FROM OLD.function_id
               OR NEW.event_internal_id IS DISTINCT FROM OLD.event_internal_id
               OR NEW.status IS DISTINCT FROM OLD.status
               OR NEW.blocked_reason IS DISTINCT FROM OLD.blocked_reason
            THEN RAISE EXCEPTION 'terminal native run status is retained'; END IF;
        END IF;
    ELSIF TG_TABLE_NAME = 'function_runs' THEN
        IF EXISTS (SELECT 1 FROM native_terminal_links l
                   WHERE l.kind = 'run' AND l.run_row_id = OLD.rust_row_id) THEN
            IF TG_OP = 'DELETE' OR NEW.rust_row_id IS DISTINCT FROM OLD.rust_row_id
               OR NEW.run_id IS DISTINCT FROM OLD.run_id
               OR NEW.run_started_at IS DISTINCT FROM OLD.run_started_at
               OR NEW.function_id IS DISTINCT FROM OLD.function_id
               OR NEW.function_version IS DISTINCT FROM OLD.function_version
               OR NEW.event_id IS DISTINCT FROM OLD.event_id
               OR NEW.batch_id IS DISTINCT FROM OLD.batch_id
               OR NEW.original_run_id IS DISTINCT FROM OLD.original_run_id
               OR NEW.workspace_id IS DISTINCT FROM OLD.workspace_id
               OR NEW.cron IS DISTINCT FROM OLD.cron
            THEN RAISE EXCEPTION 'terminal function run is retained'; END IF;
        END IF;
    ELSIF TG_TABLE_NAME = 'events' THEN
        IF EXISTS (SELECT 1 FROM native_terminal_links l
                   WHERE l.kind = 'event' AND l.event_row_id = OLD.rust_row_id) THEN
            IF TG_OP = 'DELETE' OR NEW.rust_row_id IS DISTINCT FROM OLD.rust_row_id
               OR NEW.internal_id IS DISTINCT FROM OLD.internal_id
               OR NEW.account_id IS DISTINCT FROM OLD.account_id
               OR NEW.workspace_id IS DISTINCT FROM OLD.workspace_id
               OR NEW.source IS DISTINCT FROM OLD.source
               OR NEW.source_id IS DISTINCT FROM OLD.source_id
               OR NEW.event_id IS DISTINCT FROM OLD.event_id
               OR NEW.event_name IS DISTINCT FROM OLD.event_name
               OR NEW.event_data IS DISTINCT FROM OLD.event_data
               OR NEW.event_user IS DISTINCT FROM OLD.event_user
               OR NEW.event_v IS DISTINCT FROM OLD.event_v
               OR NEW.event_ts IS DISTINCT FROM OLD.event_ts
            THEN RAISE EXCEPTION 'terminal parent event is retained'; END IF;
        END IF;
    ELSIF TG_TABLE_NAME = 'function_finishes' THEN
        IF EXISTS (SELECT 1 FROM native_terminal_links l
                   WHERE l.kind = 'finish' AND l.finish_row_id = OLD.rust_row_id) THEN
            IF TG_OP = 'DELETE' OR NEW.rust_row_id IS DISTINCT FROM OLD.rust_row_id
               OR NEW.run_id IS DISTINCT FROM OLD.run_id OR NEW.status IS DISTINCT FROM OLD.status
               OR NEW.output IS DISTINCT FROM OLD.output
               OR NEW.completed_step_count IS DISTINCT FROM OLD.completed_step_count
               OR NEW.created_at IS DISTINCT FROM OLD.created_at
            THEN RAISE EXCEPTION 'terminal function finish is retained'; END IF;
        END IF;
    END IF;
    RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
END;
$$;
