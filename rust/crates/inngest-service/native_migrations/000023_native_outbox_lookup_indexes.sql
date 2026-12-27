-- Keep the hot direct source lookup and global recovery-halt guard bounded as
-- durable schedule rows accumulate. The CASE expression stays safe for legacy
-- rows whose payload is not JSON, and the partial indexes retain only rows
-- relevant to each check.
CREATE INDEX native_outbox_schedule_run_id_expr
    ON native_outbox ((CASE WHEN json_valid(payload)
                            THEN json_extract(payload, '$.identity.runId') END))
    WHERE kind = 'schedule_run';

CREATE INDEX native_outbox_recovery_halt_idx
    ON native_outbox (id)
    WHERE recovery_halt IS NOT NULL;
