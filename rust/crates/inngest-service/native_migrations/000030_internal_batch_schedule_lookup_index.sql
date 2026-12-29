-- V1/V2 keep identity at the top level; V3/V4 wrap it under `schedule`.
-- Rebuild the version-aware owner-source index to include InternalBatchV4.
DROP INDEX IF EXISTS native_outbox_schedule_run_id_expr;
CREATE INDEX native_outbox_schedule_run_id_expr
    ON native_outbox ((CASE WHEN json_valid(payload)
                            THEN CASE json_extract(payload, '$.v')
                                WHEN 1 THEN json_extract(payload, '$.identity.runId')
                                WHEN 2 THEN json_extract(payload, '$.identity.runId')
                                WHEN 3 THEN json_extract(payload, '$.schedule.identity.runId')
                                WHEN 4 THEN json_extract(payload, '$.schedule.identity.runId')
                            END END))
    WHERE kind = 'schedule_run';
