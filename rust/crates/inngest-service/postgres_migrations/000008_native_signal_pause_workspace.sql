-- Bind signal pauses to the retained workspace identity. Only exact legacy
-- schedule-owner rows with matching source identity may be upgraded.
ALTER TABLE native_pauses ADD COLUMN workspace_id CHAR(36);

WITH retained_sources AS (
    SELECT pause.run_id, pause.step_id, outbox.workspace_id,
           COUNT(*) OVER (PARTITION BY pause.run_id, pause.step_id) AS source_count
    FROM native_pauses AS pause
    JOIN native_run_owners AS owner
      ON owner.run_id = pause.run_id AND owner.owner = 'legacy'
    JOIN native_outbox AS outbox
      ON outbox.id = owner.outbox_id
    CROSS JOIN LATERAL (SELECT outbox.payload::jsonb AS document) AS payload
    CROSS JOIN LATERAL (
        SELECT CASE
            WHEN payload.document->>'v' IN ('1', '2')
                THEN payload.document->'identity'
            WHEN payload.document->>'v' IN ('3', '4')
                THEN payload.document->'schedule'->'identity'
            ELSE NULL::jsonb
        END AS identity
    ) AS source_identity
    WHERE outbox.kind = 'schedule_run'
      AND outbox.dedupe_key = 'schedule:' || pause.run_id
      AND jsonb_typeof(payload.document) = 'object'
      AND jsonb_typeof(source_identity.identity) = 'object'
      AND ((payload.document->>'v' IN ('1', '2')
            AND NOT (payload.document ? 'schedule'))
           OR (payload.document->>'v' IN ('3', '4')
               AND NOT (payload.document ? 'identity')
               AND payload.document#>>'{schedule,v}' = '1'))
      AND source_identity.identity->>'runId' = pause.run_id
      AND source_identity.identity->>'accountId' = pause.account_id
      AND source_identity.identity->>'functionId' = pause.function_id
      AND source_identity.identity->>'envId' = outbox.workspace_id
      AND outbox.account_id = pause.account_id
      AND outbox.workspace_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
)
UPDATE native_pauses AS pause
SET workspace_id = retained_sources.workspace_id
FROM retained_sources
WHERE retained_sources.run_id = pause.run_id
  AND retained_sources.step_id = pause.step_id
  AND retained_sources.source_count = 1;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM native_pauses WHERE workspace_id IS NULL) THEN
        RAISE EXCEPTION 'cannot scope signal pauses without exact retained legacy workspace ownership';
    END IF;
END;
$$;

ALTER TABLE native_pauses ALTER COLUMN workspace_id SET NOT NULL;
DROP INDEX native_pauses_pending_signal_unique;
CREATE UNIQUE INDEX native_pauses_pending_signal_unique
    ON native_pauses (workspace_id, signal_id)
    WHERE signal_id IS NOT NULL AND state = 'pending';
