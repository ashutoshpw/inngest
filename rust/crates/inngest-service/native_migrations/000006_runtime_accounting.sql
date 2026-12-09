-- Inactive runtime accounting DATA, not native/SDK/transport authority.
-- Append only; SQL migration6 is unrelated to native capture6. Adoption is reserved7.
-- New rows only: no historical associations, send counts or payload backfill.
CREATE TABLE native_runtime_windows (
    window_id TEXT PRIMARY KEY NOT NULL CHECK (typeof(window_id)='text' AND length(CAST(window_id AS BLOB))=36 AND substr(window_id,9,1)='-' AND substr(window_id,14,1)='-' AND substr(window_id,19,1)='-' AND substr(window_id,24,1)='-' AND length(replace(window_id,'-',''))=32 AND replace(window_id,'-','') NOT GLOB '*[^0-9a-f]*'),
    series_id TEXT NOT NULL CHECK (typeof(series_id)='text' AND length(CAST(series_id AS BLOB))=36 AND substr(series_id,9,1)='-' AND substr(series_id,14,1)='-' AND substr(series_id,19,1)='-' AND substr(series_id,24,1)='-' AND length(replace(series_id,'-',''))=32 AND replace(series_id,'-','') NOT GLOB '*[^0-9a-f]*'),
    ordinal INTEGER NOT NULL CHECK (typeof(ordinal)='integer' AND ordinal BETWEEN 0 AND 2147483647),
    episode_key TEXT NOT NULL CHECK (typeof(episode_key)='text' AND length(CAST(episode_key AS BLOB))=64 AND length(episode_key)=64 AND episode_key NOT GLOB '*[^0-9a-f]*'),
    previous_window_id TEXT UNIQUE REFERENCES native_runtime_windows(window_id),
    run_id BLOB NOT NULL REFERENCES native_run_status(run_id) CHECK (typeof(run_id)='blob' AND length(run_id) BETWEEN 16 AND 16),
    run_status_rowid INTEGER NOT NULL CHECK (typeof(run_status_rowid)='integer'),
    function_run_rowid INTEGER NOT NULL CHECK (typeof(function_run_rowid)='integer'),
    event_rowid INTEGER NOT NULL CHECK (typeof(event_rowid)='integer'),
    source_outbox_id INTEGER NOT NULL REFERENCES native_outbox(id) CHECK (typeof(source_outbox_id)='integer' AND source_outbox_id>0),
    schedule_sha256 TEXT NOT NULL CHECK (typeof(schedule_sha256)='text' AND length(CAST(schedule_sha256 AS BLOB))=64 AND length(schedule_sha256)=64 AND schedule_sha256 NOT GLOB '*[^0-9a-f]*'),
    anchor_operation_id TEXT REFERENCES native_operation_intents(operation_id),
    lane TEXT NOT NULL CHECK (lane IN ('coordination','sdk_http')),
    cause TEXT NOT NULL CHECK (cause IN ('initial','transport','sql','native','enqueue','inspect','lease_recovery')),
    scheduled_at_ms INTEGER NOT NULL CHECK (typeof(scheduled_at_ms)='integer' AND scheduled_at_ms BETWEEN 1 AND 9007199254740991),
    due_at_ms INTEGER NOT NULL CHECK (typeof(due_at_ms)='integer' AND due_at_ms BETWEEN 1 AND 9007199254740991),
    state TEXT NOT NULL CHECK (state IN ('scheduled','claimed','settled','halted')),
    revision INTEGER NOT NULL CHECK (typeof(revision)='integer' AND revision BETWEEN 0 AND 2),
    claim_token TEXT,
    claimed_at_ms INTEGER,
    claim_until_ms INTEGER,
    settled_at_ms INTEGER,
    settlement BLOB,
    UNIQUE(series_id,ordinal),
    CHECK ((ordinal=0 AND previous_window_id IS NULL) OR (ordinal>0 AND previous_window_id IS NOT NULL)),
    CHECK (due_at_ms>=scheduled_at_ms AND (ordinal=0 OR due_at_ms-scheduled_at_ms BETWEEN 1 AND 30000)),
    CHECK ((state='scheduled' AND revision=0 AND claim_token IS NULL AND claimed_at_ms IS NULL AND claim_until_ms IS NULL AND settled_at_ms IS NULL AND settlement IS NULL) OR
      (state IN ('claimed','settled','halted') AND revision=CASE WHEN state='claimed' THEN 1 ELSE 2 END
       AND claim_token IS NOT NULL AND (typeof(claim_token)='text' AND length(CAST(claim_token AS BLOB))=36 AND substr(claim_token,9,1)='-' AND substr(claim_token,14,1)='-' AND substr(claim_token,19,1)='-' AND substr(claim_token,24,1)='-' AND length(replace(claim_token,'-',''))=32 AND replace(claim_token,'-','') NOT GLOB '*[^0-9a-f]*')
       AND (typeof(claimed_at_ms)='integer' AND claimed_at_ms BETWEEN 1 AND 9007199254710991) AND claimed_at_ms>=due_at_ms
       AND (typeof(claim_until_ms)='integer' AND claim_until_ms BETWEEN 1 AND 9007199254740991) AND claim_until_ms=claimed_at_ms+30000
       AND ((state='claimed' AND settled_at_ms IS NULL AND settlement IS NULL) OR
            (state IN ('settled','halted') AND (typeof(settled_at_ms)='integer' AND settled_at_ms BETWEEN 1 AND 9007199254740991) AND settled_at_ms>=claimed_at_ms AND (typeof(settlement)='blob' AND length(settlement) BETWEEN 1 AND 1048576)))))
) WITHOUT ROWID;
CREATE UNIQUE INDEX native_runtime_root_episode ON native_runtime_windows(episode_key) WHERE ordinal=0;
CREATE UNIQUE INDEX native_runtime_open_series ON native_runtime_windows(series_id) WHERE state IN ('scheduled','claimed','halted');
CREATE INDEX native_runtime_due ON native_runtime_windows(due_at_ms,window_id) WHERE state='scheduled';
CREATE INDEX native_runtime_interrupted ON native_runtime_windows(claim_until_ms,window_id) WHERE state='claimed';
CREATE INDEX native_runtime_run_status_rowid ON native_runtime_windows(run_status_rowid);
CREATE INDEX native_runtime_function_run_rowid ON native_runtime_windows(function_run_rowid);
CREATE INDEX native_runtime_event_rowid ON native_runtime_windows(event_rowid);
CREATE INDEX native_runtime_run_id ON native_runtime_windows(run_id);
CREATE INDEX native_runtime_source_outbox_id ON native_runtime_windows(source_outbox_id);
CREATE INDEX native_runtime_anchor_operation_id ON native_runtime_windows(anchor_operation_id);
CREATE INDEX native_runtime_function_run_lookup ON function_runs(run_id);
CREATE INDEX native_runtime_event_lookup ON events(internal_id);
CREATE INDEX native_runtime_finish_lookup ON function_finishes(run_id);
CREATE INDEX native_runtime_intent_run_lookup ON native_operation_intents(run_id);
CREATE TABLE native_send_claims (
    send_id TEXT PRIMARY KEY NOT NULL CHECK (typeof(send_id)='text' AND length(CAST(send_id AS BLOB))=36 AND substr(send_id,9,1)='-' AND substr(send_id,14,1)='-' AND substr(send_id,19,1)='-' AND substr(send_id,24,1)='-' AND length(replace(send_id,'-',''))=32 AND replace(send_id,'-','') NOT GLOB '*[^0-9a-f]*'),
    window_id TEXT NOT NULL REFERENCES native_runtime_windows(window_id),
    slot INTEGER NOT NULL CHECK (typeof(slot)='integer' AND slot BETWEEN 1 AND 3),
    lane TEXT NOT NULL CHECK (lane IN ('native_effect','sdk_http')),
    operation_id TEXT REFERENCES native_operation_intents(operation_id),
    descriptor BLOB NOT NULL CHECK (typeof(descriptor)='blob' AND length(descriptor) BETWEEN 1 AND 4194304),
    descriptor_sha256 TEXT NOT NULL CHECK (typeof(descriptor_sha256)='text' AND length(CAST(descriptor_sha256 AS BLOB))=64 AND length(descriptor_sha256)=64 AND descriptor_sha256 NOT GLOB '*[^0-9a-f]*'),
    authorized_at_ms INTEGER NOT NULL CHECK (typeof(authorized_at_ms)='integer' AND authorized_at_ms BETWEEN 1 AND 9007199254740991),
    revision INTEGER NOT NULL CHECK (typeof(revision)='integer' AND revision BETWEEN 0 AND 1),
    observation BLOB,
    observation_sha256 TEXT,
    response_body BLOB,
    submission_state TEXT CHECK (submission_state IS NULL OR (typeof(submission_state)='text' AND submission_state IN ('submitted','not_submitted','unknown'))),
    socket_activity_state TEXT CHECK (socket_activity_state IS NULL OR (typeof(socket_activity_state)='text' AND socket_activity_state IN ('some','none','unknown'))),
    http_transmission_state TEXT CHECK (http_transmission_state IS NULL OR (typeof(http_transmission_state)='text' AND http_transmission_state IN ('observed','not_sent','unknown'))),
    response_state TEXT CHECK (response_state IS NULL OR (typeof(response_state)='text' AND response_state IN ('none','headers','complete','unknown'))),
    io_completion_state TEXT CHECK (io_completion_state IS NULL OR (typeof(io_completion_state)='text' AND io_completion_state IN ('complete','unconfirmed'))),
    http_attribution_profile TEXT CHECK (http_attribution_profile IS NULL OR (typeof(http_attribution_profile)='text' AND length(CAST(http_attribution_profile AS BLOB)) BETWEEN 1 AND 128 AND length(http_attribution_profile)=length(CAST(http_attribution_profile AS BLOB)) AND http_attribution_profile NOT GLOB '*[^!-~]*')),
    http_attribution_evidence BLOB CHECK (http_attribution_evidence IS NULL OR (typeof(http_attribution_evidence)='blob' AND length(http_attribution_evidence) BETWEEN 1 AND 1048576)),
    UNIQUE(window_id,slot),
    CHECK ((lane='native_effect' AND operation_id IS NOT NULL) OR (lane='sdk_http' AND operation_id IS NULL AND slot=1)),
    CHECK ((revision=0 AND observation IS NULL AND observation_sha256 IS NULL AND response_body IS NULL AND submission_state IS NULL AND socket_activity_state IS NULL AND http_transmission_state IS NULL AND response_state IS NULL AND io_completion_state IS NULL AND http_attribution_profile IS NULL AND http_attribution_evidence IS NULL) OR
      (revision=1 AND (typeof(observation)='blob' AND length(observation) BETWEEN 1 AND 1048576) AND (typeof(observation_sha256)='text' AND length(CAST(observation_sha256 AS BLOB))=64 AND length(observation_sha256)=64 AND observation_sha256 NOT GLOB '*[^0-9a-f]*') AND
       (response_body IS NULL OR (typeof(response_body)='blob' AND length(response_body) BETWEEN 0 AND 1048576)) AND
       ((lane='native_effect' AND response_body IS NULL AND submission_state IS NULL AND socket_activity_state IS NULL AND http_transmission_state IS NULL AND response_state IS NULL AND io_completion_state IS NULL AND http_attribution_profile IS NULL AND http_attribution_evidence IS NULL) OR
        (lane='sdk_http' AND submission_state IS NOT NULL AND socket_activity_state IS NOT NULL AND http_transmission_state IS NOT NULL AND response_state IS NOT NULL AND io_completion_state IS NOT NULL AND
         ((http_transmission_state='unknown' AND http_attribution_profile IS NULL AND http_attribution_evidence IS NULL) OR
          (http_transmission_state IN ('observed','not_sent') AND http_attribution_profile IS NOT NULL AND http_attribution_evidence IS NOT NULL)) AND
         (http_transmission_state<>'observed' OR socket_activity_state='some') AND
         (http_transmission_state<>'not_sent' OR io_completion_state='complete') AND
         (io_completion_state='complete' OR (submission_state<>'not_submitted' AND socket_activity_state<>'none' AND response_state<>'none'))))))
) WITHOUT ROWID;
CREATE UNIQUE INDEX native_send_operation ON native_send_claims(operation_id) WHERE operation_id IS NOT NULL;
CREATE INDEX native_send_window ON native_send_claims(window_id,send_id);
CREATE INDEX native_send_pending_observation ON native_send_claims(send_id) WHERE revision=0;
CREATE TRIGGER native_runtime_insert BEFORE INSERT ON native_runtime_windows
WHEN NEW.state<>'scheduled' OR NEW.revision<>0
 OR EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.window_id=NEW.window_id
   OR (w.series_id=NEW.series_id AND (w.ordinal=NEW.ordinal OR w.state IN ('scheduled','claimed','halted')))
   OR (NEW.previous_window_id IS NOT NULL AND w.previous_window_id=NEW.previous_window_id)
   OR (NEW.ordinal=0 AND w.ordinal=0 AND w.episode_key=NEW.episode_key))
 OR NOT EXISTS(SELECT 1 FROM native_run_status n JOIN function_runs f ON f.rowid=NEW.function_run_rowid
 JOIN events e ON e.rowid=NEW.event_rowid JOIN native_outbox o ON o.id=NEW.source_outbox_id
 WHERE n.rowid=NEW.run_status_rowid AND n.run_id IS NEW.run_id AND f.run_id IS n.run_id
 AND f.function_id IS n.function_id AND f.event_id IS n.event_internal_id AND e.internal_id IS n.event_internal_id
 AND f.workspace_id IS o.workspace_id AND typeof(e.internal_id)='blob' AND length(e.internal_id)=16
 AND (SELECT count(*) FROM function_runs WHERE run_id IS NEW.run_id)=1
 AND (SELECT count(*) FROM events WHERE internal_id IS n.event_internal_id)=1
 AND o.kind='schedule_run' AND o.prepared_payload IS NOT NULL AND o.prepared_sha256 IS NEW.schedule_sha256
 AND o.outcome='applied' AND o.completed_at IS NOT NULL AND o.recovery_halt IS NULL)
 OR (NEW.anchor_operation_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM native_operation_intents i
   WHERE i.operation_id=NEW.anchor_operation_id AND i.run_id IS NEW.run_id
   AND i.source_kind='schedule' AND i.source_outbox_id IS NEW.source_outbox_id AND i.schedule_sha256 IS NEW.schedule_sha256
   AND ((NEW.lane='coordination' AND i.state IN ('pending','proven')) OR (NEW.lane='sdk_http' AND i.state='proven'))))
 OR (NEW.lane='sdk_http' AND NEW.anchor_operation_id IS NULL)
 OR (NEW.anchor_operation_id IS NULL AND EXISTS(SELECT 1 FROM native_operation_intents i WHERE i.run_id IS NEW.run_id))
 OR (NEW.ordinal>0 AND NOT EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.window_id=NEW.previous_window_id
   AND w.state='settled' AND w.ordinal=NEW.ordinal-1 AND w.series_id=NEW.series_id AND w.episode_key=NEW.episode_key
   AND w.run_id IS NEW.run_id AND w.source_outbox_id=NEW.source_outbox_id AND w.schedule_sha256=NEW.schedule_sha256
   AND w.lane=NEW.lane AND w.anchor_operation_id IS NEW.anchor_operation_id))
BEGIN SELECT RAISE(ABORT,'invalid runtime window identity or association'); END;
CREATE TRIGGER native_runtime_update BEFORE UPDATE ON native_runtime_windows
WHEN (typeof(NEW.window_id) IS NOT typeof(OLD.window_id) OR CAST(NEW.window_id AS BLOB) IS NOT CAST(OLD.window_id AS BLOB)) OR
 (typeof(NEW.series_id) IS NOT typeof(OLD.series_id) OR CAST(NEW.series_id AS BLOB) IS NOT CAST(OLD.series_id AS BLOB)) OR
 (typeof(NEW.ordinal) IS NOT typeof(OLD.ordinal) OR CAST(NEW.ordinal AS BLOB) IS NOT CAST(OLD.ordinal AS BLOB)) OR
 (typeof(NEW.episode_key) IS NOT typeof(OLD.episode_key) OR CAST(NEW.episode_key AS BLOB) IS NOT CAST(OLD.episode_key AS BLOB)) OR
 (typeof(NEW.previous_window_id) IS NOT typeof(OLD.previous_window_id) OR CAST(NEW.previous_window_id AS BLOB) IS NOT CAST(OLD.previous_window_id AS BLOB)) OR
 (typeof(NEW.run_id) IS NOT typeof(OLD.run_id) OR CAST(NEW.run_id AS BLOB) IS NOT CAST(OLD.run_id AS BLOB)) OR
 (typeof(NEW.run_status_rowid) IS NOT typeof(OLD.run_status_rowid) OR CAST(NEW.run_status_rowid AS BLOB) IS NOT CAST(OLD.run_status_rowid AS BLOB)) OR
 (typeof(NEW.function_run_rowid) IS NOT typeof(OLD.function_run_rowid) OR CAST(NEW.function_run_rowid AS BLOB) IS NOT CAST(OLD.function_run_rowid AS BLOB)) OR
 (typeof(NEW.event_rowid) IS NOT typeof(OLD.event_rowid) OR CAST(NEW.event_rowid AS BLOB) IS NOT CAST(OLD.event_rowid AS BLOB)) OR
 (typeof(NEW.source_outbox_id) IS NOT typeof(OLD.source_outbox_id) OR CAST(NEW.source_outbox_id AS BLOB) IS NOT CAST(OLD.source_outbox_id AS BLOB)) OR
 (typeof(NEW.schedule_sha256) IS NOT typeof(OLD.schedule_sha256) OR CAST(NEW.schedule_sha256 AS BLOB) IS NOT CAST(OLD.schedule_sha256 AS BLOB)) OR
 (typeof(NEW.anchor_operation_id) IS NOT typeof(OLD.anchor_operation_id) OR CAST(NEW.anchor_operation_id AS BLOB) IS NOT CAST(OLD.anchor_operation_id AS BLOB)) OR
 (typeof(NEW.lane) IS NOT typeof(OLD.lane) OR CAST(NEW.lane AS BLOB) IS NOT CAST(OLD.lane AS BLOB)) OR
 (typeof(NEW.cause) IS NOT typeof(OLD.cause) OR CAST(NEW.cause AS BLOB) IS NOT CAST(OLD.cause AS BLOB)) OR
 (typeof(NEW.scheduled_at_ms) IS NOT typeof(OLD.scheduled_at_ms) OR CAST(NEW.scheduled_at_ms AS BLOB) IS NOT CAST(OLD.scheduled_at_ms AS BLOB)) OR
 (typeof(NEW.due_at_ms) IS NOT typeof(OLD.due_at_ms) OR CAST(NEW.due_at_ms AS BLOB) IS NOT CAST(OLD.due_at_ms AS BLOB))
 OR NOT ((OLD.state='scheduled' AND OLD.revision=0 AND NEW.state='claimed' AND NEW.revision=1) OR
 (OLD.state='claimed' AND OLD.revision=1 AND NEW.state IN ('settled','halted') AND NEW.revision=2
 AND NEW.claim_token IS OLD.claim_token AND NEW.claimed_at_ms IS OLD.claimed_at_ms AND NEW.claim_until_ms IS OLD.claim_until_ms))
BEGIN SELECT RAISE(ABORT,'runtime window transition or identity is immutable'); END;
CREATE TRIGGER native_runtime_no_delete BEFORE DELETE ON native_runtime_windows
BEGIN SELECT RAISE(ABORT,'runtime window must be retained'); END;
CREATE TRIGGER native_send_insert BEFORE INSERT ON native_send_claims
WHEN NEW.revision<>0
 OR EXISTS(SELECT 1 FROM native_send_claims s WHERE s.send_id=NEW.send_id OR (s.window_id=NEW.window_id AND s.slot=NEW.slot)
 OR (NEW.operation_id IS NOT NULL AND s.operation_id=NEW.operation_id))
 OR NEW.slot<>(SELECT coalesce(max(slot),0)+1 FROM native_send_claims WHERE window_id=NEW.window_id)
 OR NOT EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.window_id=NEW.window_id AND w.state='claimed'
 AND NEW.authorized_at_ms>=w.claimed_at_ms AND NEW.authorized_at_ms<w.claim_until_ms
 AND ((NEW.lane='sdk_http' AND w.lane='sdk_http' AND NEW.slot=1) OR
 (NEW.lane='native_effect' AND w.lane='coordination' AND EXISTS(SELECT 1 FROM native_operation_intents i
 WHERE i.operation_id=NEW.operation_id AND i.run_id IS w.run_id AND i.source_outbox_id IS w.source_outbox_id
 AND i.source_kind='schedule' AND i.schedule_sha256 IS w.schedule_sha256 AND i.state='pending' AND i.revision=0))))
BEGIN SELECT RAISE(ABORT,'invalid send claim identity, slot or journal'); END;
CREATE TRIGGER native_send_update BEFORE UPDATE ON native_send_claims
WHEN (typeof(NEW.send_id) IS NOT typeof(OLD.send_id) OR CAST(NEW.send_id AS BLOB) IS NOT CAST(OLD.send_id AS BLOB)) OR
 (typeof(NEW.window_id) IS NOT typeof(OLD.window_id) OR CAST(NEW.window_id AS BLOB) IS NOT CAST(OLD.window_id AS BLOB)) OR
 (typeof(NEW.slot) IS NOT typeof(OLD.slot) OR CAST(NEW.slot AS BLOB) IS NOT CAST(OLD.slot AS BLOB)) OR
 (typeof(NEW.lane) IS NOT typeof(OLD.lane) OR CAST(NEW.lane AS BLOB) IS NOT CAST(OLD.lane AS BLOB)) OR
 (typeof(NEW.operation_id) IS NOT typeof(OLD.operation_id) OR CAST(NEW.operation_id AS BLOB) IS NOT CAST(OLD.operation_id AS BLOB)) OR
 (typeof(NEW.descriptor) IS NOT typeof(OLD.descriptor) OR CAST(NEW.descriptor AS BLOB) IS NOT CAST(OLD.descriptor AS BLOB)) OR
 (typeof(NEW.descriptor_sha256) IS NOT typeof(OLD.descriptor_sha256) OR CAST(NEW.descriptor_sha256 AS BLOB) IS NOT CAST(OLD.descriptor_sha256 AS BLOB)) OR
 (typeof(NEW.authorized_at_ms) IS NOT typeof(OLD.authorized_at_ms) OR CAST(NEW.authorized_at_ms AS BLOB) IS NOT CAST(OLD.authorized_at_ms AS BLOB))
 OR OLD.revision<>0 OR NEW.revision<>1
BEGIN SELECT RAISE(ABORT,'send claim and observation are immutable'); END;
CREATE TRIGGER native_send_no_delete BEFORE DELETE ON native_send_claims
BEGIN SELECT RAISE(ABORT,'send claim must be retained'); END;
CREATE TRIGGER native_runtime_retain_native_run_status_delete BEFORE DELETE ON native_run_status
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.run_status_rowid=OLD.rowid) BEGIN SELECT RAISE(ABORT,'runtime linked physical row must be retained'); END;
CREATE TRIGGER native_runtime_retain_native_run_status_before_update BEFORE UPDATE ON native_run_status
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.run_status_rowid=OLD.rowid) AND ((typeof(NEW.rowid) IS NOT typeof(OLD.rowid) OR CAST(NEW.rowid AS BLOB) IS NOT CAST(OLD.rowid AS BLOB)) OR (typeof(NEW.run_id) IS NOT typeof(OLD.run_id) OR CAST(NEW.run_id AS BLOB) IS NOT CAST(OLD.run_id AS BLOB)) OR (typeof(NEW.function_id) IS NOT typeof(OLD.function_id) OR CAST(NEW.function_id AS BLOB) IS NOT CAST(OLD.function_id AS BLOB)) OR (typeof(NEW.event_internal_id) IS NOT typeof(OLD.event_internal_id) OR CAST(NEW.event_internal_id AS BLOB) IS NOT CAST(OLD.event_internal_id AS BLOB)) OR (typeof(NEW.created_at) IS NOT typeof(OLD.created_at) OR CAST(NEW.created_at AS BLOB) IS NOT CAST(OLD.created_at AS BLOB)))
BEGIN SELECT RAISE(ABORT,'runtime linked physical bytes are immutable'); END;
CREATE TRIGGER native_runtime_retain_native_run_status_after_insert AFTER INSERT ON native_run_status
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE (w.run_status_rowid=NEW.rowid OR w.run_id IS NEW.run_id) OR NOT EXISTS(SELECT 1 FROM native_run_status p WHERE p.rowid=w.run_status_rowid AND p.run_id IS w.run_id))
BEGIN SELECT RAISE(ABORT,'runtime physical replacement victim or duplicate'); END;
CREATE TRIGGER native_runtime_retain_native_run_status_after_update AFTER UPDATE ON native_run_status
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE ((w.run_status_rowid=NEW.rowid OR w.run_id IS NEW.run_id) AND w.run_status_rowid<>OLD.rowid) OR NOT EXISTS(SELECT 1 FROM native_run_status p WHERE p.rowid=w.run_status_rowid AND p.run_id IS w.run_id))
BEGIN SELECT RAISE(ABORT,'runtime physical replacement victim or duplicate'); END;
CREATE TRIGGER native_runtime_retain_function_runs_delete BEFORE DELETE ON function_runs
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.function_run_rowid=OLD.rowid) BEGIN SELECT RAISE(ABORT,'runtime linked physical row must be retained'); END;
CREATE TRIGGER native_runtime_retain_function_runs_before_update BEFORE UPDATE ON function_runs
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.function_run_rowid=OLD.rowid) AND ((typeof(NEW.rowid) IS NOT typeof(OLD.rowid) OR CAST(NEW.rowid AS BLOB) IS NOT CAST(OLD.rowid AS BLOB)) OR (typeof(NEW.run_id) IS NOT typeof(OLD.run_id) OR CAST(NEW.run_id AS BLOB) IS NOT CAST(OLD.run_id AS BLOB)) OR (typeof(NEW.run_started_at) IS NOT typeof(OLD.run_started_at) OR CAST(NEW.run_started_at AS BLOB) IS NOT CAST(OLD.run_started_at AS BLOB)) OR (typeof(NEW.function_id) IS NOT typeof(OLD.function_id) OR CAST(NEW.function_id AS BLOB) IS NOT CAST(OLD.function_id AS BLOB)) OR (typeof(NEW.function_version) IS NOT typeof(OLD.function_version) OR CAST(NEW.function_version AS BLOB) IS NOT CAST(OLD.function_version AS BLOB)) OR (typeof(NEW.trigger_type) IS NOT typeof(OLD.trigger_type) OR CAST(NEW.trigger_type AS BLOB) IS NOT CAST(OLD.trigger_type AS BLOB)) OR (typeof(NEW.event_id) IS NOT typeof(OLD.event_id) OR CAST(NEW.event_id AS BLOB) IS NOT CAST(OLD.event_id AS BLOB)) OR (typeof(NEW.batch_id) IS NOT typeof(OLD.batch_id) OR CAST(NEW.batch_id AS BLOB) IS NOT CAST(OLD.batch_id AS BLOB)) OR (typeof(NEW.original_run_id) IS NOT typeof(OLD.original_run_id) OR CAST(NEW.original_run_id AS BLOB) IS NOT CAST(OLD.original_run_id AS BLOB)) OR (typeof(NEW.cron) IS NOT typeof(OLD.cron) OR CAST(NEW.cron AS BLOB) IS NOT CAST(OLD.cron AS BLOB)) OR (typeof(NEW.workspace_id) IS NOT typeof(OLD.workspace_id) OR CAST(NEW.workspace_id AS BLOB) IS NOT CAST(OLD.workspace_id AS BLOB)))
BEGIN SELECT RAISE(ABORT,'runtime linked physical bytes are immutable'); END;
CREATE TRIGGER native_runtime_retain_function_runs_after_insert AFTER INSERT ON function_runs
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE (w.function_run_rowid=NEW.rowid OR w.run_id IS NEW.run_id) OR NOT EXISTS(SELECT 1 FROM function_runs p WHERE p.rowid=w.function_run_rowid AND p.run_id IS w.run_id))
BEGIN SELECT RAISE(ABORT,'runtime physical replacement victim or duplicate'); END;
CREATE TRIGGER native_runtime_retain_function_runs_after_update AFTER UPDATE ON function_runs
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE ((w.function_run_rowid=NEW.rowid OR w.run_id IS NEW.run_id) AND w.function_run_rowid<>OLD.rowid) OR NOT EXISTS(SELECT 1 FROM function_runs p WHERE p.rowid=w.function_run_rowid AND p.run_id IS w.run_id))
BEGIN SELECT RAISE(ABORT,'runtime physical replacement victim or duplicate'); END;
CREATE TRIGGER native_runtime_retain_events_delete BEFORE DELETE ON events
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.event_rowid=OLD.rowid) BEGIN SELECT RAISE(ABORT,'runtime linked physical row must be retained'); END;
CREATE TRIGGER native_runtime_retain_events_before_update BEFORE UPDATE ON events
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.event_rowid=OLD.rowid) AND ((typeof(NEW.rowid) IS NOT typeof(OLD.rowid) OR CAST(NEW.rowid AS BLOB) IS NOT CAST(OLD.rowid AS BLOB)) OR (typeof(NEW.internal_id) IS NOT typeof(OLD.internal_id) OR CAST(NEW.internal_id AS BLOB) IS NOT CAST(OLD.internal_id AS BLOB)) OR (typeof(NEW.account_id) IS NOT typeof(OLD.account_id) OR CAST(NEW.account_id AS BLOB) IS NOT CAST(OLD.account_id AS BLOB)) OR (typeof(NEW.workspace_id) IS NOT typeof(OLD.workspace_id) OR CAST(NEW.workspace_id AS BLOB) IS NOT CAST(OLD.workspace_id AS BLOB)) OR (typeof(NEW.source) IS NOT typeof(OLD.source) OR CAST(NEW.source AS BLOB) IS NOT CAST(OLD.source AS BLOB)) OR (typeof(NEW.source_id) IS NOT typeof(OLD.source_id) OR CAST(NEW.source_id AS BLOB) IS NOT CAST(OLD.source_id AS BLOB)) OR (typeof(NEW.received_at) IS NOT typeof(OLD.received_at) OR CAST(NEW.received_at AS BLOB) IS NOT CAST(OLD.received_at AS BLOB)) OR (typeof(NEW.event_id) IS NOT typeof(OLD.event_id) OR CAST(NEW.event_id AS BLOB) IS NOT CAST(OLD.event_id AS BLOB)) OR (typeof(NEW.event_name) IS NOT typeof(OLD.event_name) OR CAST(NEW.event_name AS BLOB) IS NOT CAST(OLD.event_name AS BLOB)) OR (typeof(NEW.event_data) IS NOT typeof(OLD.event_data) OR CAST(NEW.event_data AS BLOB) IS NOT CAST(OLD.event_data AS BLOB)) OR (typeof(NEW.event_user) IS NOT typeof(OLD.event_user) OR CAST(NEW.event_user AS BLOB) IS NOT CAST(OLD.event_user AS BLOB)) OR (typeof(NEW.event_v) IS NOT typeof(OLD.event_v) OR CAST(NEW.event_v AS BLOB) IS NOT CAST(OLD.event_v AS BLOB)) OR (typeof(NEW.event_ts) IS NOT typeof(OLD.event_ts) OR CAST(NEW.event_ts AS BLOB) IS NOT CAST(OLD.event_ts AS BLOB)))
BEGIN SELECT RAISE(ABORT,'runtime linked physical bytes are immutable'); END;
CREATE TRIGGER native_runtime_retain_events_after_insert AFTER INSERT ON events
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE (w.event_rowid=NEW.rowid OR (SELECT n.event_internal_id FROM native_run_status n WHERE n.rowid=w.run_status_rowid) IS NEW.internal_id) OR NOT EXISTS(SELECT 1 FROM events p WHERE p.rowid=w.event_rowid AND p.internal_id IS (SELECT n.event_internal_id FROM native_run_status n WHERE n.rowid=w.run_status_rowid)))
BEGIN SELECT RAISE(ABORT,'runtime physical replacement victim or duplicate'); END;
CREATE TRIGGER native_runtime_retain_events_after_update AFTER UPDATE ON events
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE ((w.event_rowid=NEW.rowid OR (SELECT n.event_internal_id FROM native_run_status n WHERE n.rowid=w.run_status_rowid) IS NEW.internal_id) AND w.event_rowid<>OLD.rowid) OR NOT EXISTS(SELECT 1 FROM events p WHERE p.rowid=w.event_rowid AND p.internal_id IS (SELECT n.event_internal_id FROM native_run_status n WHERE n.rowid=w.run_status_rowid)))
BEGIN SELECT RAISE(ABORT,'runtime physical replacement victim or duplicate'); END;
CREATE TRIGGER native_runtime_retain_native_outbox_delete BEFORE DELETE ON native_outbox
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.source_outbox_id=OLD.rowid) BEGIN SELECT RAISE(ABORT,'runtime linked physical row must be retained'); END;
CREATE TRIGGER native_runtime_retain_native_outbox_before_update BEFORE UPDATE ON native_outbox
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE w.source_outbox_id=OLD.rowid) AND ((typeof(NEW.rowid) IS NOT typeof(OLD.rowid) OR CAST(NEW.rowid AS BLOB) IS NOT CAST(OLD.rowid AS BLOB)) OR (typeof(NEW.id) IS NOT typeof(OLD.id) OR CAST(NEW.id AS BLOB) IS NOT CAST(OLD.id AS BLOB)) OR (typeof(NEW.account_id) IS NOT typeof(OLD.account_id) OR CAST(NEW.account_id AS BLOB) IS NOT CAST(OLD.account_id AS BLOB)) OR (typeof(NEW.workspace_id) IS NOT typeof(OLD.workspace_id) OR CAST(NEW.workspace_id AS BLOB) IS NOT CAST(OLD.workspace_id AS BLOB)) OR (typeof(NEW.dedupe_key) IS NOT typeof(OLD.dedupe_key) OR CAST(NEW.dedupe_key AS BLOB) IS NOT CAST(OLD.dedupe_key AS BLOB)) OR (typeof(NEW.kind) IS NOT typeof(OLD.kind) OR CAST(NEW.kind AS BLOB) IS NOT CAST(OLD.kind AS BLOB)) OR (typeof(NEW.payload) IS NOT typeof(OLD.payload) OR CAST(NEW.payload AS BLOB) IS NOT CAST(OLD.payload AS BLOB)) OR (typeof(NEW.prepared_payload) IS NOT typeof(OLD.prepared_payload) OR CAST(NEW.prepared_payload AS BLOB) IS NOT CAST(OLD.prepared_payload AS BLOB)) OR (typeof(NEW.prepared_sha256) IS NOT typeof(OLD.prepared_sha256) OR CAST(NEW.prepared_sha256 AS BLOB) IS NOT CAST(OLD.prepared_sha256 AS BLOB)))
BEGIN SELECT RAISE(ABORT,'runtime linked physical bytes are immutable'); END;
CREATE TRIGGER native_runtime_retain_native_outbox_after_insert AFTER INSERT ON native_outbox
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE (w.source_outbox_id=NEW.rowid OR w.source_outbox_id IS NEW.id) OR NOT EXISTS(SELECT 1 FROM native_outbox p WHERE p.rowid=w.source_outbox_id AND p.id IS w.source_outbox_id))
BEGIN SELECT RAISE(ABORT,'runtime physical replacement victim or duplicate'); END;
CREATE TRIGGER native_runtime_retain_native_outbox_after_update AFTER UPDATE ON native_outbox
WHEN EXISTS(SELECT 1 FROM native_runtime_windows w WHERE ((w.source_outbox_id=NEW.rowid OR w.source_outbox_id IS NEW.id) AND w.source_outbox_id<>OLD.rowid) OR NOT EXISTS(SELECT 1 FROM native_outbox p WHERE p.rowid=w.source_outbox_id AND p.id IS w.source_outbox_id))
BEGIN SELECT RAISE(ABORT,'runtime physical replacement victim or duplicate'); END;
