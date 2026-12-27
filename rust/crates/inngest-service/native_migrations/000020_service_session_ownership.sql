-- A direct native keyspace is bound to the SQLite store, not its path. This
-- singleton is created only by an explicit direct-mode startup and remains
-- stable through renames, bind mounts, and process restarts.
CREATE TABLE native_direct_store (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    store_id TEXT NOT NULL UNIQUE
        CHECK (typeof(store_id) = 'text' AND length(store_id) = 36
               AND store_id = lower(store_id)
               AND store_id NOT GLOB '*[^0-9a-f-]*'
               AND substr(store_id, 9, 1) = '-'
               AND substr(store_id, 14, 1) = '-'
               AND substr(store_id, 19, 1) = '-'
               AND substr(store_id, 24, 1) = '-'),
    created_at_ms INTEGER NOT NULL CHECK (typeof(created_at_ms) = 'integer' AND created_at_ms >= 0)
);

CREATE TRIGGER native_direct_store_identity_immutable
BEFORE UPDATE ON native_direct_store
BEGIN
    SELECT RAISE(ABORT, 'direct store identity is immutable');
END;

CREATE TRIGGER native_direct_store_no_delete
BEFORE DELETE ON native_direct_store
BEGIN
    SELECT RAISE(ABORT, 'direct store identity is durable');
END;

-- Service mode is selected in an immediate transaction before any worker or
-- dispatcher starts. Same-mode sessions can coexist; cross-mode startup
-- expires stale leases and rejects any still-live opposite owner.
CREATE TABLE native_service_sessions (
    session_id TEXT PRIMARY KEY NOT NULL
        CHECK (typeof(session_id) = 'text' AND length(session_id) = 36
               AND session_id = lower(session_id)
               AND session_id NOT GLOB '*[^0-9a-f-]*'
               AND substr(session_id, 9, 1) = '-'
               AND substr(session_id, 14, 1) = '-'
               AND substr(session_id, 19, 1) = '-'
               AND substr(session_id, 24, 1) = '-'),
    mode TEXT NOT NULL CHECK (mode IN ('legacy', 'direct')),
    lease_until_ms INTEGER NOT NULL CHECK (typeof(lease_until_ms) = 'integer' AND lease_until_ms >= 0),
    created_at_ms INTEGER NOT NULL CHECK (typeof(created_at_ms) = 'integer' AND created_at_ms >= 0)
);
CREATE INDEX native_service_sessions_mode_lease
    ON native_service_sessions (mode, lease_until_ms);

CREATE TRIGGER native_service_session_identity_immutable
BEFORE UPDATE ON native_service_sessions
WHEN NEW.session_id IS NOT OLD.session_id
  OR NEW.mode IS NOT OLD.mode
  OR NEW.created_at_ms IS NOT OLD.created_at_ms
BEGIN
    SELECT RAISE(ABORT, 'service session owner identity is immutable');
END;
