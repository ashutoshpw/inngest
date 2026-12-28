-- Persist the global/resource recovery fence used by native schedule claims.
-- This mirrors SQLite's offline-repair-only recovery block contract.
CREATE TABLE native_recovery_blocks (
    resource_key TEXT PRIMARY KEY NOT NULL CHECK (length(resource_key) > 0),
    reason TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE FUNCTION native_recovery_blocks_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'native recovery blocks require offline repair';
END;
$$;

CREATE TRIGGER native_recovery_blocks_immutable
    BEFORE UPDATE ON native_recovery_blocks
    FOR EACH ROW EXECUTE FUNCTION native_recovery_blocks_guard();

CREATE TRIGGER native_recovery_blocks_no_delete
    BEFORE DELETE ON native_recovery_blocks
    FOR EACH ROW EXECUTE FUNCTION native_recovery_blocks_guard();
