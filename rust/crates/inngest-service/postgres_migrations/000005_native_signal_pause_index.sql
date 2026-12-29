-- One pending legacy waitForSignal per signal ID. Transaction-scoped advisory
-- locking in the writer gives clear conflict/replace outcomes; this index is
-- the durable cross-process invariant and protects direct SQL writers too.
CREATE UNIQUE INDEX native_pauses_pending_signal_unique
    ON native_pauses (signal_id)
    WHERE signal_id IS NOT NULL AND state = 'pending';
