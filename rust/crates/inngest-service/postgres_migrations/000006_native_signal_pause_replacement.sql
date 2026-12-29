-- A replaced waitForSignal stays pending until its timeout but can no longer
-- be resumed. Clearing signal_id makes it unavailable to the signal lookup.
ALTER TABLE native_pauses DROP CONSTRAINT native_pauses_check1;
ALTER TABLE native_pauses
    ADD CONSTRAINT native_pauses_signal_shape CHECK (
        (opcode = 'WaitForSignal' AND event_name IS NULL)
        OR (opcode <> 'WaitForSignal' AND signal_id IS NULL AND event_name IS NOT NULL)
    );
