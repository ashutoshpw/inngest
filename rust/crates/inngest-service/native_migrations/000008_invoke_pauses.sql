-- step.invoke pauses share native_pauses with step.waitForEvent. Go records
-- the opcode on state.Pause; an InvokeFunction pause resumes with the
-- function.finished result or error (Pause.GetResumeData) and times out with
-- an InngestInvokeTimeoutError instead of null.
ALTER TABLE native_pauses ADD COLUMN opcode TEXT NOT NULL DEFAULT 'WaitForEvent'
    CHECK (opcode IN ('WaitForEvent', 'InvokeFunction'));
