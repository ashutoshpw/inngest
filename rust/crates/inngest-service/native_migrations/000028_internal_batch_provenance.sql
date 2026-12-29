-- Keep the terminal provenance of generated deferred events while an
-- EventBatch is open. Public intake items leave this nullable field empty.
ALTER TABLE native_batch_items ADD COLUMN source_provenance TEXT;
