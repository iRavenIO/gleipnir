-- moved_at is when output of an older release was last moved into the object store. The files of the run are not removed soon after it, since
-- another copy may still be writing the same.
ALTER TABLE gleipnir_runs ADD COLUMN moved_at INTEGER;
