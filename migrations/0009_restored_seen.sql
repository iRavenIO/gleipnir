-- The count with which the leader began the restore that is open. Another one, or a higher one, says that this restore came to its end once, and
-- that the database is a backup from the middle of it.
ALTER TABLE gleipnir_leading ADD COLUMN restored_life TEXT NOT NULL DEFAULT '';

ALTER TABLE gleipnir_leading ADD COLUMN restored_takes INTEGER NOT NULL DEFAULT 0;
