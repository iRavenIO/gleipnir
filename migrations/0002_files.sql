-- What goes into a run and what comes out. The bytes are in the object store under runs/<id>/, except short output.

ALTER TABLE gleipnir_runs ADD COLUMN inputs TEXT NOT NULL DEFAULT '{}';

ALTER TABLE gleipnir_runs ADD COLUMN outputs TEXT NOT NULL DEFAULT '[]';

-- files_removed_at is when the files of an ended run were removed from the object store.
ALTER TABLE gleipnir_runs ADD COLUMN files_removed_at INTEGER;

CREATE INDEX gleipnir_runs_files ON gleipnir_runs (tenant_id, ended_at) WHERE files_removed_at IS NULL;

-- in_store is 1 when the bytes of the event are in the object store; the column bytes then holds their number.
ALTER TABLE gleipnir_events ADD COLUMN in_store INTEGER;

-- The parts of one input follow each other without a hole.
CREATE TABLE gleipnir_input_parts (run_id TEXT NOT NULL, input TEXT NOT NULL, position INTEGER NOT NULL, bytes INTEGER NOT NULL,
  sha256 TEXT NOT NULL, object TEXT NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY (run_id, input, position)) STRICT;

CREATE TABLE gleipnir_results (run_id TEXT NOT NULL, number INTEGER NOT NULL, name TEXT NOT NULL, bytes INTEGER NOT NULL,
  sha384 TEXT NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY (run_id, number)) STRICT;
