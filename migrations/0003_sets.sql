-- A set is a group of runs of one folder: its plan, and one for each line of the plan.

-- adapters are the names of the images that a place offers for the runs of a set.
ALTER TABLE gleipnir_places ADD COLUMN adapters TEXT NOT NULL DEFAULT '[]';

-- exit_status is there when the command of the run ended by itself.
ALTER TABLE gleipnir_runs ADD COLUMN exit_status INTEGER;

CREATE TABLE gleipnir_sets (id TEXT PRIMARY KEY, owner TEXT NOT NULL, kind TEXT NOT NULL, adapter TEXT NOT NULL, scenario TEXT NOT NULL,
  level TEXT NOT NULL, limits TEXT NOT NULL, inputs TEXT NOT NULL, place TEXT NOT NULL, state TEXT NOT NULL, cause TEXT,
  idempotency_key TEXT NOT NULL, request_hash TEXT NOT NULL, tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
  stop_asked_at INTEGER, ended_at INTEGER, files_removed_at INTEGER, UNIQUE (tenant_id, owner, idempotency_key)) STRICT;

CREATE INDEX gleipnir_sets_state ON gleipnir_sets (tenant_id, state, id);

CREATE INDEX gleipnir_sets_files ON gleipnir_sets (tenant_id, ended_at) WHERE files_removed_at IS NULL;

-- number 0 is the plan itself, and the lines follow in its order. A line that is running has a run, or gets it at once.
CREATE TABLE gleipnir_lines (set_id TEXT NOT NULL, number INTEGER NOT NULL, name TEXT NOT NULL, command TEXT NOT NULL, state TEXT NOT NULL,
  cause TEXT, run_id TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (set_id, number)) STRICT;
