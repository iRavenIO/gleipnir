-- origin says for what a program started the run. It is an object in JSON, with the name of the program, and null for every other run.
ALTER TABLE gleipnir_runs ADD COLUMN origin TEXT;

-- An origin has its one run, or it is closed.
CREATE TABLE gleipnir_origins (tenant_id TEXT NOT NULL, product TEXT NOT NULL, id TEXT NOT NULL, run_id TEXT, closed_at INTEGER,
  PRIMARY KEY (tenant_id, product, id), CHECK ((run_id IS NULL) <> (closed_at IS NULL))) STRICT;

CREATE INDEX gleipnir_origins_closed ON gleipnir_origins (tenant_id, closed_at) WHERE closed_at IS NOT NULL;
