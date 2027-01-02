-- calls are those that left the run, calls_refused those that the gateway refused, as its member told. calls_read is the record of the log
-- of the cluster up to which they are counted, and calls_seal the hash of the last seal under that log once it was read to its end.
ALTER TABLE gleipnir_runs ADD COLUMN calls INTEGER NOT NULL DEFAULT 0;

ALTER TABLE gleipnir_runs ADD COLUMN calls_refused INTEGER NOT NULL DEFAULT 0;

ALTER TABLE gleipnir_runs ADD COLUMN calls_read INTEGER NOT NULL DEFAULT 0;

ALTER TABLE gleipnir_runs ADD COLUMN calls_seal TEXT;

-- Calls of one minute that the ledger does not have yet. A row goes when it is recorded.
CREATE TABLE gleipnir_calls (tenant_id TEXT NOT NULL, run_id TEXT NOT NULL, read INTEGER NOT NULL, number INTEGER NOT NULL,
  minute INTEGER NOT NULL, host TEXT NOT NULL, refused INTEGER NOT NULL, rule TEXT NOT NULL, count INTEGER NOT NULL, failed INTEGER NOT NULL,
  bytes_up INTEGER NOT NULL, bytes_down INTEGER NOT NULL, PRIMARY KEY (tenant_id, run_id, read, number)) STRICT;

-- The end of a run is recorded in the ledger too. What ended before this file is not.
ALTER TABLE gleipnir_runs ADD COLUMN end_recorded_at INTEGER;

UPDATE gleipnir_runs SET end_recorded_at = ended_at WHERE ended_at IS NOT NULL;

CREATE INDEX gleipnir_runs_end_unrecorded ON gleipnir_runs (tenant_id, ended_at, id) WHERE end_recorded_at IS NULL AND ended_at IS NOT NULL;
