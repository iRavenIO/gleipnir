-- parent is the run that started this one with its own credential. stop_cause is the sentence for the end of a run that somebody asked to stop;
-- null in a row of an older release, where its owner did.
ALTER TABLE gleipnir_runs ADD COLUMN parent TEXT;

ALTER TABLE gleipnir_runs ADD COLUMN stop_cause TEXT;

CREATE INDEX gleipnir_runs_children ON gleipnir_runs (tenant_id, parent, created_at, id) WHERE parent IS NOT NULL;

CREATE INDEX gleipnir_runs_children_open ON gleipnir_runs (tenant_id, parent) WHERE parent IS NOT NULL AND ended_at IS NULL AND stop_asked_at IS NULL;
