-- The row of a run is also the note that its events are still to be sent. What happened before this file is told to nobody.
ALTER TABLE gleipnir_runs ADD COLUMN start_told_at INTEGER;

ALTER TABLE gleipnir_runs ADD COLUMN end_told_at INTEGER;

UPDATE gleipnir_runs SET start_told_at = updated_at WHERE instr(marks, '"state":"running"') > 0;

UPDATE gleipnir_runs SET end_told_at = ended_at WHERE ended_at IS NOT NULL;

CREATE INDEX gleipnir_runs_start_untold ON gleipnir_runs (tenant_id, created_at, id) WHERE start_told_at IS NULL AND instr(marks, '"state":"running"') > 0;

CREATE INDEX gleipnir_runs_end_untold ON gleipnir_runs (tenant_id, ended_at, id) WHERE end_told_at IS NULL AND ended_at IS NOT NULL;
