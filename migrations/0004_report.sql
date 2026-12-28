-- Each run of a set names its set and its number in the set, since it follows the set: its files are those of the set and
-- stay as long, and the run of the report gets the results of the others.
ALTER TABLE gleipnir_runs ADD COLUMN set_id TEXT;
ALTER TABLE gleipnir_runs ADD COLUMN number INTEGER;

CREATE INDEX gleipnir_runs_set ON gleipnir_runs (set_id) WHERE set_id IS NOT NULL;

ALTER TABLE gleipnir_lines ADD COLUMN outputs TEXT NOT NULL DEFAULT '[]';
