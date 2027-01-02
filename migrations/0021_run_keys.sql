-- given_keys are the keys that the create of a run gave it or passed on: where each may go, and never a value. key_values are their sealed
-- values. They are there only for the run that gave them, and go in the write that ends it.
ALTER TABLE gleipnir_runs ADD COLUMN given_keys TEXT NOT NULL DEFAULT '[]';
ALTER TABLE gleipnir_runs ADD COLUMN key_values TEXT;
