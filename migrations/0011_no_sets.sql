-- There are no sets any more. A run that belonged to one stays as a run of its owner. Its files lay in the folder of the set,
-- where nothing looks now, so nothing names them either. The folder `sets/` of the object store can be deleted by hand.
DELETE FROM gleipnir_results WHERE run_id IN (SELECT id FROM gleipnir_runs WHERE set_id IS NOT NULL);
DELETE FROM gleipnir_input_parts WHERE run_id IN (SELECT id FROM gleipnir_runs WHERE set_id IS NOT NULL);
DELETE FROM gleipnir_input_parts WHERE run_id IN (SELECT id FROM gleipnir_sets);
DELETE FROM gleipnir_unmoved WHERE run_id IN (SELECT id FROM gleipnir_runs WHERE set_id IS NOT NULL);

DROP INDEX gleipnir_runs_set;
ALTER TABLE gleipnir_runs DROP COLUMN set_id;
ALTER TABLE gleipnir_runs DROP COLUMN number;

DROP TABLE gleipnir_lines;
DROP TABLE gleipnir_sets;

-- These were the images that a member offered for the runs of a set.
ALTER TABLE gleipnir_members DROP COLUMN adapters;
