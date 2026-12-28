-- A run is held by its placement, and no event is a row any more.

-- marks are the changes of the state of a run in order, and what was left out of its output when that could not be kept. The output itself
-- is in the object store, in pieces.
ALTER TABLE gleipnir_runs ADD COLUMN marks TEXT NOT NULL DEFAULT '[]';

-- copy is the process that speaks for a member that lives inside `gleipnir follow`.
ALTER TABLE gleipnir_members ADD COLUMN copy TEXT;

-- cut_off_at is the last call of the process that had the run, when another one speaks for the member since.
ALTER TABLE gleipnir_placements ADD COLUMN cut_off_at INTEGER;

UPDATE gleipnir_runs SET marks = (SELECT json_group_array(json_object('position', position, 'at', happened_at, 'state', state, 'cause', cause))
  FROM (SELECT position, happened_at, state, cause FROM gleipnir_events WHERE run_id = gleipnir_runs.id AND type = 'state' ORDER BY position));

-- Nobody has these runs under a number, so nobody can report for them. A cluster has the others.
UPDATE gleipnir_runs SET marks = json_insert(marks, '$[#]', json_object(
    'position', (SELECT MAX(position) + 1 FROM gleipnir_events WHERE run_id = gleipnir_runs.id), 'at', updated_at, 'state', 'interrupted',
    'cause', 'The part of the runner that watched the run was lost, and the end of the run with it.')),
  state = 'interrupted', cause = 'The part of the runner that watched the run was lost, and the end of the run with it.', ended_at = updated_at
  WHERE follower IS NOT NULL AND state NOT IN ('completed', 'failed', 'interrupted')
    AND NOT EXISTS (SELECT 1 FROM gleipnir_placements p WHERE p.tenant_id = gleipnir_runs.tenant_id AND p.run_id = gleipnir_runs.id);

DELETE FROM gleipnir_events WHERE type = 'state';

-- What is left is output. `gleipnir follow` moves it into the object store, which a migration cannot reach, and empties this table.
ALTER TABLE gleipnir_events RENAME TO gleipnir_unmoved;

DROP TABLE gleipnir_followers;

ALTER TABLE gleipnir_runs DROP COLUMN follower;
