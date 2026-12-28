-- What the controllers of the clusters take, and the copy of what they placed.

-- taken_by names the call that took the run out of the queue. bound lists the members that the run may go to; an empty list means any.
ALTER TABLE gleipnir_runs ADD COLUMN taken_by TEXT;

ALTER TABLE gleipnir_runs ADD COLUMN taken_at INTEGER;

-- turn orders the runs of one call: the runs of owners in turns.
ALTER TABLE gleipnir_runs ADD COLUMN turn INTEGER;

ALTER TABLE gleipnir_runs ADD COLUMN bound TEXT NOT NULL DEFAULT '[]';

CREATE INDEX gleipnir_runs_taken ON gleipnir_runs (tenant_id, taken_by) WHERE taken_by IS NOT NULL;

-- One row: the highest round and term of a leader that was answered, and since when a higher one is counted (seen_at). lived_at is the last
-- moment at which a leader was answered, 0 when nobody knows. life names this database until it is put back once, and takes counts the calls to
-- take in that life; last_take is the id of the last one. restored_from is there while the database is one that was put back and that no leader
-- has brought up: it knows nothing later than that moment.
CREATE TABLE gleipnir_leading (tenant_id TEXT PRIMARY KEY, round INTEGER NOT NULL, term INTEGER NOT NULL, seen_at INTEGER NOT NULL,
  lived_at INTEGER NOT NULL, leader TEXT NOT NULL, went_back INTEGER NOT NULL, life TEXT NOT NULL, takes INTEGER NOT NULL,
  last_take TEXT NOT NULL, restored_from INTEGER, restored_at INTEGER) STRICT;

-- round and position are the number of the placement. state is placed, ended or lost.
CREATE TABLE gleipnir_placements (tenant_id TEXT NOT NULL, round INTEGER NOT NULL, position INTEGER NOT NULL, run_id TEXT NOT NULL,
  member_id TEXT NOT NULL, state TEXT NOT NULL, placed_at INTEGER NOT NULL, needs_at INTEGER, started_at INTEGER, ended_at INTEGER,
  PRIMARY KEY (tenant_id, round, position), UNIQUE (tenant_id, run_id)) STRICT;

CREATE INDEX gleipnir_placements_member ON gleipnir_placements (tenant_id, member_id, state);

-- What a member says of itself in its calls. None of it moves the row of gleipnir_leading.
ALTER TABLE gleipnir_members ADD COLUMN free INTEGER;

ALTER TABLE gleipnir_members ADD COLUMN round INTEGER;

ALTER TABLE gleipnir_members ADD COLUMN term INTEGER;

ALTER TABLE gleipnir_members ADD COLUMN list_version INTEGER;

ALTER TABLE gleipnir_members ADD COLUMN log_head INTEGER;

ALTER TABLE gleipnir_members ADD COLUMN checked TEXT;

-- alarm is the last thing the member did that no honest controller does.
ALTER TABLE gleipnir_members ADD COLUMN alarm TEXT;

ALTER TABLE gleipnir_members ADD COLUMN alarm_at INTEGER;
