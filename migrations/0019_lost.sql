-- late is how a run that the clusters had given up ended after all, as JSON. contact_at is, for a placement that is lost, the last moment at
-- which the member can have heard from its leader.
ALTER TABLE gleipnir_runs ADD COLUMN late TEXT;
ALTER TABLE gleipnir_placements ADD COLUMN contact_at INTEGER;
