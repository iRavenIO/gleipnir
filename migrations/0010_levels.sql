-- level_asked is the level that the run asked for; empty in a row of an older release, where it is that of level. level_lowered_by is the
-- administrator who allowed a place to serve the run at a lower one.
ALTER TABLE gleipnir_runs ADD COLUMN level_asked TEXT NOT NULL DEFAULT '';

ALTER TABLE gleipnir_runs ADD COLUMN level_lowered_by TEXT;

-- The levels that a place offers, and the level at which it serves a run that asks for a higher one: empty for none. Both are copies of what the
-- signed changes say. serve_below_by is who sent the change that set serve_below. default_level is no longer read.
ALTER TABLE gleipnir_members ADD COLUMN levels TEXT NOT NULL DEFAULT '["normal"]';

ALTER TABLE gleipnir_members ADD COLUMN serve_below TEXT NOT NULL DEFAULT '';

ALTER TABLE gleipnir_members ADD COLUMN serve_below_by TEXT;
