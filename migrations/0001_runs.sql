-- The tables of Gleipnir. Every moment is in integer milliseconds.

CREATE TABLE gleipnir_places (id TEXT PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL, default_level TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, UNIQUE (tenant_id, name)) STRICT;

-- follower is the copy of `gleipnir follow` that drives the run; it alone moves the run on.
CREATE TABLE gleipnir_runs (id TEXT PRIMARY KEY, owner TEXT NOT NULL, kind TEXT NOT NULL, level TEXT NOT NULL, image TEXT NOT NULL, command TEXT NOT NULL,
  limits TEXT NOT NULL, place TEXT NOT NULL, state TEXT NOT NULL, cause TEXT, follower TEXT, idempotency_key TEXT NOT NULL, request_hash TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, stop_asked_at INTEGER, ended_at INTEGER,
  UNIQUE (tenant_id, owner, idempotency_key)) STRICT;

CREATE INDEX gleipnir_runs_owner ON gleipnir_runs (tenant_id, owner, created_at, id);

CREATE INDEX gleipnir_runs_state ON gleipnir_runs (tenant_id, state, created_at, id);

-- position numbers the events of one run from 1 without a hole.
CREATE TABLE gleipnir_events (run_id TEXT NOT NULL, position INTEGER NOT NULL, happened_at INTEGER NOT NULL, type TEXT NOT NULL,
  state TEXT, cause TEXT, stream TEXT, data BLOB, bytes INTEGER, PRIMARY KEY (run_id, position)) STRICT;

CREATE TABLE gleipnir_followers (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, seen_at INTEGER NOT NULL) STRICT;
