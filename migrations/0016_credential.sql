-- scopes are what the program of a run may do in the installation, and credential the sealed token for it. The token is there only for a
-- run with scopes, and goes when the run has ended.
ALTER TABLE gleipnir_runs ADD COLUMN scopes TEXT NOT NULL DEFAULT '[]';
ALTER TABLE gleipnir_runs ADD COLUMN credential TEXT;
ALTER TABLE gleipnir_runs ADD COLUMN credential_ends_at INTEGER;

CREATE INDEX gleipnir_runs_credential ON gleipnir_runs (tenant_id, credential_ends_at) WHERE credential_ends_at IS NOT NULL;
