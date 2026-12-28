-- A place where runs go is a member: a cluster whose controller joined, or the one for tests.
-- No row holds a credential of a cluster. key_hash is that of the key by which a controller names itself here.
CREATE TABLE gleipnir_members (id TEXT PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL, state TEXT NOT NULL, address TEXT NOT NULL,
  vote INTEGER NOT NULL, public_key TEXT NOT NULL, core_pin TEXT NOT NULL, tags_measured TEXT NOT NULL, tags_stated TEXT NOT NULL,
  tags_granted TEXT NOT NULL, protocol INTEGER NOT NULL, version TEXT NOT NULL, key_hash TEXT, last_call INTEGER, default_level TEXT NOT NULL,
  adapters TEXT NOT NULL, tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, UNIQUE (tenant_id, name)) STRICT;

CREATE UNIQUE INDEX gleipnir_members_key ON gleipnir_members (key_hash) WHERE key_hash IS NOT NULL;

INSERT INTO gleipnir_members (id, kind, name, state, address, vote, public_key, core_pin, tags_measured, tags_stated, tags_granted, protocol, version,
  default_level, adapters, tenant_id, created_at, updated_at)
  SELECT 'mem_' || substr(id, 5), kind, name, 'active', '', 0, '', '[]', '[]', '[]', '[]', 0, '', default_level, adapters, tenant_id, created_at, updated_at
  FROM gleipnir_places;

UPDATE gleipnir_runs SET place = 'mem_' || substr(place, 5) WHERE place LIKE 'plc@_%' ESCAPE '@';

UPDATE gleipnir_sets SET place = 'mem_' || substr(place, 5) WHERE place LIKE 'plc@_%' ESCAPE '@';

DROP TABLE gleipnir_places;

-- A word lets one controller join, once.
CREATE TABLE gleipnir_member_words (hash TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, made_by TEXT NOT NULL, created_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL, used_at INTEGER, member_id TEXT) STRICT;

-- Every change of the members as an administrator signed it, byte for byte. The rows of gleipnir_members are only a copy of
-- what these say.
CREATE TABLE gleipnir_member_changes (tenant_id TEXT NOT NULL, version INTEGER NOT NULL, change TEXT NOT NULL, key TEXT NOT NULL,
  signature TEXT NOT NULL, made_by TEXT NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, version)) STRICT;
