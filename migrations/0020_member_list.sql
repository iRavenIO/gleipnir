-- The signed list of the members, with the key that signs it. Only the service follow can open that key.
-- The tables of the package that keeps it: keeper.Tables of Odin with the prefix gleipnir_.
CREATE TABLE gleipnir_signing_key (
  id TEXT PRIMARY KEY, epoch INTEGER NOT NULL UNIQUE CHECK (epoch > 0), kid TEXT NOT NULL UNIQUE,
  public_jwk TEXT NOT NULL, sealed_private TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('live','kept','ended')),
  made_at INTEGER NOT NULL, ended_at INTEGER
) STRICT;
CREATE UNIQUE INDEX gleipnir_signing_key_live ON gleipnir_signing_key (state) WHERE state = 'live';

CREATE TABLE gleipnir_epoch (
  epoch INTEGER PRIMARY KEY, reason TEXT NOT NULL CHECK (reason IN ('first','changed','stolen','lost','restored')),
  statement TEXT NOT NULL, at INTEGER NOT NULL, actor TEXT NOT NULL, request TEXT UNIQUE
) STRICT;

CREATE TABLE gleipnir_state (
  name TEXT PRIMARY KEY, epoch INTEGER NOT NULL, seq INTEGER NOT NULL CHECK (seq >= 0)
) STRICT;

-- The newest list that was signed, and the public half of its key.
CREATE TABLE gleipnir_member_list (tenant_id TEXT PRIMARY KEY, version INTEGER NOT NULL, changes INTEGER NOT NULL, digest TEXT NOT NULL,
  signed_at INTEGER NOT NULL, document TEXT NOT NULL, key TEXT NOT NULL) STRICT;

-- The token of each member for its calls to other controllers. key_hash is that of the public key that it is for.
CREATE TABLE gleipnir_member_tokens (member_id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, key_hash TEXT NOT NULL, signed_at INTEGER NOT NULL,
  list_key TEXT NOT NULL, document TEXT NOT NULL, key TEXT NOT NULL) STRICT;

-- The newest version of the signed list that the member had. A higher one than the list here says that this database was put back.
ALTER TABLE gleipnir_members ADD COLUMN list_seen INTEGER NOT NULL DEFAULT 0;

-- A new public key that the member asks for, signed with the one it has. An administrator has not signed it yet.
ALTER TABLE gleipnir_members ADD COLUMN next_key TEXT;

ALTER TABLE gleipnir_members ADD COLUMN next_key_signature TEXT;
