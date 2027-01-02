-- The name of an owner's namespace on the clusters. It is random and is never used twice, and it is all that a cluster learns of an owner.
CREATE TABLE gleipnir_owners (tenant_id TEXT NOT NULL, owner TEXT NOT NULL, space TEXT NOT NULL UNIQUE, created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, owner)) STRICT;
