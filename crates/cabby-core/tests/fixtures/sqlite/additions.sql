CREATE TABLE IF NOT EXISTS revocations (
  identifiers_sha256 TEXT    PRIMARY KEY,
  revoked_at         INTEGER NOT NULL,  -- unix microseconds
  expires_at_ms      INTEGER NOT NULL   -- unix milliseconds
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS revocations_expires ON revocations (expires_at_ms);
