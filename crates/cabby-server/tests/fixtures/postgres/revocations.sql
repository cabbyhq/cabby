CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_revocations" (
  identifiers_sha256 TEXT PRIMARY KEY,
  revoked_at         BIGINT NOT NULL,
  expires_at_ms      BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS "cabby_revocations_expires_at_ms" ON "public"."cabby_revocations" (expires_at_ms);
