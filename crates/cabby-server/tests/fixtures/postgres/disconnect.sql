INSERT INTO "public"."cabby_revocations" AS r (identifiers_sha256, revoked_at, expires_at_ms) VALUES ($1, $2, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint + $3)
ON CONFLICT (identifiers_sha256) DO UPDATE SET
  revoked_at = CASE WHEN r.expires_at_ms > (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint THEN GREATEST(r.revoked_at, EXCLUDED.revoked_at)
                    ELSE EXCLUDED.revoked_at END,
  expires_at_ms = EXCLUDED.expires_at_ms;

SELECT revoked_at FROM "public"."cabby_revocations" WHERE identifiers_sha256 = $1 AND expires_at_ms > (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint;
