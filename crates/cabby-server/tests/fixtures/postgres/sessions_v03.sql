INSERT INTO "public"."cabby_sessions" (sid, data, expires_at_ms) VALUES ($1, $2, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint + $3)
ON CONFLICT (sid) DO UPDATE SET data = EXCLUDED.data, expires_at_ms = EXCLUDED.expires_at_ms;

SELECT data FROM "public"."cabby_sessions" WHERE sid = $1 AND expires_at_ms > (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint;
