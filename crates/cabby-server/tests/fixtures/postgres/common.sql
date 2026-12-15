CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_meta" (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_pubsub_overflow" (
  id         BIGSERIAL PRIMARY KEY,
  payload    TEXT NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS "cabby_pubsub_overflow_expires_at" ON "public"."cabby_pubsub_overflow" (expires_at);

CREATE TABLE IF NOT EXISTS "public"."cabby_broadcasts" (
  id         BIGSERIAL PRIMARY KEY,
  payload    TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION "public"."cabby_broadcasts_notify"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('cabby_internal_in', '');
  RETURN NULL;
END
$$;

CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_history" (
  stream TEXT NOT NULL,
  seq    BIGINT NOT NULL,
  ts_sec BIGINT NOT NULL,
  data   TEXT NOT NULL,
  PRIMARY KEY (stream, seq)
);

CREATE INDEX IF NOT EXISTS "cabby_history_ts_sec" ON "public"."cabby_history" (ts_sec);

CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_sessions" (
  sid           TEXT PRIMARY KEY,
  data          BYTEA NOT NULL,
  expires_at_ms BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS "cabby_sessions_expires_at_ms" ON "public"."cabby_sessions" (expires_at_ms);

INSERT INTO "public"."cabby_meta" (key, value) VALUES ('schema_version', '1') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
