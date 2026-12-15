CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_streams" (
  stream       TEXT PRIMARY KEY,
  max_seq      BIGINT NOT NULL,
  deadline_sec BIGINT NOT NULL,
  last_ts_sec  BIGINT NOT NULL,
  epoch        TEXT
);
