-- One row per stream ever written, so a quiet stream keeps its offsets after
-- its entries expire (the memory broker keeps a stream for 10 x history_ttl).
CREATE TABLE streams (
  stream   TEXT PRIMARY KEY,
  max_seq  INTEGER NOT NULL,
  deadline INTEGER NOT NULL   -- unix seconds
) WITHOUT ROWID;
CREATE INDEX streams_deadline ON streams (deadline);

-- Rowid tables: payloads can be large.
CREATE TABLE history (
  stream TEXT    NOT NULL,
  seq    INTEGER NOT NULL,  -- the stream offset ('offset' is an SQL keyword)
  ts     INTEGER NOT NULL,  -- unix seconds
  data   TEXT    NOT NULL
);
CREATE UNIQUE INDEX history_stream_seq ON history (stream, seq);
CREATE INDEX history_ts ON history (ts);

CREATE TABLE sessions (
  sid           TEXT    PRIMARY KEY,
  data          BLOB    NOT NULL,  -- the Cacheable bytes commit_session receives
  expires_at_ms INTEGER NOT NULL   -- unix milliseconds
);
CREATE INDEX sessions_expires ON sessions (expires_at_ms);
