WITH clock AS (SELECT EXTRACT(EPOCH FROM clock_timestamp())::bigint AS now),
next_seq AS (
  INSERT INTO "public"."cabby_streams" AS s (stream, max_seq, deadline_sec, last_ts_sec, epoch)
  SELECT $1, 1, clock.now + $3, clock.now, $4 FROM clock
  ON CONFLICT (stream) DO UPDATE SET max_seq = s.max_seq + 1,
    deadline_sec = GREATEST(s.deadline_sec, EXCLUDED.deadline_sec),
    last_ts_sec = GREATEST(s.last_ts_sec, EXCLUDED.last_ts_sec)
  RETURNING max_seq, last_ts_sec, epoch),
ins AS (
  INSERT INTO "public"."cabby_history" (stream, seq, ts_sec, data)
  SELECT $1, max_seq, last_ts_sec, $2 FROM next_seq
  ON CONFLICT (stream, seq) DO UPDATE SET ts_sec = EXCLUDED.ts_sec, data = EXCLUDED.data
  RETURNING seq)
SELECT ins.seq, (SELECT value FROM "public"."cabby_meta" WHERE key = 'epoch'),
       (SELECT epoch FROM next_seq) FROM ins;
