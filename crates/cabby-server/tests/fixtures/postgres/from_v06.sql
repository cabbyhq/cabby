WITH clock AS (SELECT EXTRACT(EPOCH FROM clock_timestamp())::bigint AS now),
st AS (SELECT s.max_seq, s.epoch FROM "public"."cabby_streams" s, clock
       WHERE s.stream = $1 AND s.deadline_sec >= clock.now),
kept AS (SELECT h.seq, h.ts_sec, h.data FROM "public"."cabby_history" h, st, clock
         WHERE h.stream = $1 AND h.ts_sec >= clock.now - $2 AND h.seq > st.max_seq - $3
         AND h.seq <= st.max_seq)
SELECT (SELECT value FROM "public"."cabby_meta" WHERE key = 'epoch'), (SELECT max_seq FROM st),
       (SELECT min(seq) FROM kept), (SELECT max(seq) FROM kept),
       (SELECT COALESCE(json_agg(json_build_array(seq, data) ORDER BY seq), '[]'::json)
        FROM kept WHERE seq > $4)::text,
       (SELECT epoch FROM st);
