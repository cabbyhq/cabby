SELECT value FROM meta WHERE key = ?1;
SELECT stream, max_seq, deadline FROM streams WHERE deadline >= ?1;
SELECT seq, ts, data FROM history WHERE stream = ?1 AND seq <= ?2 ORDER BY seq DESC LIMIT ?3;
SELECT sid, data, expires_at_ms FROM sessions WHERE expires_at_ms > ?1;
