# Upgrading to Cabby 0.8

Upgrade all nodes together. On the first reconnect, a client with an unsigned
`sid` authenticates through the application. Cabby 0.8 leaves the old cache
entry untouched. Clients should keep the complete signed `sid` from each
new welcome and use it once on reconnect.

## Rolling back to 0.7.2

Stop all 0.8 nodes before starting 0.7.2. If you reuse a persistent session
cache, let the 0.8 entries expire first or clear just the cached sessions
(`DELETE FROM sessions` in SQLite, `TRUNCATE cabby_sessions` in Postgres, or
remove the `<prefix>:sess:*` keys in Redis). Keep stream
history and remote disconnect records.

Both releases use schema version 1 for SQLite and Postgres. Their session
restore rules differ. Cabby 0.7.2 looks up the whole credential as a cache key,
so a signed 0.8 `sid` misses the entry stored under the bare ID. The client
then authenticates through the application. Moved-session placeholders written
by 0.8 (`~moved~`) also cannot be decoded by 0.7.2, so those clients
authenticate through the application as well.

If a client supplies the bare ID, 0.7.2 can read the 0.8 entry. It ignores
the unknown `tok` field and sees no `live` marker, so it treats the session
as disconnected. The usual expiry, revocation and other restore checks still
apply, but 0.7.2 can restore the session without verifying the token.
