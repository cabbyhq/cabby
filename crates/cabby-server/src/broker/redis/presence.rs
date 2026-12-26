//! Presence in Redis (deviation D-143): one member list per stream for every
//! node on the same Redis, with the memory broker's rules.
//!
//! Per stream, in the stream's hash tag (one Redis Cluster slot, with its
//! history):
//!
//! * `<prefix>:{s:<stream>}:pinfo`: a hash, presence ID -> info (JSON, the
//!   latest join's, as the memory broker lists it).
//! * `<prefix>:{s:<stream>}:prefs`: a hash, presence ID -> its number of
//!   sessions in the stream.
//! * `<prefix>:{s:<stream>}:psids`: a hash, session ID -> presence ID.
//! * `<prefix>:{s:<stream>}:pdl`: a sorted set, session ID -> deadline (unix
//!   milliseconds on the Redis clock of the stream's node).
//! * `<prefix>:{s:<stream>}:pout`: a hash, presence ID -> its latest
//!   announcement (join or leave) not yet acknowledged as delivered.
//! * `<prefix>:{s:<stream>}:pdue`: a sorted set, presence ID -> when an
//!   unacknowledged announcement is delivered again.
//! * `<prefix>:{s:<stream>}:pseq`: the number of the stream's latest
//!   announcement.
//! * `<prefix>:{s:<stream>}:pmoved`: a sorted set, session ID -> until when
//!   the session counts as moved: a restore on any node gave its presence to
//!   the restored session (see [`MOVE_LUA`]), so a touch that reaches Redis
//!   later does not bring it back.
//!
//! A `presence-` stream has more keys while Pusher is enabled, `pmem`, `pmev`
//! and `pack:<node>` (D-250, see [`Keys::presence_members`]): the script that
//! announces the join of a Pusher socket's user, or the leave of such a user,
//! also puts it in `pmev`, where none replaces another, and the
//! acknowledgements hand each to one node, which reports it as `member_added`
//! or `member_removed`
//! ([`ACK_MEMBERS_LUA`](super::pusher_cluster::ACK_MEMBERS_LUA)).
//!
//! A join or touch gives the keys a TTL of `2 x presence_ttl + 60 s`, and
//! Redis deletes them when they are empty.
//!
//! Announcements: the script call that takes a presence ID's count from 0 to
//! 1 records a join in `pout`, the one (a removal or an expiry) that takes it
//! from 1 to 0 records a leave, in the same atomic step. The node that ran
//! the call delivers it (through the presenter, then pub/sub) and then
//! acknowledges it; an announcement not acknowledged within the lease (a lost
//! reply, a node that died) is delivered again by an expiry pass, which
//! claims it for one lease. A newer announcement of the same ID replaces an
//! older one, so a late delivery never undoes a newer one.
//!
//! Each announcement is numbered: the stream's latest number plus one, and at
//! least the Redis clock in microseconds, so numbers keep growing when `pseq`
//! was lost. The number is the announcement's ID: it travels with the event
//! (the broadcast's `presence_seq`), and every node delivers an announcement
//! once, and not after a later one of the same member (see
//! [`cabby_core::broker::DeliveredPresence`]).
//!
//! Expiry: the index `<prefix>:{presence}:due` (a sorted set in its own slot)
//! holds, for every stream with presence, a time no later than the stream's
//! earliest deadline or redelivery; `<prefix>:{presence}:ver` a version per
//! stream, changed by each join and leave (from the counter `seq`), and
//! `<prefix>:{presence}:pass` when a pass last claimed and until when passes
//! hold off. Every node runs an expiry pass each second: one script on the
//! index claims the streams that are due (they move a lease ahead), one
//! script per stream removes the sessions whose deadline has passed and
//! returns the leaves and the announcements to deliver again, and one script
//! on the index records the next time (or forgets the stream when it is
//! empty and no join or leave changed its version meanwhile). When no pass ran
//! anywhere for [`GAP_MS`] (Redis was unreachable for every node, or came
//! back from a snapshot), passes hold off for `presence_ttl`, so the nodes'
//! touches win over expiry. No script touches two slots.
//!
//! Each node remembers its own sessions' presence: a touch only queues the
//! session (no round trip on the caller's thread), and a background thread
//! sends the queued touches in batches. A session whose presence is missing
//! at its touch (Redis lost it, or it expired while Redis was unreachable) is
//! added again; one that a restore moved to another session (its touch,
//! queued at its disconnect, can reach Redis after the restore on another
//! node, and so can the join adding it back after a touch that came before
//! the restore) is not, and the node forgets that stream for it. A replace whose
//! call failed (Redis may have run it, its answer lost, or not) is kept
//! under the new ID and run again at the session's next touch or join; the
//! script changes nothing once it has run. After a failed call, a node
//! touches all its sessions before its next expiry pass.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, TryLockError};
use std::time::{Duration, Instant};

use cabby_core::broker::{BrokerError, PresenceInfoOptions, Presenter};
use cabby_core::common::{PRESENCE_INFO_TYPE, PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE, PresenceEvent, PresenceInfo};
use cabby_core::{log_debug, log_warn};
use redis::Value;

use super::pusher_cluster::signed;
use super::{Call, Inner, Keys, Lua, Mode, REPORT_GRACE, bytes, err, int, items, lock, log, text, unexpected};
use crate::pusher::cluster::Cluster;

#[cfg(test)]
mod touch_tests;

/// The current time on the Redis clock, in unix milliseconds; the stream's
/// next announcement number (see the module docs); recording an
/// announcement; and the repair of a stream whose keys were lost one by one
/// (an eviction): counts rebuilt from the sessions, lost deadlines given one
/// TTL (`ttl`), and, when the sessions themselves are gone, a leave recorded
/// for every listed member. As every script that writes after `TIME`, it has
/// Redis 6.2 with `lua-replicate-commands no` replicate its commands.
macro_rules! stream_lua {
    () => {
        r#"
redis.replicate_commands()
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local function next_seq()
  local last = tonumber(redis.call('GET', KEYS[7]) or '0')
  local seq = string.format('%d', math.max(last + 1, tonumber(t[1]) * 1000000 + tonumber(t[2])))
  redis.call('SET', KEYS[7], seq, 'PX', 3600000)
  return seq
end
-- For a Pusher channel, a member to report (D-250): one that a Pusher socket
-- added (the join names the socket), or the leave of one.
local function member(seq, pid, kind, socket)
  local sign = nil
  if kind == 'leave' then
    sign = redis.call('HDEL', KEYS[9], pid) == 1 and '-'
  elseif socket ~= '' then
    sign = redis.call('HSETNX', KEYS[9], pid, '1') == 1 and '+'
  end
  if sign then
    redis.call('ZADD', KEYS[10], seq, seq .. sign .. pid)
    redis.call('PEXPIRE', KEYS[10], 3600000)
  end
end
local function announce(pid, kind, socket, info, grace)
  local seq = next_seq()
  if KEYS[10] then
    member(seq, pid, kind, socket)
  end
  local ev = seq .. '\n' .. kind .. '\n' .. socket .. '\n' .. info
  redis.call('HSET', KEYS[5], pid, ev)
  redis.call('ZADD', KEYS[6], string.format('%d', now + grace), pid)
  redis.call('PEXPIRE', KEYS[5], 3600000)
  redis.call('PEXPIRE', KEYS[6], 3600000)
  return ev
end
local function repair(ttl, grace)
  if redis.call('EXISTS', KEYS[3]) == 0 then
    if redis.call('EXISTS', KEYS[1]) == 1 then
      local pids = redis.call('HKEYS', KEYS[1])
      for _, pid in ipairs(pids) do
        announce(pid, 'leave', '', '', grace)
      end
    end
    redis.call('DEL', KEYS[1], KEYS[2], KEYS[4])
    return
  end
  if redis.call('EXISTS', KEYS[2]) == 0 then
    local all = redis.call('HGETALL', KEYS[3])
    for i = 2, #all, 2 do
      redis.call('HINCRBY', KEYS[2], all[i], 1)
    end
  end
  if redis.call('EXISTS', KEYS[4]) == 0 then
    local sids = redis.call('HKEYS', KEYS[3])
    for _, sid in ipairs(sids) do
      redis.call('ZADD', KEYS[4], string.format('%d', now + ttl), sid)
    end
  end
end
local function keep(lifetime)
  for i = 1, 6 do
    redis.call('PEXPIRE', KEYS[i], lifetime)
  end
  if KEYS[9] then
    redis.call('PEXPIRE', KEYS[9], lifetime)
  end
end
"#
    };
}

/// A session joins. KEYS: pinfo, prefs, psids, pdl, pout, pdue, pseq,
/// pmoved. ARGV: session, presence ID, info, TTL (ms), key lifetime (ms),
/// the socket the join skips (D-136, or empty), lease (ms), `1` for a
/// replace, `1` for an add-back (its node found the presence missing at a
/// touch). When the session is in the stream with another ID, a join
/// returns `{-1, '', '', ''}` (nothing changes); a replace removes that ID's
/// share first (its leave recorded when the session was its last), then
/// joins. An add-back of a session that is not in the stream because a
/// restore moved its presence (`pmoved`, see [`MOVE_LUA`]) returns `{-2,
/// '', '', ''}` (nothing changes). Returns `{1, announcement, left ID, its
/// leave}` when the ID is new to the stream, `{0, '', left ID, its leave}`
/// otherwise (the last two empty when nothing left). Public for tests.
pub const JOIN_LUA: &str = concat!(
    stream_lua!(),
    r#"
repair(tonumber(ARGV[4]), tonumber(ARGV[7]))
local old = redis.call('HGET', KEYS[3], ARGV[1])
if not old and ARGV[9] == '1' then
  local moved = redis.call('ZSCORE', KEYS[8], ARGV[1])
  if moved and tonumber(moved) > now then
    return {-2, '', '', ''}
  end
end
local gone, left = '', ''
if old and old ~= ARGV[2] then
  if ARGV[8] ~= '1' then
    return {-1, '', '', ''}
  end
  if redis.call('HINCRBY', KEYS[2], old, -1) <= 0 then
    redis.call('HDEL', KEYS[2], old)
    redis.call('HDEL', KEYS[1], old)
    gone, left = old, announce(old, 'leave', '', '', tonumber(ARGV[7]))
  end
  old = false
end
local ev = ''
if not old then
  redis.call('HSET', KEYS[3], ARGV[1], ARGV[2])
  if redis.call('HINCRBY', KEYS[2], ARGV[2], 1) == 1 then
    ev = announce(ARGV[2], 'join', ARGV[6], ARGV[3], tonumber(ARGV[7]))
  end
end
redis.call('HSET', KEYS[1], ARGV[2], ARGV[3])
redis.call('ZADD', KEYS[4], string.format('%d', now + tonumber(ARGV[4])), ARGV[1])
keep(ARGV[5])
if ev == '' then
  return {0, '', gone, left}
end
return {1, ev, gone, left}
"#
);

/// A session leaves. KEYS: as [`JOIN_LUA`]. ARGV: session, lease (ms), TTL
/// (ms). Returns `{-1, '', ''}` when nobody is in the stream,
/// `{-2, '', ''}` when the session is not, `{1, id, announcement}` when its ID
/// left with it, `{0, id, ''}` otherwise.
pub(crate) const LEAVE_LUA: &str = concat!(
    stream_lua!(),
    r#"
repair(tonumber(ARGV[3]), tonumber(ARGV[2]))
if redis.call('EXISTS', KEYS[1]) == 0 and redis.call('EXISTS', KEYS[3]) == 0 then
  return {-1, '', ''}
end
local pid = redis.call('HGET', KEYS[3], ARGV[1])
if not pid then
  return {-2, '', ''}
end
redis.call('HDEL', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
if redis.call('HINCRBY', KEYS[2], pid, -1) > 0 then
  return {0, pid, ''}
end
redis.call('HDEL', KEYS[2], pid)
redis.call('HDEL', KEYS[1], pid)
return {1, pid, announce(pid, 'leave', '', '', tonumber(ARGV[2]))}
"#
);

/// Sessions are touched. KEYS: as [`JOIN_LUA`]. ARGV: TTL (ms), key lifetime
/// (ms), lease (ms), then the sessions (at most [`TOUCH_LIMIT`]). Returns one
/// answer per session: 1; 0 when the session
/// is not in the stream (nothing is added); 2 when it is but its ID's info is
/// missing (the node adds it again, which announces nothing); 3 when it is
/// not because a restore moved its presence to another session (`pmoved`).
pub(crate) const TOUCH_LUA: &str = concat!(
    stream_lua!(),
    r#"
repair(tonumber(ARGV[1]), tonumber(ARGV[3]))
local deadline = string.format('%d', now + tonumber(ARGV[1]))
local answers, touched = {}, false
for i = 4, #ARGV do
  local pid = redis.call('HGET', KEYS[3], ARGV[i])
  if pid and redis.call('ZSCORE', KEYS[4], ARGV[i]) then
    redis.call('ZADD', KEYS[4], deadline, ARGV[i])
    touched = true
    answers[i - 3] = redis.call('HEXISTS', KEYS[1], pid) == 1 and 1 or 2
  else
    local moved = redis.call('ZSCORE', KEYS[8], ARGV[i])
    answers[i - 3] = (moved and tonumber(moved) > now) and 3 or 0
  end
end
if touched then
  keep(ARGV[2])
end
return answers
"#
);

/// A restored session takes over the presence of the session it restores.
/// KEYS: as [`JOIN_LUA`]. ARGV: previous session, session, TTL (ms), key
/// lifetime (ms), lease (ms). Returns `{1, id, info, left ID, its leave}`
/// for the presence the session now holds in the stream (a call run again
/// finds it moved already), or `{0, '', '', '', ''}` when neither session
/// is in the stream. When the session holds presence there already (it
/// joined first), it keeps it, and the previous session's share goes: its
/// ID leaves when that was its last session (the leave recorded, the last
/// two items; empty otherwise). The previous session is recorded in
/// `pmoved` for one key lifetime, so a late touch of it (see [`TOUCH_LUA`])
/// or a join adding it back (see [`JOIN_LUA`]) does not bring it back;
/// entries past their time are dropped here, and the session that now
/// holds the presence (one moved back to it) no longer counts as moved.
pub(crate) const MOVE_LUA: &str = concat!(
    stream_lua!(),
    r#"
repair(tonumber(ARGV[3]), tonumber(ARGV[5]))
local prev = redis.call('HGET', KEYS[3], ARGV[1])
local gone, left = '', ''
if prev then
  redis.call('HDEL', KEYS[3], ARGV[1])
  redis.call('ZREM', KEYS[4], ARGV[1])
  -- At most 100 entries past their time go per move (commands the documented ACL allows).
  local stale = redis.call('ZRANGEBYSCORE', KEYS[8], '-inf', string.format('%d', now), 'LIMIT', 0, 100)
  if #stale > 0 then
    redis.call('ZREM', KEYS[8], unpack(stale))
  end
  redis.call('ZADD', KEYS[8], string.format('%d', now + tonumber(ARGV[4])), ARGV[1])
  redis.call('PEXPIRE', KEYS[8], ARGV[4])
  if redis.call('HSETNX', KEYS[3], ARGV[2], prev) == 0 then
    -- The new session joined already: the previous one's share goes, and
    -- its ID with it when that was its last session.
    if redis.call('HINCRBY', KEYS[2], prev, -1) <= 0 then
      redis.call('HDEL', KEYS[2], prev)
      redis.call('HDEL', KEYS[1], prev)
      gone, left = prev, announce(prev, 'leave', '', '', tonumber(ARGV[5]))
    end
  end
end
local pid = redis.call('HGET', KEYS[3], ARGV[2])
if not pid then
  return {0, '', '', '', ''}
end
redis.call('ZREM', KEYS[8], ARGV[2])
redis.call('ZADD', KEYS[4], string.format('%d', now + tonumber(ARGV[3])), ARGV[2])
keep(ARGV[4])
return {1, pid, redis.call('HGET', KEYS[1], pid) or 'null', gone, left}
"#
);

/// Removes the sessions whose deadline has passed, at most ARGV[1], and
/// claims for one lease the announcements due again. KEYS: as [`JOIN_LUA`].
/// ARGV: the limit, lease (ms), TTL (ms), when the stream was claimed, how
/// old that claim may be (ms). Returns `{left, again, next}`: `{id,
/// announcement}` pairs of the leaves and of the announcements to deliver
/// again, and the next deadline or redelivery (-1 when nothing is left: the
/// keys are gone); `{{}, {}, -2, age}` when the claim is too old (its age
/// in ms on this node's clock): nothing done.
pub(crate) const EXPIRE_LUA: &str = concat!(
    stream_lua!(),
    r#"
local grace = tonumber(ARGV[2])
if now - tonumber(ARGV[4]) > tonumber(ARGV[5]) then
  -- A late request (held in the network past its timeout), or a clock
  -- apart from the index node's: the claim is stale, and passes may be
  -- holding off since.
  return {{}, {}, -2, now - tonumber(ARGV[4])}
end
repair(tonumber(ARGV[3]), grace)
local expired = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', '(' .. string.format('%d', now), 'LIMIT', 0, ARGV[1])
local left = {}
for _, sid in ipairs(expired) do
  redis.call('ZREM', KEYS[4], sid)
  local pid = redis.call('HGET', KEYS[3], sid)
  if pid then
    redis.call('HDEL', KEYS[3], sid)
    if redis.call('HINCRBY', KEYS[2], pid, -1) <= 0 then
      redis.call('HDEL', KEYS[2], pid)
      redis.call('HDEL', KEYS[1], pid)
      left[#left + 1] = {pid, announce(pid, 'leave', '', '', grace)}
    end
  end
end
local again = {}
local due = redis.call('ZRANGEBYSCORE', KEYS[6], '-inf', string.format('%d', now), 'LIMIT', 0, ARGV[1])
for _, pid in ipairs(due) do
  local ev = redis.call('HGET', KEYS[5], pid)
  if ev then
    redis.call('ZADD', KEYS[6], string.format('%d', now + grace), pid)
    again[#again + 1] = {pid, ev}
  else
    redis.call('ZREM', KEYS[6], pid)
  end
end
local upcoming = -1
local first = redis.call('ZRANGE', KEYS[4], 0, 0, 'WITHSCORES')
if #first > 0 then
  upcoming = tonumber(first[2])
end
local out = redis.call('ZRANGE', KEYS[6], 0, 0, 'WITHSCORES')
if #out > 0 and (upcoming < 0 or tonumber(out[2]) < upcoming) then
  upcoming = tonumber(out[2])
end
if upcoming < 0 then
  redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[5])
end
return {left, again, upcoming}
"#
);

/// Acknowledges delivered announcements. KEYS: as [`JOIN_LUA`]. ARGV: pairs
/// (presence ID, announcement); one replaced meanwhile stays.
pub(crate) const ACK_LUA: &str = r#"
for i = 1, #ARGV, 2 do
  if redis.call('HGET', KEYS[5], ARGV[i]) == ARGV[i + 1] then
    redis.call('HDEL', KEYS[5], ARGV[i])
    redis.call('ZREM', KEYS[6], ARGV[i])
  end
end
return 0
"#;

/// Records that streams have presence. KEYS: due, ver, seq, pass. ARGV: how
/// soon (ms), key lifetime (ms), the streams. Each stream is due no later
/// than now plus that, and gets a new version.
pub(crate) const INDEX_LUA: &str = r#"
redis.replicate_commands()
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local at = now + tonumber(ARGV[1])
for i = 3, #ARGV do
  local stream = ARGV[i]
  local due = redis.call('ZSCORE', KEYS[1], stream)
  if not due or tonumber(due) > at then
    redis.call('ZADD', KEYS[1], string.format('%d', at), stream)
  end
  local version = redis.call('INCR', KEYS[3])
  redis.call('HSET', KEYS[2], stream, version)
end
for i = 1, 3 do
  redis.call('PEXPIRE', KEYS[i], ARGV[2])
end
return 0
"#;

/// Claims the streams that are due, at most ARGV[1]: each is due again
/// after the lease (ARGV[2], ms). KEYS: due, ver, seq, pass. ARGV[3]: key
/// lifetime (ms); ARGV[4]: the gap after which passes hold off, for ARGV[5]
/// (ms); they hold off too when no claim is recorded while streams are due
/// (the record was lost). Returns `{now, pairs}`: the claim's time and `{stream, version}`
/// pairs (none while passes hold off).
pub(crate) const CLAIM_LUA: &str = r#"
redis.replicate_commands()
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local last = redis.call('HGET', KEYS[4], 'last')
redis.call('HSET', KEYS[4], 'last', string.format('%d', now))
for i = 1, 4 do
  redis.call('PEXPIRE', KEYS[i], ARGV[3])
end
-- No pass for a while, or no record of one while streams have presence
-- (the record was lost): hold off.
if (last and now - tonumber(last) > tonumber(ARGV[4])) or (not last and redis.call('EXISTS', KEYS[1]) == 1) then
  redis.call('HSET', KEYS[4], 'hold', string.format('%d', now + tonumber(ARGV[5])))
end
local hold = redis.call('HGET', KEYS[4], 'hold')
if hold and tonumber(hold) > now then
  return {now, {}}
end
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', string.format('%d', now), 'LIMIT', 0, ARGV[1])
local out = {}
for _, stream in ipairs(due) do
  redis.call('ZADD', KEYS[1], string.format('%d', now + tonumber(ARGV[2])), stream)
  out[#out + 1] = {stream, redis.call('HGET', KEYS[2], stream) or ''}
end
return {now, out}
"#;

/// Records what expiry passes found. KEYS: due, ver, seq, pass. ARGV:
/// triples (stream, version claimed, next time or -1). When no join or leave
/// changed the version since the claim, the stream is due at its next time,
/// or forgotten when nothing is left; otherwise it is due no later than that.
pub(crate) const RECORD_LUA: &str = r#"
for i = 1, #ARGV, 3 do
  local stream, deadline = ARGV[i], tonumber(ARGV[i + 2])
  local version = redis.call('HGET', KEYS[2], stream) or ''
  if version == ARGV[i + 1] then
    if deadline < 0 then
      redis.call('ZREM', KEYS[1], stream)
      redis.call('HDEL', KEYS[2], stream)
    else
      redis.call('ZADD', KEYS[1], string.format('%d', deadline), stream)
    end
  elseif deadline >= 0 then
    local due = redis.call('ZSCORE', KEYS[1], stream)
    if not due or tonumber(due) > deadline then
      redis.call('ZADD', KEYS[1], string.format('%d', deadline), stream)
    end
  end
end
return 0
"#;

/// How often a node runs an expiry pass (the memory broker's interval).
const EXPIRE_INTERVAL: Duration = Duration::from_secs(1);
/// At most one log line per this long about expiries refused as stale claims.
const STALE_CLAIM_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// When no node claimed for this long (ms), passes hold off for a TTL.
pub(crate) const GAP_MS: i64 = 2500;
/// Streams claimed per index call, and the most sessions one stream's
/// expiry removes per call (the rest at the next).
const CLAIM_LIMIT: usize = 128;
const EXPIRE_LIMIT: usize = 1000;
/// Sessions taken per batch of touches, and the most calls in one operation.
const TOUCH_SESSIONS: usize = 512;
const BATCH_CALLS: usize = 1024;
/// The most sessions one call of [`TOUCH_LUA`] touches: about 0.5 ms of Redis'
/// time.
const TOUCH_LIMIT: usize = 128;
/// Streams per index call.
const INDEX_STREAMS: usize = 256;

/// Announcements per acknowledgement, and members per answer.
const ACK_LIMIT: usize = 250;
/// The wait before an acknowledgement without an answer is sent again.
const ACK_RETRY: Duration = Duration::from_secs(1);

/// Delivered announcements to acknowledge: stream -> (presence ID, announcement).
type Acks = HashMap<String, Vec<(String, String)>>;

/// A call of [`ACK_MEMBERS_LUA`](super::pusher_cluster::ACK_MEMBERS_LUA). It
/// takes members out of Redis, so it is sent, under its number, until it is
/// answered.
struct MemberAck {
    call: u64,
    made: Instant,
    pairs: Vec<(String, String)>,
}

/// The acknowledgements of Pusher channels without an answer, by channel, in
/// order.
#[derive(Default)]
struct MemberAcks {
    channels: HashMap<String, VecDeque<MemberAck>>,
    /// The number of the latest call.
    calls: u64,
    /// When to send them again.
    retry: Option<Instant>,
}

impl MemberAcks {
    fn next(&mut self, pairs: Vec<(String, String)>) -> MemberAck {
        self.calls += 1;
        MemberAck { call: self.calls, made: Instant::now(), pairs }
    }

    fn push(&mut self, channel: &str, pairs: &[(String, String)]) {
        for pairs in pairs.chunks(ACK_LIMIT) {
            let ack = self.next(pairs.to_vec());
            self.channels.entry(channel.to_owned()).or_default().push_back(ack);
        }
    }

    /// The first call of `channel` was answered with this many members: with
    /// a full answer there may be more. The next call takes them, which is
    /// one of its own only when none waits: Redis refuses those that were
    /// numbered before the latest one it answered.
    fn answered(&mut self, channel: &str, members: usize) {
        if let Some(acks) = self.channels.get_mut(channel) {
            acks.pop_front();
            if !acks.is_empty() {
                return;
            }
            self.channels.remove(channel);
        }
        if members == ACK_LIMIT {
            let more = self.next(Vec::new());
            self.channels.insert(channel.to_owned(), VecDeque::from([more]));
        }
    }
}

/// The body of one of the presence threads.
type Loop = fn(&Presence, &Arc<Inner>);

/// Times derived from `presence_ttl` and the operation timeout.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Timing {
    ttl_ms: i64,
    /// The TTL of every presence key: twice the presence TTL plus a minute.
    lifetime_ms: i64,
    /// How long a claimed stream, or a recorded announcement, is left to its
    /// node: the two operations that follow (expiry and record, or the call's
    /// reply and the acknowledgement), each within the timeout.
    lease_ms: i64,
    /// How long passes hold off after no node could claim for [`GAP_MS`].
    hold_ms: i64,
    /// How old a claim may be when its expiry reaches the stream (the
    /// operation timeout and a second): a later one was held in the network.
    claim_age_ms: i64,
    /// A session touched within this long still touches (every TTL / 2):
    /// the ones [`Presence::touch_all`] touches.
    live: Duration,
    /// A session not touched for this long is forgotten by its node.
    stale: Duration,
    /// How often a node records again that a stream it touches has presence
    /// (so an index entry Redis lost comes back).
    reindex: Duration,
}

impl Timing {
    pub(crate) fn new(presence_ttl: i64, timeout: Duration) -> Self {
        let ttl_ms = presence_ttl.max(0).saturating_mul(1000);
        let ttl = Duration::from_millis(u64::try_from(ttl_ms).unwrap_or(0));
        let lease = (timeout + REPORT_GRACE) * 2;
        Self {
            ttl_ms,
            lifetime_ms: ttl_ms.saturating_mul(2).saturating_add(60_000),
            lease_ms: i64::try_from(lease.as_millis()).unwrap_or(i64::MAX),
            hold_ms: ttl_ms.max(1000),
            claim_age_ms: i64::try_from((timeout + REPORT_GRACE).as_millis()).unwrap_or(i64::MAX),
            live: ttl / 2 + Duration::from_secs(1),
            stale: ttl * 2 + Duration::from_secs(10),
            reindex: ttl.max(Duration::from_secs(1)),
        }
    }
}

/// A presence a session of this node joined.
#[derive(Debug, Clone)]
struct Joined {
    pid: String,
    /// The info as stored (JSON).
    info: String,
    /// The socket a join of it is reported without (D-136).
    exclude: Option<String>,
    /// A replace whose outcome is unknown (its call failed): Redis may
    /// still hold the session's previous ID in the stream. The session's
    /// next join of it, or its next touch, runs it as a replace again,
    /// which changes nothing once it is done.
    replace: bool,
}

/// A restore of a session not done in Redis yet (its call failed), done
/// before the session's next touch, join or leave.
#[derive(Debug, Clone)]
struct Restore {
    /// The session it restores.
    prev: String,
    /// The streams in which that session held presence.
    streams: Vec<String>,
    /// The socket a join of it is reported without (D-136).
    exclude: Option<String>,
}

#[derive(Default)]
struct LocalState {
    /// stream -> presence
    streams: HashMap<String, Joined>,
    restore: Option<Restore>,
    touched: Option<Instant>,
}

impl LocalState {
    fn restores(&self, stream: &str) -> bool {
        self.restore.as_ref().is_some_and(|r| r.streams.iter().any(|s| s == stream))
    }

    /// The replace of `stream` to `pid` is done in Redis.
    fn replaced(&mut self, stream: &str, pid: &str) {
        if let Some(j) = self.streams.get_mut(stream).filter(|j| j.pid == pid) {
            j.replace = false;
        }
    }

    /// Gives up the pending restore of `stream`.
    fn abandon(&mut self, stream: &str) {
        if let Some(r) = &mut self.restore {
            r.streams.retain(|s| s != stream);
            if r.streams.is_empty() {
                self.restore = None;
            }
        }
    }
}

/// A session of this node with presence.
#[derive(Default)]
struct Local {
    /// Held across the session's own presence calls to Redis (join, leave,
    /// adding back), so they apply in order; never needed by other sessions.
    op: Mutex<()>,
    state: Mutex<LocalState>,
}

#[derive(Default)]
struct Queue {
    sids: Vec<String>,
    queued: HashSet<String>,
    acks: Acks,
    stopped: bool,
    /// The touch thread has ended (after its last acknowledgements).
    finished: bool,
}

/// An announcement recorded in Redis: `<seq>\n<join|leave>\n<socket>\n<info>`
/// (its number, see the module docs).
struct Announcement {
    stream: String,
    pid: String,
    stored: String,
}

impl Announcement {
    fn seq(&self) -> u64 {
        self.stored.split('\n').next().and_then(|n| n.parse().ok()).unwrap_or(0)
    }

    fn event(&self) -> (PresenceEvent, Option<String>) {
        let mut parts = self.stored.splitn(4, '\n');
        let (_id, kind, exclude, info) = (parts.next(), parts.next(), parts.next(), parts.next());
        if kind == Some("join") {
            let info = event_info(&parse_info(info.unwrap_or("null")));
            (join_event(&self.pid, info), exclude.filter(|s| !s.is_empty()).map(str::to_owned))
        } else {
            (leave_event(&self.pid), None)
        }
    }
}

/// Who reports the members of Pusher channels.
struct Members {
    cluster: Arc<Cluster>,
    /// The node, as the cluster names it.
    node: String,
}

/// The node's presence: its sessions, the touch queue and the expiry loop.
pub(crate) struct Presence {
    presenter: Option<Arc<dyn Presenter>>,
    /// Where the members of Pusher channels are reported (D-250).
    members: OnceLock<Members>,
    timing: Timing,
    sessions: Mutex<HashMap<String, Arc<Local>>>,
    queue: Mutex<Queue>,
    /// Signals queued work (to the touch thread).
    queued: Condvar,
    /// Signals the stop (to the expiry thread).
    stopping: Condvar,
    /// Signals the end of the touch thread (to a shutdown).
    finished: Condvar,
    /// When this node last recorded each stream in the index.
    indexed: Mutex<HashMap<String, Instant>>,
    /// A presence call failed: touch every session before the next pass.
    troubled: AtomicBool,
    /// When an expiry refused as a stale claim was last logged.
    stale_logged: Mutex<Option<Instant>>,
    started: AtomicBool,
}

/// Go's `interface{}` info: JSON `null` is a nil interface, which presence
/// events omit.
fn event_info(info: &serde_json::Value) -> Option<serde_json::Value> {
    (!info.is_null()).then(|| info.clone())
}

/// Stored info back as JSON (text that is not JSON as a string).
fn parse_info(stored: &str) -> serde_json::Value {
    serde_json::from_str(stored).unwrap_or_else(|_| serde_json::Value::String(stored.to_owned()))
}

fn join_event(pid: &str, info: Option<serde_json::Value>) -> PresenceEvent {
    PresenceEvent { kind: PRESENCE_JOIN_TYPE.into(), id: pid.to_owned(), info }
}

fn leave_event(pid: &str) -> PresenceEvent {
    PresenceEvent { kind: PRESENCE_LEAVE_TYPE.into(), id: pid.to_owned(), info: None }
}

fn arg(n: i64) -> Vec<u8> {
    n.to_string().into_bytes()
}

fn args(values: &[&str]) -> Vec<Vec<u8>> {
    values.iter().map(|v| v.as_bytes().to_vec()).collect()
}

/// The session's op lock (see [`Local::op`]), unless it is busy with its own
/// presence call: a background thread leaves such a session to its next touch.
fn try_op(local: &Local) -> Option<MutexGuard<'_, ()>> {
    match local.op.try_lock() {
        Ok(g) => Some(g),
        Err(TryLockError::Poisoned(p)) => Some(p.into_inner()),
        Err(TryLockError::WouldBlock) => None,
    }
}

/// Forgets `stream` for the session `sid`, whose presence there a restore on
/// another node moved: the node touches it no more and adds nothing back.
fn forget_moved_stream(state: &mut LocalState, sid: &str, stream: &str) {
    state.streams.remove(stream);
    log_debug!(log(), "presence moved to a restored session", "sid" => sid, "stream" => stream);
}

/// Why a join failed: Redis refused it (the session is in the stream with
/// another ID; or, for an add-back, a restore moved its presence), or the
/// call failed.
#[derive(Debug)]
enum Refused {
    Mismatch,
    Moved,
    Failed(BrokerError),
}

impl Refused {
    fn into_error(self) -> BrokerError {
        match self {
            Refused::Mismatch => err("presence ID mismatch"),
            Refused::Moved => err("presence moved to a restored session"),
            Refused::Failed(e) => e,
        }
    }
}

/// A reply of [`JOIN_LUA`] for a join of `pid` in `stream`: the
/// announcements of the leave of the ID it replaced and of the join, if
/// any; [`Refused::Mismatch`] when Redis refused it.
fn parse_join(stream: &str, pid: &str, reply: &Value) -> Result<JoinAnnouncements, Refused> {
    let announcement = |pid: &str, stored: String| {
        (!stored.is_empty()).then(|| Announcement { stream: stream.to_owned(), pid: pid.to_owned(), stored })
    };
    match items(reply).and_then(|i| match i {
        [code, stored, gone, left] => Some((int(code)?, text(stored)?, text(gone)?, text(left)?)),
        _ => None,
    }) {
        Some((-1, ..)) => Err(Refused::Mismatch),
        Some((-2, ..)) => Err(Refused::Moved),
        Some((0 | 1, stored, gone, left)) => Ok((announcement(&gone, left), announcement(pid, stored))),
        _ => Err(Refused::Failed(unexpected("presence join", reply))),
    }
}

/// The leave and the join a join call recorded (see [`parse_join`]).
type JoinAnnouncements = (Option<Announcement>, Option<Announcement>);

/// What an expiry call returned (see [`EXPIRE_LUA`]).
#[derive(Debug, PartialEq, Eq)]
enum Expired {
    /// The leaves and the announcements to deliver again, as `{id,
    /// announcement}` pairs, and the next deadline or redelivery (-1:
    /// nothing is left).
    Done { left: Vec<(String, String)>, again: Vec<(String, String)>, next: i64 },
    /// Refused: the claim was this old (ms) on the stream's node.
    Stale { age_ms: i64 },
}

fn parse_expired(reply: &Value) -> Option<Expired> {
    match items(reply)? {
        [_, _, next, age] if int(next)? == -2 => Some(Expired::Stale { age_ms: int(age)? }),
        [left, again, next] => Some(Expired::Done { left: pairs(left)?, again: pairs(again)?, next: int(next)? }),
        _ => None,
    }
}

/// `{a, b}` text pairs.
fn pairs(v: &Value) -> Option<Vec<(String, String)>> {
    items(v)?
        .iter()
        .map(|p| match items(p)? {
            [a, b] => Some((text(a)?, text(b)?)),
            _ => None,
        })
        .collect()
}

impl Presence {
    pub(crate) fn new(presenter: Option<Arc<dyn Presenter>>, timing: Timing) -> Self {
        Self {
            presenter,
            members: OnceLock::new(),
            timing,
            sessions: Mutex::new(HashMap::new()),
            queue: Mutex::new(Queue::default()),
            queued: Condvar::new(),
            stopping: Condvar::new(),
            finished: Condvar::new(),
            indexed: Mutex::new(HashMap::new()),
            troubled: AtomicBool::new(false),
            stale_logged: Mutex::new(None),
            started: AtomicBool::new(false),
        }
    }

    /// Reports the members of Pusher channels to `cluster`, as `node`, from
    /// now on.
    pub(crate) fn report_members(&self, cluster: Arc<Cluster>, node: String) {
        let _ = self.members.set(Members { cluster, node });
    }

    /// Where the members of `stream` are reported, for a Pusher channel.
    fn members_of(&self, stream: &str) -> Option<&Members> {
        self.members.get().filter(|_| stream.starts_with("presence-"))
    }

    /// The keys of a presence script for `stream`.
    fn keys(&self, keys: &Keys, stream: &str) -> Vec<String> {
        if self.members_of(stream).is_some() { keys.presence_members(stream) } else { keys.presence(stream) }
    }

    fn script(lua: Lua, keys: Vec<String>, args: Vec<Vec<u8>>) -> Call {
        Call::Eval { lua, keys, args }
    }

    /// A join of `joined`, with `replace` a replace, with `back` an add-back
    /// (see [`JOIN_LUA`]).
    fn join_call(&self, keys: &Keys, stream: &str, sid: &str, joined: &Joined, replace: bool, back: bool) -> Call {
        let mut a = args(&[sid, &joined.pid, &joined.info]);
        a.extend([arg(self.timing.ttl_ms), arg(self.timing.lifetime_ms)]);
        a.push(joined.exclude.clone().unwrap_or_default().into_bytes());
        a.push(arg(self.timing.lease_ms));
        a.extend([arg(i64::from(replace)), arg(i64::from(back))]);
        Self::script(Lua::Join, self.keys(keys, stream), a)
    }

    /// Records `streams` in the index, due within `within` ms.
    fn index_call<'a>(&self, keys: &Keys, within: i64, streams: impl IntoIterator<Item = &'a String>) -> Call {
        let mut a = vec![arg(within), arg(self.timing.lifetime_ms)];
        a.extend(streams.into_iter().map(|s| s.as_bytes().to_vec()));
        Self::script(Lua::Index, keys.presence_index(), a)
    }

    /// How soon a stream with a new session is due: its deadline or the
    /// redelivery of the join, whichever comes first.
    fn join_within(&self) -> i64 {
        self.timing.ttl_ms.min(self.timing.lease_ms)
    }

    /// Notes that this node recorded `streams` in the index now.
    fn indexed<'a>(&self, streams: impl IntoIterator<Item = &'a String>) {
        let now = Instant::now();
        let mut indexed = lock(&self.indexed);
        for s in streams {
            indexed.insert(s.clone(), now);
        }
    }

    /// The session's entry (created when missing), marked as touched now.
    fn local(&self, sid: &str) -> Arc<Local> {
        let mut sessions = lock(&self.sessions);
        let local = sessions.entry(sid.to_owned()).or_default().clone();
        lock(&local.state).touched = Some(Instant::now());
        local
    }

    /// Runs a batch; a failure of the whole operation marks the node troubled.
    fn batch(
        &self,
        inner: &Arc<Inner>,
        what: impl Fn() -> String,
        calls: Vec<Call>,
        mode: Mode,
    ) -> Result<Vec<Result<Value, BrokerError>>, BrokerError> {
        let result = inner.op_each(what, calls, mode);
        if result.is_err() {
            self.troubled.store(true, Ordering::SeqCst);
        }
        result
    }

    /// Delivers an announcement with its number on this thread (a join
    /// without the socket it skips, D-136), then queues its acknowledgement.
    fn deliver(&self, a: Announcement) {
        let (ev, exclude) = a.event();
        if let Some(p) = &self.presenter {
            let _skip = exclude.map(crate::node::JoiningPusherSocket::enter);
            p.handle_announcement(&a.stream, &ev, a.seq());
        }
        let mut queue = lock(&self.queue);
        if !queue.stopped {
            queue.acks.entry(a.stream).or_default().push((a.pid, a.stored));
            self.queued.notify_one();
        }
    }

    /// [`cabby_core::broker::Broker::presence_add`], or with `replace`
    /// [`cabby_core::broker::Broker::presence_replace`]: the leave and the
    /// join are reported before this returns, on this thread (D-136).
    pub(crate) fn add(
        &self,
        inner: &Arc<Inner>,
        stream: &str,
        sid: &str,
        pid: &str,
        info: serde_json::Value,
        replace: bool,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        let mut joined = Joined {
            pid: pid.to_owned(),
            info: serde_json::to_string(&info).unwrap_or_else(|_| "null".to_owned()),
            exclude: crate::node::joining_pusher_socket(),
            replace,
        };
        let local = self.local(sid);
        let (left, announcement) = {
            let _op = lock(&local.op);
            // The restore first: the session may hold presence there already.
            // A join that fails with it is not kept (its ID may not match).
            if lock(&local.state).restores(stream) {
                self.settle(inner, &[(sid, &local)])?;
            }
            let previous = {
                let mut state = lock(&local.state);
                match state.streams.get(stream) {
                    Some(j) if j.pid != pid && !replace => return Err(err("presence ID mismatch")),
                    Some(j) => joined.replace |= j.replace,
                    None => {}
                }
                // Kept when the call fails, whether Redis ran it or not: the
                // next touch adds it if Redis has not, and runs a replace
                // again.
                state.streams.insert(stream.to_owned(), joined.clone())
            };
            let joins = self.join(inner, stream, sid, &joined, joined.replace);
            match &joins {
                // Redis refused the join (it holds another ID): not kept.
                Err(Refused::Mismatch) if previous.is_none() => {
                    lock(&local.state).streams.remove(stream);
                }
                Ok(_) if joined.replace => lock(&local.state).replaced(stream, pid),
                _ => {}
            }
            joins.map_err(Refused::into_error)?
        };
        if let Some(a) = left {
            self.deliver(a);
        }
        let Some(a) = announcement else { return Ok(None) };
        self.deliver(a);
        Ok(Some(join_event(pid, event_info(&info))))
    }

    /// The join script's call with the index first (so a join that runs is
    /// always found): the announcements of the leave and of the join it
    /// recorded, if any.
    fn join(
        &self,
        inner: &Arc<Inner>,
        stream: &str,
        sid: &str,
        joined: &Joined,
        replace: bool,
    ) -> Result<JoinAnnouncements, Refused> {
        let keys = &inner.keys;
        let streams = [stream.to_owned()];
        let calls = vec![
            self.index_call(keys, self.join_within(), &streams),
            self.join_call(keys, stream, sid, joined, replace, false),
        ];
        let what = || format!("failed to add presence in Redis: stream={stream}");
        // Not run again after a connection error: a join that ran is
        // announced from its record.
        let mut replies = self.batch(inner, what, calls, Mode::ONCE).map_err(Refused::Failed)?.into_iter();
        if replies.next().is_some_and(|r| r.is_ok()) {
            self.indexed(&streams);
        }
        let reply = replies.next().unwrap_or_else(|| Err(err("no reply"))).map_err(Refused::Failed)?;
        parse_join(stream, &joined.pid, &reply)
    }

    /// [`cabby_core::broker::Broker::presence_remove`]. A session that holds
    /// no presence in the stream on this node gets the memory broker's error
    /// without a round trip: `presence info not found` when it holds some
    /// elsewhere, `presence record not found` when it holds none.
    pub(crate) fn remove(
        &self,
        inner: &Arc<Inner>,
        stream: &str,
        sid: &str,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        let local = lock(&self.sessions).get(sid).cloned();
        let Some(local) = local else { return Err(err("presence record not found")) };
        let reply = {
            let _op = lock(&local.op);
            // The restore first, then its presence leaves. When the restore
            // fails, the presence is left to expire, as after a failed leave.
            if lock(&local.state).restores(stream)
                && let Err(e) = self.settle(inner, &[(sid, &local)])
            {
                lock(&local.state).abandon(stream);
                return Err(e);
            }
            let elsewhere = {
                let mut state = lock(&local.state);
                if state.streams.remove(stream).is_none() {
                    let message =
                        if state.streams.is_empty() { "presence record not found" } else { "presence info not found" };
                    return Err(err(message));
                }
                !state.streams.is_empty()
            };
            let keys = &inner.keys;
            let streams = [stream.to_owned()];
            let mut a = args(&[sid]);
            a.extend([arg(self.timing.lease_ms), arg(self.timing.ttl_ms)]);
            let calls = vec![
                self.index_call(keys, self.timing.lease_ms, &streams),
                Self::script(Lua::Leave, self.keys(keys, stream), a),
            ];
            let what = || format!("failed to remove presence from Redis: stream={stream}");
            let reply = self
                .batch(inner, what, calls, Mode::ONCE)?
                .into_iter()
                .nth(1)
                .unwrap_or_else(|| Err(err("no reply")))?;
            let parsed = items(&reply).and_then(|i| match i {
                [code, pid, stored] => Some((int(code)?, text(pid)?, text(stored)?)),
                _ => None,
            });
            match parsed.ok_or_else(|| unexpected("presence leave", &reply))? {
                (-1, ..) => return Err(err("stream not found")),
                (-2, ..) if elsewhere => return Err(err("presence info not found")),
                (-2, ..) => return Err(err("presence record not found")),
                other => other,
            }
        };
        match reply {
            (1, pid, stored) => {
                self.deliver(Announcement { stream: stream.to_owned(), pid: pid.clone(), stored });
                Ok(Some(leave_event(&pid)))
            }
            _ => Ok(None),
        }
    }

    /// [`cabby_core::broker::Broker::presence_info`].
    pub(crate) fn info(
        &self,
        inner: &Arc<Inner>,
        stream: &str,
        opts: Option<&PresenceInfoOptions>,
    ) -> Result<PresenceInfo, BrokerError> {
        let PresenceInfoOptions { return_records, include_info } =
            opts.cloned().unwrap_or_else(PresenceInfoOptions::new);
        let key = inner.keys.presence(stream).swap_remove(0);
        let call = Call::keyed(
            if !return_records {
                "HLEN"
            } else if include_info {
                "HGETALL"
            } else {
                "HKEYS"
            },
            key,
        );
        let what = || format!("failed to read presence from Redis: stream={stream}");
        inner.op(what, vec![call.into()], Mode::RETRY, |v| {
            let mut info = PresenceInfo { kind: PRESENCE_INFO_TYPE.into(), ..Default::default() };
            if !return_records {
                info.total =
                    int(&v[0]).and_then(|n| usize::try_from(n).ok()).ok_or_else(|| unexpected("HLEN", &v[0]))?;
                return Ok(info);
            }
            if !include_info {
                let ids = items(&v[0]).ok_or_else(|| unexpected("HKEYS", &v[0]))?;
                info.total = ids.len();
                info.records.reserve(ids.len());
                for id in ids {
                    let id = text(id).ok_or_else(|| unexpected("HKEYS", &v[0]))?;
                    info.records.push(PresenceEvent { kind: String::new(), id, info: None });
                }
                return Ok(info);
            }
            let pairs: Vec<(&Value, &Value)> = match &v[0] {
                Value::Map(m) => m.iter().map(|(k, v)| (k, v)).collect(),
                Value::Array(a) if a.len() % 2 == 0 => a.chunks(2).map(|c| (&c[0], &c[1])).collect(),
                other => return Err(unexpected("HGETALL", other)),
            };
            for (id, stored) in pairs {
                let (Some(id), Some(stored)) = (text(id), bytes(stored)) else {
                    return Err(unexpected("HGETALL", &v[0]));
                };
                let stored = String::from_utf8_lossy(stored);
                let value = parse_info(&stored);
                info.records.push(PresenceEvent { kind: String::new(), id, info: (!value.is_null()).then_some(value) });
            }
            info.total = info.records.len();
            Ok(info)
        })
    }

    /// [`cabby_core::broker::Broker::restore_presence`]: the session `sid`
    /// takes over the presence `prev_sid` held in `streams`, without an
    /// announcement, and this node touches it from now on. What a failed call
    /// leaves undone is kept and done before the session's next touch, join
    /// or leave.
    pub(crate) fn restore(
        &self,
        inner: &Arc<Inner>,
        prev_sid: &str,
        sid: &str,
        streams: &[String],
    ) -> Result<(), BrokerError> {
        if streams.is_empty() {
            return Ok(());
        }
        let exclude = crate::node::joining_pusher_socket();
        if let Some(old) = lock(&self.sessions).remove(prev_sid) {
            lock(&old.state).streams.clear();
        }
        let local = self.local(sid);
        let _op = lock(&local.op);
        lock(&local.state).restore = Some(Restore { prev: prev_sid.to_owned(), streams: streams.to_vec(), exclude });
        self.settle(inner, &[(sid, &local)])
    }

    /// Does the pending restores of `locals`, whose op locks the caller
    /// holds, in one batch: each stream whose call succeeds is taken over
    /// (or given up when neither session holds presence there any more); the
    /// others stay pending, and the first failure is returned.
    fn settle(&self, inner: &Arc<Inner>, locals: &[(&str, &Local)]) -> Result<(), BrokerError> {
        let pending: Vec<(&str, &Local, Restore)> =
            locals.iter().filter_map(|&(sid, l)| Some((sid, l, lock(&l.state).restore.clone()?))).collect();
        if pending.is_empty() {
            return Ok(());
        }
        let keys = &inner.keys;
        let mut calls = Vec::new();
        for (sid, _, restore) in &pending {
            calls.extend(restore.streams.iter().map(|stream| {
                let mut a = args(&[&restore.prev, sid]);
                a.extend([arg(self.timing.ttl_ms), arg(self.timing.lifetime_ms), arg(self.timing.lease_ms)]);
                Self::script(Lua::Move, self.keys(keys, stream), a)
            }));
        }
        let what = || "failed to restore presence in Redis".to_owned();
        let mut replies = self.batch(inner, what, calls, Mode { idempotent: true, parallel: true })?.into_iter();
        let mut failure = None;
        let mut leaves = Vec::new();
        for (_, local, restore) in pending {
            let mut state = lock(&local.state);
            let mut undone = Vec::new();
            for stream in restore.streams {
                let reply = replies.next().unwrap_or_else(|| Err(err("no reply")));
                let parsed = reply.and_then(|r| {
                    items(&r)
                        .and_then(|i| match i {
                            [moved, pid, info, gone, left] => {
                                Some((int(moved)?, text(pid)?, text(info)?, text(gone)?, text(left)?))
                            }
                            _ => None,
                        })
                        .ok_or_else(|| unexpected("presence restore", &r))
                });
                if let Ok((.., gone, left)) = &parsed
                    && !left.is_empty()
                {
                    leaves.push(Announcement { stream: stream.clone(), pid: gone.clone(), stored: left.clone() });
                }
                match parsed {
                    Ok((1, pid, info, ..)) => {
                        // A join the session made since is kept.
                        state.streams.entry(stream).or_insert(Joined {
                            pid,
                            info,
                            exclude: restore.exclude.clone(),
                            replace: false,
                        });
                    }
                    Ok(_) => {
                        log_debug!(log(), "no presence to restore", "old_sid" => &restore.prev, "stream" => &stream)
                    }
                    Err(e) => {
                        failure.get_or_insert(e);
                        undone.push(stream);
                    }
                }
            }
            state.restore = (!undone.is_empty()).then_some(Restore { streams: undone, ..restore });
        }
        // The leaves of IDs whose last session was the one moved (the restored
        // session held another ID there): delivered once no state is locked.
        for a in leaves {
            self.deliver(a);
        }
        failure.map_or(Ok(()), Err)
    }

    /// [`cabby_core::broker::Broker::touch_presence`]: queues the session's
    /// touch (sent by the touch thread); nothing for a session without
    /// presence or a restore to do.
    pub(crate) fn touch(&self, sid: &str) {
        {
            let sessions = lock(&self.sessions);
            let Some(local) = sessions.get(sid) else { return };
            let mut state = lock(&local.state);
            if state.streams.is_empty() && state.restore.is_none() {
                return;
            }
            state.touched = Some(Instant::now());
        }
        let mut queue = lock(&self.queue);
        if !queue.stopped && queue.queued.insert(sid.to_owned()) {
            queue.sids.push(sid.to_owned());
            self.queued.notify_one();
        }
    }

    /// Starts the touch and expiry threads (once).
    pub(crate) fn spawn(self: &Arc<Self>, inner: &Arc<Inner>) -> Result<(), BrokerError> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let threads: [(&str, Loop); 2] = [
            ("cabby-redis-presence-touch", Presence::touch_loop),
            ("cabby-redis-presence-expire", Presence::expire_loop),
        ];
        for (name, body) in threads {
            let (presence, inner) = (self.clone(), inner.clone());
            std::thread::Builder::new()
                .name(name.into())
                .spawn(move || body(&presence, &inner))
                .map_err(|e| err(format!("failed to start the Redis presence thread: {e}")))?;
        }
        Ok(())
    }

    /// Stops the threads (they finish the operation they are in).
    pub(crate) fn stop(&self) {
        lock(&self.queue).stopped = true;
        self.queued.notify_all();
        self.stopping.notify_all();
    }

    fn stopped(&self) -> bool {
        lock(&self.queue).stopped
    }

    /// Waits up to `d`; true when stopped.
    fn wait(&self, d: Duration) -> bool {
        let queue = lock(&self.queue);
        let (queue, _) = self
            .stopping
            .wait_timeout_while(queue, d, |q| !q.stopped)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.stopped
    }

    /// The next sessions to touch and announcements to acknowledge; once
    /// stopped, the acknowledgements still queued, then `None`.
    /// Nothing at `retry`, when unanswered acknowledgements are sent again.
    fn next_work(&self, retry: Option<Instant>) -> Option<(Vec<String>, Acks)> {
        let mut queue = lock(&self.queue);
        loop {
            if queue.stopped {
                return (!queue.acks.is_empty()).then(|| (Vec::new(), std::mem::take(&mut queue.acks)));
            }
            if !queue.sids.is_empty() || !queue.acks.is_empty() {
                let n = queue.sids.len().min(TOUCH_SESSIONS);
                let sids: Vec<String> = queue.sids.drain(..n).collect();
                for sid in &sids {
                    queue.queued.remove(sid);
                }
                return Some((sids, std::mem::take(&mut queue.acks)));
            }
            queue = if let Some(at) = retry {
                let wait = at.saturating_duration_since(Instant::now());
                if wait.is_zero() {
                    return Some(Default::default());
                }
                self.queued.wait_timeout(queue, wait).unwrap_or_else(std::sync::PoisonError::into_inner).0
            } else {
                self.queued.wait(queue).unwrap_or_else(std::sync::PoisonError::into_inner)
            };
        }
    }

    fn touch_loop(&self, inner: &Arc<Inner>) {
        let mut unanswered = MemberAcks::default();
        while let Some((sids, acks)) = self.next_work(unanswered.retry) {
            self.acknowledge(inner, acks, &mut unanswered);
            self.touch_batch(inner, &sids);
        }
        self.acknowledge(inner, Acks::default(), &mut unanswered);
        lock(&self.queue).finished = true;
        self.finished.notify_all();
    }

    /// Stops the threads and waits, at most `within`, until the touch thread
    /// has sent the acknowledgements still queued (a shutdown).
    pub(crate) fn finish(&self, within: Duration) {
        self.stop();
        if !self.started.load(Ordering::SeqCst) {
            return;
        }
        let queue = lock(&self.queue);
        let _ = self.finished.wait_timeout_while(queue, within, |q| !q.finished);
    }

    /// Acknowledges delivered announcements. One whose call fails is delivered
    /// again after its lease. For a Pusher channel, the answers name the
    /// members this node reports (D-250): its calls are sent one after the
    /// other, those without an answer again later.
    fn acknowledge(&self, inner: &Arc<Inner>, acks: Acks, unanswered: &mut MemberAcks) {
        let bytes = |pairs: &[(String, String)]| -> Vec<Vec<u8>> {
            pairs.iter().flat_map(|(pid, stored)| [pid.as_bytes().to_vec(), stored.as_bytes().to_vec()]).collect()
        };
        let what = || "failed to acknowledge presence announcements in Redis".to_owned();
        let mode = Mode { idempotent: true, parallel: true };
        let mut calls = Vec::new();
        for (stream, pairs) in &acks {
            if self.members_of(stream).is_some() {
                unanswered.push(stream, pairs);
            } else {
                let keys = inner.keys.presence(stream);
                calls.extend(pairs.chunks(ACK_LIMIT).map(|p| Self::script(Lua::Ack, keys.clone(), bytes(p))));
            }
        }
        while !calls.is_empty() {
            let rest = calls.split_off(calls.len().min(BATCH_CALLS));
            let _ = self.batch(inner, what, std::mem::replace(&mut calls, rest), mode);
        }

        let Some(members) = self.members.get() else { return };
        if !members.cluster.started() {
            // Nobody is told about the members yet: they stay in Redis.
            unanswered.retry = (!unanswered.channels.is_empty()).then(|| Instant::now() + ACK_RETRY);
            return;
        }
        unanswered.retry = None;
        let mut channels: Vec<String> = unanswered.channels.keys().cloned().collect();
        while !channels.is_empty() {
            let batch = channels.split_off(channels.len().saturating_sub(BATCH_CALLS));
            let calls = batch.iter().filter_map(|channel| {
                let ack = unanswered.channels.get(channel)?.front()?;
                let mut a = vec![ack.call.to_string().into_bytes(), ACK_LIMIT.to_string().into_bytes()];
                a.push(arg(self.timing.lifetime_ms));
                a.extend(bytes(&ack.pairs));
                Some(Self::script(Lua::AckMembers, inner.keys.ack_members(channel, &members.node), a))
            });
            let replies = self.batch(inner, what, calls.collect(), mode).unwrap_or_default();
            let answers =
                replies.into_iter().map(|reply| reply.ok().as_ref().and_then(signed)).chain(std::iter::repeat(None));
            for (channel, answer) in batch.into_iter().zip(answers) {
                let Some(changes) = answer else {
                    unanswered.retry = Some(Instant::now() + ACK_RETRY);
                    continue;
                };
                for (added, user) in &changes {
                    members.cluster.member(&channel, user, *added);
                }
                unanswered.answered(&channel, changes.len());
                if unanswered.channels.contains_key(&channel) {
                    channels.push(channel);
                }
            }
        }
        // Redis no longer has the answer either. The members it did not take
        // go with the next acknowledgement.
        let lifetime = Duration::from_millis(u64::try_from(self.timing.lifetime_ms).unwrap_or(0));
        unanswered.channels.retain(|_, acks| {
            acks.retain(|ack| ack.made.elapsed() < lifetime);
            !acks.is_empty()
        });
    }

    /// Touches the sessions' presence in every stream they joined, records
    /// again the streams this node has not recorded for a while, and adds
    /// back what Redis no longer has. False when an operation failed.
    fn touch_batch(&self, inner: &Arc<Inner>, sids: &[String]) -> bool {
        self.settle_idle(inner, sids);
        // The sessions to touch, by stream: one call touches several.
        let mut touches: HashMap<String, Vec<String>> = HashMap::new();
        let mut unsettled: HashSet<(String, String)> = HashSet::new();
        {
            let sessions = lock(&self.sessions);
            for sid in sids {
                if let Some(local) = sessions.get(sid) {
                    let state = lock(&local.state);
                    for stream in state.streams.keys() {
                        touches.entry(stream.clone()).or_default().push(sid.clone());
                    }
                    let replaces = state.streams.iter().filter(|(_, j)| j.replace);
                    unsettled.extend(replaces.map(|(s, _)| (sid.clone(), s.clone())));
                }
            }
        }
        if touches.is_empty() {
            return true;
        }
        let reindex: Vec<String> = {
            let indexed = lock(&self.indexed);
            touches
                .keys()
                .filter(|s| indexed.get(*s).is_none_or(|at| at.elapsed() >= self.timing.reindex))
                .cloned()
                .collect()
        };
        let mut calls: Vec<Call> =
            reindex.chunks(INDEX_STREAMS).map(|c| self.index_call(&inner.keys, self.timing.ttl_ms, c)).collect();
        let indexes = calls.len();
        let mut touches: Vec<(&str, &[String])> = touches
            .iter()
            .flat_map(|(stream, sids)| sids.chunks(TOUCH_LIMIT).map(|sids| (stream.as_str(), sids)))
            .collect();
        calls.extend(touches.iter().map(|(stream, sids)| self.touch_call(&inner.keys, stream, sids)));
        let mut replies = self.touch_replies(inner, calls);
        if replies.drain(..indexes).all(|reply| matches!(reply, Some(Ok(_)))) {
            self.indexed(&reindex);
        }
        let mut ok = true;
        let mut missing: Vec<(String, String)> = Vec::new();
        let mut moved: Vec<(String, String)> = Vec::new();
        while !touches.is_empty() {
            // The sessions of the calls that failed, each to touch on its own:
            // what is wrong with one of them does not keep the others, whose
            // touches a failed call may not have made, from being touched.
            let mut alone: Vec<(&str, &[String])> = Vec::new();
            for ((stream, sids), reply) in touches.into_iter().zip(replies) {
                let Some(reply) = reply else {
                    ok = false;
                    continue;
                };
                let Some(answers) = reply.ok().and_then(|reply| touch_answers(&reply, sids.len())) else {
                    if sids.len() > 1 {
                        alone.extend(sids.chunks(1).map(|sid| (stream, sid)));
                    }
                    continue;
                };
                for (sid, answer) in sids.iter().zip(answers) {
                    let touch = || (sid.clone(), stream.to_owned());
                    match answer {
                        0 | 2 => missing.push(touch()),
                        3 => moved.push(touch()),
                        // A replace whose outcome is unknown runs again.
                        1 if !unsettled.is_empty() && unsettled.contains(&touch()) => missing.push(touch()),
                        _ => {}
                    }
                }
            }
            touches = alone;
            let calls = touches.iter().map(|(stream, sids)| self.touch_call(&inner.keys, stream, sids));
            replies = self.touch_replies(inner, calls.collect());
        }
        if !moved.is_empty() {
            self.forget_moved(&moved);
        }
        if !missing.is_empty() {
            self.add_back(inner, missing);
        }
        ok
    }

    /// A touch of `sids` in `stream` (see [`TOUCH_LUA`]).
    fn touch_call(&self, keys: &Keys, stream: &str, sids: &[String]) -> Call {
        let mut a = vec![arg(self.timing.ttl_ms), arg(self.timing.lifetime_ms), arg(self.timing.lease_ms)];
        a.extend(sids.iter().map(|sid| sid.as_bytes().to_vec()));
        Self::script(Lua::Touch, self.keys(keys, stream), a)
    }

    /// Runs the `calls` of a touch, in operations of [`BATCH_CALLS`] at most:
    /// the reply of each, reported when the call failed; `None` for those of
    /// an operation that failed.
    fn touch_replies(&self, inner: &Arc<Inner>, calls: Vec<Call>) -> Vec<Option<Result<Value, BrokerError>>> {
        let mut replies = Vec::with_capacity(calls.len());
        let mut calls = calls.into_iter().peekable();
        while calls.peek().is_some() {
            let chunk: Vec<Call> = calls.by_ref().take(BATCH_CALLS).collect();
            let n = chunk.len();
            let what = || "failed to touch presence in Redis".to_owned();
            match self.batch(inner, what, chunk, Mode { idempotent: true, parallel: true }) {
                Ok(r) => replies.extend(r.into_iter().map(Some)),
                Err(_) => replies.extend((0..n).map(|_| None)),
            }
        }
        replies
    }

    /// Forgets the streams whose presence a restore on another node moved
    /// away from the session (touch answer 3): the node touches them no more
    /// and adds nothing back. A session busy with its own presence call is
    /// left to its next touch.
    fn forget_moved(&self, moved: &[(String, String)]) {
        let sessions = lock(&self.sessions);
        for (sid, stream) in moved {
            let Some(local) = sessions.get(sid) else { continue };
            let Some(_guard) = try_op(local) else { continue };
            forget_moved_stream(&mut lock(&local.state), sid, stream);
        }
    }

    /// Does the pending restores of `sids` (see [`Presence::settle`]); a
    /// session busy with its own presence call is left to its next touch.
    fn settle_idle(&self, inner: &Arc<Inner>, sids: &[String]) {
        let locals: Vec<(&str, Arc<Local>)> = {
            let sessions = lock(&self.sessions);
            sids.iter()
                .filter_map(|sid| Some((sid.as_str(), sessions.get(sid)?.clone())))
                .filter(|(_, l)| lock(&l.state).restore.is_some())
                .collect()
        };
        let guards: Vec<_> = locals.iter().filter_map(|(sid, l)| Some((try_op(l)?, (*sid, l.as_ref())))).collect();
        let ready: Vec<(&str, &Local)> = guards.iter().map(|(_, pair)| *pair).collect();
        let _ = self.settle(inner, &ready);
    }

    /// Adds back the sessions' presence Redis does not have, as joins (each
    /// new member announced, without the joining Pusher socket), and runs
    /// again the replaces whose outcome is unknown. A session busy with its
    /// own presence call is left to its next touch.
    fn add_back(&self, inner: &Arc<Inner>, missing: Vec<(String, String)>) {
        let mut by_session: HashMap<String, Vec<String>> = HashMap::new();
        for (sid, stream) in missing {
            by_session.entry(sid).or_default().push(stream);
        }
        let locals: Vec<(String, Vec<String>, Arc<Local>)> = {
            let sessions = lock(&self.sessions);
            by_session
                .into_iter()
                .filter_map(|(sid, streams)| Some((sid.clone(), streams, sessions.get(&sid)?.clone())))
                .collect()
        };
        let mut guards = Vec::new();
        let mut joins: Vec<(&str, String, Joined, &Local)> = Vec::new();
        for (sid, streams, local) in &locals {
            let Some(guard) = try_op(local) else { continue };
            let state = lock(&local.state);
            joins.extend(
                streams.iter().filter_map(|s| Some((sid.as_str(), s.clone(), state.streams.get(s)?.clone(), &**local))),
            );
            guards.push(guard);
        }
        if joins.is_empty() {
            return;
        }
        let keys = &inner.keys;
        let streams: Vec<String> =
            joins.iter().map(|(_, s, ..)| s.clone()).collect::<HashSet<_>>().into_iter().collect();
        let mut calls: Vec<Call> =
            streams.chunks(INDEX_STREAMS).map(|c| self.index_call(keys, self.join_within(), c)).collect();
        let indexes = calls.len();
        calls.extend(
            joins
                .iter()
                .map(|(sid, stream, joined, _)| self.join_call(keys, stream, sid, joined, joined.replace, true)),
        );
        let what = || "failed to add presence back in Redis".to_owned();
        let Ok(replies) = self.batch(inner, what, calls, Mode::ONCE) else { return };
        let mut announcements = Vec::new();
        for ((sid, stream, joined, local), reply) in joins.into_iter().zip(replies.into_iter().skip(indexes)) {
            let (left, join) = match reply.map_err(Refused::Failed).and_then(|r| parse_join(&stream, &joined.pid, &r)) {
                Ok(joins) => joins,
                // A restore on another node moved it since the touch.
                Err(Refused::Moved) => {
                    forget_moved_stream(&mut lock(&local.state), sid, &stream);
                    continue;
                }
                Err(_) => continue,
            };
            if joined.replace {
                lock(&local.state).replaced(&stream, &joined.pid);
            }
            if join.is_some() {
                log_debug!(log(), "presence lost in Redis is added again", "sid" => sid, "stream" => &stream);
            }
            announcements.extend(left.into_iter().chain(join));
        }
        drop(guards);
        for a in announcements {
            self.deliver(a);
        }
    }

    fn expire_loop(&self, inner: &Arc<Inner>) {
        while !self.wait(EXPIRE_INTERVAL) {
            self.forget_stale();
            if self.troubled.swap(false, Ordering::SeqCst) && !self.touch_all(inner) {
                // Redis still fails: touches first, expiry after.
                self.troubled.store(true, Ordering::SeqCst);
                continue;
            }
            self.expire(inner);
        }
    }

    /// Touches every session of this node that still touches, now (after a
    /// failed call, before the node expires anything); false when that
    /// failed too.
    fn touch_all(&self, inner: &Arc<Inner>) -> bool {
        // Not the sessions that stopped touching: they are left to expire.
        let live = self.timing.live;
        let sids: Vec<String> = lock(&self.sessions)
            .iter()
            .filter(|(_, l)| lock(&l.state).touched.is_some_and(|t| t.elapsed() < live))
            .map(|(sid, _)| sid.clone())
            .collect();
        sids.chunks(TOUCH_SESSIONS).all(|chunk| self.touch_batch(inner, chunk))
    }

    /// Logs an expiry refused as a stale claim, at most once a minute;
    /// whether it logged. Every refusal of a stream is a pass that expired
    /// nothing there: when they keep coming, presence there no longer
    /// expires.
    fn stale_claim(&self, stream: &str, age_ms: i64) -> bool {
        {
            let mut logged = lock(&self.stale_logged);
            if logged.is_some_and(|at| at.elapsed() < STALE_CLAIM_LOG_INTERVAL) {
                return false;
            }
            *logged = Some(Instant::now());
        }
        log_warn!(
            log(),
            "presence expiry refused as a stale claim: the stream's Redis node received it later than the claim allows (a delayed request, or Redis Cluster nodes whose clocks differ by more than that)",
            "stream" => stream,
            "claim_age_ms" => age_ms,
            "limit_ms" => self.timing.claim_age_ms
        );
        true
    }

    /// Forgets the sessions that stopped touching (they disconnected; Redis
    /// expires their presence) and old index records.
    fn forget_stale(&self) {
        let stale = self.timing.stale;
        lock(&self.sessions).retain(|_, l| lock(&l.state).touched.is_some_and(|t| t.elapsed() < stale));
        let reindex = self.timing.reindex;
        lock(&self.indexed).retain(|_, at| at.elapsed() < reindex);
    }

    /// One expiry pass: claims the due streams (in batches, for at most
    /// about a second), expires their sessions, records what is next and
    /// delivers the leaves and the announcements due again.
    pub(crate) fn expire(&self, inner: &Arc<Inner>) {
        let started = Instant::now();
        let keys = &inner.keys;
        while !self.stopped() {
            let claim = Self::script(
                Lua::Claim,
                keys.presence_index(),
                vec![
                    arg(CLAIM_LIMIT as i64),
                    arg(self.timing.lease_ms),
                    arg(self.timing.lifetime_ms),
                    arg(GAP_MS),
                    arg(self.timing.hold_ms),
                ],
            );
            let what = || "failed to claim presence to expire in Redis".to_owned();
            let claimed = inner.op(what, vec![claim], Mode::ONCE, |v| {
                items(&v[0])
                    .and_then(|i| match i {
                        [at, claimed] => Some((int(at)?, pairs(claimed)?)),
                        _ => None,
                    })
                    .ok_or_else(|| unexpected("presence claim", &v[0]))
            });
            let Ok((claimed_at, claimed)) = claimed else {
                self.troubled.store(true, Ordering::SeqCst);
                return;
            };
            if claimed.is_empty() {
                return;
            }
            let calls = claimed
                .iter()
                .map(|(stream, _)| {
                    let a = vec![
                        arg(EXPIRE_LIMIT as i64),
                        arg(self.timing.lease_ms),
                        arg(self.timing.ttl_ms),
                        arg(claimed_at),
                        arg(self.timing.claim_age_ms),
                    ];
                    Self::script(Lua::Expire, self.keys(keys, stream), a)
                })
                .collect();
            let what = || "failed to expire presence in Redis".to_owned();
            let Ok(replies) = self.batch(inner, what, calls, Mode { idempotent: false, parallel: true }) else {
                return;
            };
            let mut record = Vec::new();
            let mut deliveries = Vec::new();
            for ((stream, version), reply) in claimed.iter().zip(replies) {
                // A failed stream is claimed again after its lease.
                let Ok(reply) = reply else { continue };
                let (left, again, next) = match parse_expired(&reply) {
                    Some(Expired::Done { left, again, next }) => (left, again, next),
                    Some(Expired::Stale { age_ms }) => {
                        // The stream is claimed again after its lease.
                        self.stale_claim(stream, age_ms);
                        continue;
                    }
                    None => {
                        log_debug!(log(), "unexpected presence expiry reply", "reply" => format!("{reply:?}"));
                        continue;
                    }
                };
                record.extend([stream.as_bytes().to_vec(), version.as_bytes().to_vec(), arg(next)]);
                deliveries.extend(left.into_iter().chain(again).map(|(pid, stored)| Announcement {
                    stream: stream.clone(),
                    pid,
                    stored,
                }));
            }
            if !record.is_empty() {
                let call = Self::script(Lua::Record, keys.presence_index(), record);
                let what = || "failed to record presence expiry in Redis".to_owned();
                let _ = inner.op(what, vec![call], Mode::RETRY, |_| Ok(()));
            }
            for a in deliveries {
                self.deliver(a);
            }
            if claimed.len() < CLAIM_LIMIT || started.elapsed() >= EXPIRE_INTERVAL {
                return;
            }
        }
    }
}

/// The answers of a [`TOUCH_LUA`] call for `sessions` sessions; `None` unless
/// there is one for each.
fn touch_answers(reply: &Value, sessions: usize) -> Option<Vec<i64>> {
    let answers: Vec<i64> = items(reply)?.iter().map(int).collect::<Option<_>>()?;
    (answers.len() == sessions).then_some(answers)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn array(items: Vec<Value>) -> Value {
        Value::Array(items)
    }

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec())
    }

    /// Members a call took out of Redis are reported although its answer was
    /// lost, once, and before those of later calls.
    #[test]
    fn deviation_d250_redis_members_survive_a_lost_answer() {
        use crate::broker::redis::pusher_cluster::tests::on_redis;
        use crate::pusher::cluster::tests::{Backend as _, Memory, TIMING};
        use cabby_core::broker::{Broker as _, Config};

        struct Members(Mutex<Vec<String>>);
        impl crate::pusher::cluster::Events for Members {
            fn occupancy(&self, _: &str, _: cabby_core::hub::Transition) {}
            fn member(&self, _: &str, user: &str, added: bool) {
                lock(&self.0).push(format!("{}{user}", if added { '+' } else { '-' }));
            }
            fn combined(&self, _: u64) {}
        }

        on_redis(|server| {
            let inner = &server.broker.inner;
            let closed = crate::broker::RedisBroker::new(
                None,
                None,
                &Config::new(),
                &crate::redis::RedisConfig::new(),
                &crate::broker::RedisBrokerConfig::new(),
                None,
            )
            .unwrap();
            closed.shutdown().unwrap();
            let cluster = Cluster::new(Arc::<Memory>::default().store("a"), TIMING);
            let members = Arc::new(Members(Mutex::default()));
            cluster.set_events(members.clone());
            let presence = Presence::new(None, Timing::new(15, Duration::from_secs(5)));
            presence.report_members(cluster.clone(), "a".into());

            let room = "presence-room";
            let keys = inner.keys.ack_members(room, "a");
            let run = |call| inner.op(|| "a test".into(), vec![call], Mode::ONCE, |v| Ok(v[0].clone())).unwrap();
            // More users than one answer names.
            let announced = |users: std::ops::Range<usize>| -> Acks {
                let acks = users.map(|i| {
                    let user = format!("{i:03}");
                    let joined =
                        Joined { pid: user.clone(), info: "null".into(), exclude: Some("1.1".into()), replace: false };
                    let reply = run(presence.join_call(&inner.keys, room, &user, &joined, false, false));
                    let stored = parse_join(room, &user, &reply).unwrap().1.unwrap().stored;
                    (user, stored)
                });
                HashMap::from([(room.to_owned(), acks.collect())])
            };
            let mut unanswered = MemberAcks::default();
            // The node is still starting: it takes no member out of Redis.
            presence.acknowledge(inner, announced(0..ACK_LIMIT + 10), &mut unanswered);
            assert!(unanswered.retry.is_some() && lock(&members.0).is_empty());
            assert_eq!(Value::Int(0), run(Call::keyed("EXISTS", keys[10].clone()).into()));
            cluster.start().unwrap();
            presence.acknowledge(&closed.inner, Acks::default(), &mut unanswered);
            assert!(unanswered.retry.is_some());
            assert_eq!([1, 2], *unanswered.channels[room].iter().map(|ack| ack.call).collect::<Vec<_>>());

            // Redis had run the first call.
            let first = &unanswered.channels[room][0];
            let mut a = args(&["1", &ACK_LIMIT.to_string(), "60000"]);
            a.extend(first.pairs.iter().flat_map(|(user, stored)| args(&[user, stored])));
            run(Presence::script(Lua::AckMembers, keys.clone(), a));
            presence.acknowledge(&closed.inner, announced(300..301), &mut unanswered);
            assert!(lock(&members.0).is_empty());

            presence.acknowledge(inner, Acks::default(), &mut unanswered);
            assert!(unanswered.retry.is_none() && unanswered.channels.is_empty());
            let expected: Vec<_> = (0..ACK_LIMIT + 10).chain([300]).map(|i| format!("+{i:03}")).collect();
            assert_eq!(expected, *lock(&members.0));
            // Each announcement is acknowledged, also those of the calls that
            // waited behind a full answer.
            for key in &keys[4..6] {
                assert_eq!(Value::Int(0), run(Call::keyed("EXISTS", key.clone()).into()), "{key}");
            }
            for key in keys {
                run(Call::keyed("DEL", key).into());
            }
            cluster.stop();
        });
    }

    /// Deviation D-143: an expiry call refused as a stale claim returns the
    /// claim's age; the others their leaves, redeliveries and next time.
    #[test]
    fn deviation_d143_expiry_replies() {
        let stale = array(vec![array(vec![]), array(vec![]), Value::Int(-2), Value::Int(7300)]);
        assert_eq!(Some(Expired::Stale { age_ms: 7300 }), parse_expired(&stale));
        let done =
            array(vec![array(vec![array(vec![bulk("u1"), bulk("5\nleave\n\n")])]), array(vec![]), Value::Int(-1)]);
        assert_eq!(
            Some(Expired::Done { left: vec![("u1".into(), "5\nleave\n\n".into())], again: vec![], next: -1 }),
            parse_expired(&done)
        );
        assert_eq!(None, parse_expired(&array(vec![Value::Int(-2)])));
    }

    /// Deviation D-143: an expiry refused as a stale claim is logged at most
    /// once a minute.
    #[test]
    fn deviation_d143_a_stale_claim_is_logged_once_a_minute() {
        let p = Presence::new(None, Timing::new(15, Duration::from_secs(5)));
        assert!(p.stale_claim("room", 7300));
        assert!(!p.stale_claim("room", 7400));
        assert!(!p.stale_claim("hall", 9000));
        *lock(&p.stale_logged) = Instant::now().checked_sub(STALE_CLAIM_LOG_INTERVAL);
        assert!(p.stale_claim("hall", 9000));
    }

    /// Deviation D-143: a join refused because the session holds another ID
    /// and an add-back refused because a restore moved the session are told
    /// apart from a join that was made.
    #[test]
    fn deviation_d143_join_replies() {
        let reply = |code: i64, stored: &str, gone: &str, left: &str| {
            array(vec![Value::Int(code), bulk(stored), bulk(gone), bulk(left)])
        };
        assert!(matches!(parse_join("room", "u1", &reply(-1, "", "", "")), Err(Refused::Mismatch)));
        assert!(matches!(parse_join("room", "u1", &reply(-2, "", "", "")), Err(Refused::Moved)));
        let (left, join) = parse_join("room", "u1", &reply(1, "7\njoin\n\n{}", "u0", "6\nleave\n\n")).unwrap();
        assert_eq!(Some(("u0", 6)), left.as_ref().map(|a| (a.pid.as_str(), a.seq())));
        assert_eq!(Some(("u1", 7)), join.as_ref().map(|a| (a.pid.as_str(), a.seq())));
        assert!(matches!(parse_join("room", "u1", &reply(0, "", "", "")), Ok((None, None))));
    }

    /// An announcement's number is the first line of what Redis stores.
    #[test]
    fn deviation_d143_an_announcement_carries_its_number() {
        let a = Announcement { stream: "room".into(), pid: "u1".into(), stored: "1796045362193749\njoin\n\n{}".into() };
        assert_eq!(1_796_045_362_193_749, a.seq());
    }
}
