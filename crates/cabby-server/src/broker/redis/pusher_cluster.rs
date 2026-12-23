//! Pusher channel occupancy in Redis (D-250): the [`Store`] that the nodes on
//! one Redis share (see [`crate::pusher::cluster`] for how they use it).
//!
//! In one hash tag, so in one Redis Cluster slot:
//!
//! * `<prefix>:{pusher:occ}:head`: `<epoch>:<hold>:<grace>`: the current
//!   epoch, until when its changes are kept back, and until when no lease
//!   runs out (unix milliseconds on the Redis clock).
//!
//! and for each epoch, under `<prefix>:{pusher:occ}:<epoch>:`:
//!
//! * `nodes`: a sorted set, node -> when its lease runs out; 0 once its
//!   counts are being taken back.
//! * `counts`: a hash, channel -> its subscriptions on every node.
//! * `index`: a sorted set of the same channels, all with score 0, which
//!   reads them in name order by prefix, page by page.
//! * `log`: a sorted set of the changes kept back, `<number>:<by>:<channel>`
//!   by number. `counts` has them already.
//! * `lag`: a hash, channel -> the sum of its changes in `log`; the empty
//!   field has the latest number.
//! * `n:<node>`: a sorted set, channel -> the node's subscriptions.
//! * `r:<node>`: the node's latest call and its answer, `<call>\n<JSON>`,
//!   which answers the call when it is sent again; after `expired\n` once the
//!   node's counts are being taken back.
//!
//! `counts`, `index` and `n:<node>` always have the empty name, which no
//! channel has, so a missing key is not taken for an empty one.
//!
//! The keys live for [`LIFETIME_MS`] after the last call. A script handles at
//! most one batch, or one page, of channels.
//!
//! Every call first checks that the store knows the node's previous one, and
//! that the keys and numbers it needs are there and add up. Otherwise data was
//! lost (an eviction, a restart from a snapshot, a failover): the call changes
//! nothing but `head`, which it deletes. That ends the epoch, and every node
//! registers in the next one. What is left of the former one is deleted page
//! by page ([`CLEAN_LUA`]).
//!
//! Members (`member_added`, `member_removed`) follow the announcements of
//! presence instead, in the slot of the channel. The script that records an
//! announcement also records, in the same step, which of them are a Pusher
//! user's (see [`super::presence`]); [`ACK_MEMBERS_LUA`] hands them out.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cabby_core::broker::BrokerError;
use cabby_core::hub::Transition;
use cabby_core::log_warn;
use redis::Value;
use tokio_util::sync::CancellationToken;

use super::{Call, Inner, Keys, Lua, Mode, bytes, err, int, items, log, text, unexpected};
use crate::pusher::QueryError;
use crate::pusher::cluster::{Answer, BATCH_LIMIT, Batch, Caller, SWEEP_LIMIT, Store, Sweep, Swept, Synced, Timing};

/// How long the keys stay without a call: past every lease, so the first node
/// to come back finds those of nodes that did not.
const LIFETIME_MS: i64 = 3_600_000;
/// How long it is known that a node's counts were taken back.
const EXPIRED_MS: i64 = 24 * LIFETIME_MS;
/// Channels per page of a listing, and per read of counts.
const PAGE: usize = 1000;
/// Names per call that deletes what is left of an epoch.
const CLEAN_LIMIT: usize = 250;

/// The Redis clock, and the current epoch in `head` (KEYS[1]).
///
/// Redis 6.2 with `lua-replicate-commands no` refuses a write after `TIME`
/// unless the script replicates its commands, as Redis 7 always does.
macro_rules! head_lua {
    () => {
        r#"
redis.replicate_commands()
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local function whole(n)
  return string.format('%d', n)
end
local function current()
  local epoch, hold, grace = string.match(redis.call('GET', KEYS[1]) or '', '^([^:]+):(%d+):(%d+)$')
  return epoch, tonumber(hold), tonumber(grace)
end
"#
    };
}

/// Starts an epoch when there is none. KEYS: head, the proposed epoch's
/// counts and index. ARGV: the proposed epoch, hold (ms), key lifetime (ms).
/// Returns the current epoch.
pub(crate) const REGISTER_LUA: &str = concat!(
    head_lua!(),
    r#"
local read, epoch = pcall(current)
if read and epoch then
  return epoch
end
redis.call('HSET', KEYS[2], '', '')
redis.call('ZADD', KEYS[3], '0', '')
redis.call('PEXPIRE', KEYS[2], ARGV[3])
redis.call('PEXPIRE', KEYS[3], ARGV[3])
redis.call('SET', KEYS[1], ARGV[1] .. ':' .. whole(now + tonumber(ARGV[2])) .. ':0', 'PX', ARGV[3])
return ARGV[1]
"#
);

/// Whether `list` is a list of strings that each match `pattern`, as in an
/// answer a script kept.
macro_rules! listed_lua {
    () => {
        r#"
local function listed(list, pattern)
  if type(list) ~= 'table' then
    return false
  end
  local n = 0
  for _, name in pairs(list) do
    if type(name) ~= 'string' or not string.find(name, pattern) then
      return false
    end
    n = n + 1
  end
  return n == #list
end
"#
    };
}

/// Shared by [`SYNC_LUA`] and [`SWEEP_LUA`]. KEYS: head, nodes, counts, index,
/// log, lag, the node's channels, its latest call. ARGV: epoch, node, call,
/// the last call answered, key lifetime (ms), the most changes to report of
/// those kept back. These come on top of the changes the call itself makes,
/// so an answer names at most twice [`BATCH_LIMIT`].
///
/// `run` has the script's body read and check everything before `begin`,
/// which is the first write. An error after it, or data that does not add up,
/// ends the epoch.
macro_rules! cluster_lua {
    () => {
        concat!(
            head_lua!(),
            listed_lua!(),
            r#"
local me, call, last, life, most = ARGV[2], ARGV[3], ARGV[4], ARGV[5], tonumber(ARGV[6])
local dirty = false
local function run(body)
  local done, result = pcall(body)
  if done then
    return result
  end
  local message = type(result) == 'table' and result.err or tostring(result)
  if dirty then
    redis.call('DEL', KEYS[1])
  elseif string.find(message, 'corrupt', 1, true) or string.find(message, 'WRONGTYPE', 1, true) then
    redis.call('DEL', KEYS[1])
    return {'lost'}
  end
  error(result, 0)
end
-- A whole number as Redis writes it: HINCRBY takes no other.
local function number(value, least)
  local digits = tostring(value)
  local n = (digits == '0' or string.find(digits, '^%-?[1-9]%d*$')) and tonumber(digits)
  if not n or n < least or n > 9007199254740991 then
    error('corrupt number')
  end
  return n
end
local epoch, hold, grace = nil, 0, 0
-- The answer to a call that is not to be applied. `rest`: whether the last
-- part of an answer kept for this kind of call is good.
local function refusal(rest)
  local latest = redis.call('GET', KEYS[8])
  local ended = latest and string.sub(latest, 1, 8) == 'expired\n'
  if ended then
    latest = string.sub(latest, 9)
  end
  local previous, answer = nil, nil
  if latest then
    previous, answer = string.match(latest, '^(%d+)\n(.*)$')
  end
  if previous == call then
    local read, reply = pcall(cjson.decode, answer)
    if not read or type(reply) ~= 'table' or #reply ~= 4 or reply[1] ~= 'done' or not listed(reply[2], '^[+-].')
      or type(reply[3]) ~= 'number' or not rest(reply[4]) then
      error('corrupt answer')
    end
    number(reply[3], -1)
    return reply
  elseif previous and tonumber(previous) > tonumber(call) then
    return redis.error_reply('ERR a later call was answered already')
  end
  epoch, hold, grace = current()
  if epoch ~= ARGV[1] then
    return {'lost'}
  end
  local lease = redis.call('ZSCORE', KEYS[2], me)
  if ended or (lease and tonumber(lease) == 0) then
    return {'expired'}
  end
  local mark = redis.call('ZSCORE', KEYS[7], '')
  local known = previous == last and lease and mark
  if last == '0' then
    known = not latest and not lease and not mark
  end
  if not known or not redis.call('HGET', KEYS[3], '') or not redis.call('ZSCORE', KEYS[4], '') then
    error('corrupt keys')
  end
end
-- Totals, and the changes to them that are kept back.
local total, lag, logged = {}, {}, false
local function load(channels)
  if #channels == 0 then
    return
  end
  local totals = redis.call('HMGET', KEYS[3], unpack(channels))
  local lags = redis.call('HMGET', KEYS[6], unpack(channels))
  for i, channel in ipairs(channels) do
    total[channel] = number(totals[i] or '0', 0)
    lag[channel] = number(lags[i] or '0', -9007199254740991)
  end
end
-- The first changes kept back; none unless they are to be reported now.
local function kept_back(report)
  logged = #redis.call('ZRANGE', KEYS[5], '0', '0') > 0
  if logged ~= (redis.call('EXISTS', KEYS[6]) == 1) then
    error('corrupt log')
  end
  if logged then
    -- The latest number is in use.
    number(redis.call('HGET', KEYS[6], ''), number(redis.call('ZRANGE', KEYS[5], '-1', '-1', 'WITHSCORES')[2], 1))
  end
  local entries, channels = {}, {}
  if report and logged then
    for _, entry in ipairs(redis.call('ZRANGE', KEYS[5], '0', whole(most - 1))) do
      local by, channel = string.match(entry, '^%d+:(%-?%d+):(.*)$')
      if not channel then
        error('corrupt log')
      end
      entries[#entries + 1] = {entry, tonumber(by), channel}
      channels[#channels + 1] = channel
    end
  end
  load(channels)
  return entries
end
local function begin()
  redis.call('SET', KEYS[1], epoch .. ':' .. whole(hold) .. ':' .. whole(grace), 'PX', life)
  dirty = true
end
local function crossing(changes, channel, before, after)
  if before <= 0 and after > 0 then
    changes[#changes + 1] = '+' .. channel
  elseif before > 0 and after <= 0 then
    changes[#changes + 1] = '-' .. channel
  end
end
local function drain(entries, changes)
  if #entries == 0 then
    return
  end
  local gone = {}
  for i, entry in ipairs(entries) do
    local by, channel = entry[2], entry[3]
    local before = total[channel] - lag[channel]
    crossing(changes, channel, before, before + by)
    lag[channel] = lag[channel] - by
    gone[i] = entry[1]
  end
  redis.call('ZREM', KEYS[5], unpack(gone))
  logged = #redis.call('ZRANGE', KEYS[5], '0', '0') > 0
  if not logged then
    redis.call('DEL', KEYS[6])
    return
  end
  for _, entry in ipairs(entries) do
    local channel = entry[3]
    if lag[channel] == 0 then
      redis.call('HDEL', KEYS[6], channel)
    else
      redis.call('HSET', KEYS[6], channel, whole(lag[channel]))
    end
  end
end
-- Changes a channel's total. `restored`: it had been counted before.
local function change(changes, channel, by, keep, restored)
  local before = total[channel]
  local after = before + by
  total[channel] = after
  if after > 0 then
    redis.call('HSET', KEYS[3], channel, whole(after))
    if before == 0 then
      redis.call('ZADD', KEYS[4], '0', channel)
    end
  else
    redis.call('HDEL', KEYS[3], channel)
    redis.call('ZREM', KEYS[4], channel)
  end
  if restored then
    return
  end
  if not keep and not logged then
    crossing(changes, channel, before, after)
    return
  end
  local entry = whole(redis.call('HINCRBY', KEYS[6], '', '1'))
  redis.call('ZADD', KEYS[5], entry, entry .. ':' .. whole(by) .. ':' .. channel)
  redis.call('HINCRBY', KEYS[6], channel, whole(by))
  lag[channel] = lag[channel] + by
  logged = true
end
-- When to ask for the changes kept back (ms), or -1.
local function wait()
  return logged and math.max(hold - now, 0) or -1
end
local function finish(reply)
  for i = 2, 7 do
    redis.call('PEXPIRE', KEYS[i], life)
  end
  redis.call('SET', KEYS[8], call .. '\n' .. cjson.encode(reply), 'PX', life)
  return reply
end
"#
        )
    };
}

/// A node's new counts ([`Batch`]). ARGV: after the shared ones, `1` for a
/// restore, `1` for a beat, lease and gap (ms), then channels and counts.
/// Returns `{'done', changes, ms to wait for those kept back or -1, expired
/// nodes}`, `{'lost'}` or `{'expired'}`, see [`Answer`] and [`Synced`]; a
/// change is the channel after `+` (occupied) or `-` (vacated).
pub(crate) const SYNC_LUA: &str = concat!(
    cluster_lua!(),
    r#"
return run(function()
  local refused = refusal(function(expired)
    return listed(expired, '.')
  end)
  if refused then
    return refused
  end
  local restore, beat = ARGV[7] == '1', ARGV[8] == '1'
  local lease, gap = tonumber(ARGV[9]), tonumber(ARGV[10])
  local held = hold > now
  local own, channels = {}, {}
  for i = 11, #ARGV, 2 do
    local channel = ARGV[i]
    if not own[channel] then
      own[channel] = number(redis.call('ZSCORE', KEYS[7], channel) or '0', 0)
      channels[#channels + 1] = channel
    end
  end
  local entries = kept_back(not held)
  load(channels)
  for _, channel in ipairs(channels) do
    if total[channel] < own[channel] then
      error('corrupt total')
    end
  end
  local newest = redis.call('ZRANGE', KEYS[2], '-1', '-1', 'WITHSCORES')[2]
  if newest and tonumber(newest) > 0 and now - (tonumber(newest) - lease) > gap then
    -- No node got through for a while: no lease runs out for another one.
    grace = now + lease
  end
  begin()
  redis.call('ZADD', KEYS[2], whole(now + lease), me)
  redis.call('ZADD', KEYS[7], '0', '')
  local changes, expired = {}, {}
  drain(entries, changes)
  for i = 11, #ARGV, 2 do
    local channel, count = ARGV[i], tonumber(ARGV[i + 1])
    local by = count - own[channel]
    if by ~= 0 then
      own[channel] = count
      if count > 0 then
        redis.call('ZADD', KEYS[7], whole(count), channel)
      else
        redis.call('ZREM', KEYS[7], channel)
      end
      change(changes, channel, by, held, restore and held)
    end
  end
  if beat and not held and now >= grace then
    expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', '(' .. whole(now), 'LIMIT', '0', '16')
  end
  return finish({'done', changes, wait(), expired})
end)
"#
);

/// Takes back a node's counts ([`Sweep`]). KEYS: the shared ones, then the
/// channels and the latest call of the node swept. ARGV: after the shared
/// ones, `1` when it is the calling node, the node swept, the most channels,
/// how long it is known that the node expired (ms). Returns `{'done',
/// changes, ms to wait for those kept back or -1, 1 when there is more}`, or
/// as [`SYNC_LUA`]. A node that is not to be swept (its lease is good again,
/// another node was faster) changes nothing.
///
/// The first call for a node ends it: it counts nothing any more.
pub(crate) const SWEEP_LUA: &str = concat!(
    cluster_lua!(),
    r#"
return run(function()
  local refused = refusal(function(more)
    return more == 0 or more == 1
  end)
  if refused then
    return refused
  end
  local leaving, node, limit = ARGV[7] == '1', ARGV[8], tonumber(ARGV[9])
  local held = hold > now
  local lease = redis.call('ZSCORE', KEYS[2], node)
  local ended = lease and tonumber(lease) == 0
  if not lease or not (leaving or ended or (not held and now >= grace and tonumber(lease) < now)) then
    kept_back(false)
    begin()
    return finish({'done', {}, wait(), 0})
  end
  if not redis.call('ZSCORE', KEYS[9], '') then
    error('corrupt keys')
  end
  -- Nobody else is there to report what is kept back.
  local alone = leaving and #redis.call('ZRANGE', KEYS[2], '0', '1') == 1
  local kept = kept_back(alone or not held)
  -- The first entry is the empty name.
  local counted = redis.call('ZRANGE', KEYS[9], '1', whole(limit), 'WITHSCORES')
  local channels = {}
  for i = 1, #counted, 2 do
    channels[#channels + 1] = counted[i]
  end
  load(channels)
  for i, channel in ipairs(channels) do
    if total[channel] < number(counted[2 * i], 1) then
      error('corrupt total')
    end
  end
  local latest = redis.call('GET', KEYS[10]) or ''
  begin()
  if not leaving and not ended then
    redis.call('ZADD', KEYS[2], '0', node)
    redis.call('SET', KEYS[10], 'expired\n' .. latest, 'PX', ARGV[10])
  end
  local changes = {}
  drain(kept, changes)
  for i, channel in ipairs(channels) do
    change(changes, channel, -tonumber(counted[2 * i]), held and not alone, false)
  end
  if #channels > 0 then
    redis.call('ZREM', KEYS[9], unpack(channels))
  end
  local more = #channels == limit or (alone and logged)
  if more then
    redis.call('PEXPIRE', KEYS[9], life)
  else
    redis.call('DEL', KEYS[9])
    redis.call('ZREM', KEYS[2], node)
  end
  return finish({'done', changes, wait(), more and 1 or 0})
end)
"#
);

/// Deletes part of what is left of a former epoch. KEYS: head, the epoch's
/// counts and index, the channels of a node in it. ARGV: the epoch, the most
/// names. Returns 1 when there is more. The rest of its keys are small, or
/// expire.
pub(crate) const CLEAN_LUA: &str = concat!(
    head_lua!(),
    r#"
if current() == ARGV[1] then
  return 0
end
local more = 0
local last = whole(tonumber(ARGV[2]) - 1)
for _, key in ipairs({3, 4}) do
  local names = redis.call('ZRANGE', KEYS[key], '0', last)
  if #names > 0 then
    redis.call('ZREM', KEYS[key], unpack(names))
    if key == 3 then
      redis.call('HDEL', KEYS[2], unpack(names))
    end
  end
  if #names > tonumber(last) then
    more = 1
  end
end
return more
"#
);

/// A page of the occupied channels. KEYS: head, counts, index. ARGV: the
/// epoch, the range of names, the most channels. Returns `{1, {channel,
/// count, ...}}`, or `{0, {}}` when the epoch is not the current one.
pub(crate) const CHANNELS_LUA: &str = concat!(
    head_lua!(),
    r#"
if current() ~= ARGV[1] then
  return {0, {}}
end
local names = redis.call('ZRANGE', KEYS[3], ARGV[2], ARGV[3], 'BYLEX', 'LIMIT', '0', ARGV[4])
local page = {}
if #names > 0 then
  local counts = redis.call('HMGET', KEYS[2], unpack(names))
  for i, name in ipairs(names) do
    page[#page + 1] = name
    page[#page + 1] = counts[i] or '0'
  end
end
return {1, page}
"#
);

/// Acknowledges delivered announcements as [`super::presence::ACK_LUA`] does,
/// and takes the first members of the stream to report. KEYS: those of the
/// presence scripts, then `pack:<node>`, the node's latest call here with its
/// answer. ARGV: the call's number, the most members, key lifetime (ms), then
/// pairs (presence ID, announcement).
///
/// Whichever node acknowledges next reports a member, once for all nodes.
/// Returns the presence IDs after `+` (joined) or `-` (left), in order: the
/// changes from no session to one, and back. A call sent again returns the
/// same; one older than the latest, nothing, and it acknowledges nothing.
pub(crate) const ACK_MEMBERS_LUA: &str = concat!(
    listed_lua!(),
    r#"
local latest = redis.call('GET', KEYS[11])
if latest then
  local call, answer = string.match(latest, '^(%d+)\n(.*)$')
  if call == ARGV[1] then
    local read, members = pcall(cjson.decode, answer)
    if read and listed(members, '^[+-]') then
      return members
    end
  elseif call and tonumber(call) > tonumber(ARGV[1]) then
    return {}
  end
end
local entries = redis.call('ZRANGE', KEYS[10], '0', string.format('%d', tonumber(ARGV[2]) - 1))
for i = 4, #ARGV, 2 do
  if redis.call('HGET', KEYS[5], ARGV[i]) == ARGV[i + 1] then
    redis.call('HDEL', KEYS[5], ARGV[i])
    redis.call('ZREM', KEYS[6], ARGV[i])
  end
end
local members = {}
for i, entry in ipairs(entries) do
  members[i] = string.match(entry, '^%d+(.*)$')
end
if #entries > 0 then
  redis.call('ZREM', KEYS[10], unpack(entries))
end
redis.call('SET', KEYS[11], ARGV[1] .. '\n' .. cjson.encode(members), 'PX', ARGV[3])
return members
"#
);

impl Keys {
    fn pusher_head(&self) -> String {
        format!("{}:{{pusher:occ}}:head", self.prefix)
    }

    /// `head`, then the named keys of `epoch`.
    fn pusher(&self, epoch: &str, names: &[&str]) -> Vec<String> {
        let key = |name: &&str| format!("{}:{{pusher:occ}}:{epoch}:{name}", self.prefix);
        std::iter::once(self.pusher_head()).chain(names.iter().map(key)).collect()
    }

    /// The keys [`SYNC_LUA`] takes for the node `node`; with those of `dead`,
    /// the keys of [`SWEEP_LUA`].
    fn pusher_node(&self, epoch: &str, node: &str, dead: Option<&str>) -> Vec<String> {
        let own = [node].into_iter().chain(dead).flat_map(|node| [format!("n:{node}"), format!("r:{node}")]);
        let own: Vec<_> = own.collect();
        let mut names = vec!["nodes", "counts", "index", "log", "lag"];
        names.extend(own.iter().map(String::as_str));
        self.pusher(epoch, &names)
    }

    /// [`Keys::presence`], then `pmem`, a hash, presence ID -> `1` for the
    /// users of the stream who joined as a Pusher user, and `pmev`, a sorted
    /// set of the members to report, `<announcement number><+ or -><presence
    /// ID>` by number.
    pub(super) fn presence_members(&self, stream: &str) -> Vec<String> {
        let mut keys = self.presence(stream);
        keys.extend(["pmem", "pmev"].map(|key| format!("{}:{{s:{stream}}}:{key}", self.prefix)));
        keys
    }

    /// The keys of [`ACK_MEMBERS_LUA`] for `node`.
    pub(super) fn ack_members(&self, stream: &str, node: &str) -> Vec<String> {
        let mut keys = self.presence_members(stream);
        keys.push(format!("{}:{{s:{stream}}}:pack:{node}", self.prefix));
        keys
    }
}

fn arg(value: impl ToString) -> Vec<u8> {
    value.to_string().into_bytes()
}

fn millis(d: Duration) -> Vec<u8> {
    arg(d.as_millis())
}

/// Names after `+` or `-`.
pub(super) fn signed(v: &Value) -> Option<Vec<(bool, String)>> {
    items(v)?
        .iter()
        .map(|item| {
            let item = text(item)?;
            let added = item.starts_with('+');
            let name = item.strip_prefix(['+', '-'])?;
            Some((added, name.to_owned()))
        })
        .collect()
}

fn changes(v: &Value) -> Option<Vec<(String, Transition)>> {
    let transition = |added| if added { Transition::Occupied } else { Transition::Vacated };
    Some(signed(v)?.into_iter().map(|(added, channel)| (channel, transition(added))).collect())
}

/// An answer whose `{changes, wait, rest}` `parse` reads.
fn parse_answer<T>(
    v: &Value,
    parse: impl FnOnce(Vec<(String, Transition)>, Option<Duration>, &Value) -> Option<T>,
) -> Option<Answer<T>> {
    let (what, rest) = items(v)?.split_first()?;
    match (text(what)?.as_str(), rest) {
        ("done", [changed, wait, rest]) => {
            let kept = u64::try_from(int(wait)?).ok().map(Duration::from_millis);
            Some(Answer::Done(parse(changes(changed)?, kept, rest)?))
        }
        ("lost", []) => Some(Answer::Lost),
        ("expired", []) => Some(Answer::Expired),
        _ => None,
    }
}

fn parse_synced(v: &Value) -> Option<Answer<Synced>> {
    parse_answer(v, |changes, kept, expired| {
        let expired = items(expired)?.iter().map(text).collect::<Option<_>>()?;
        Some(Synced { changes, expired, kept })
    })
}

fn parse_swept(v: &Value) -> Option<Answer<Swept>> {
    parse_answer(v, |changes, kept, more| Some(Swept { changes, kept, more: int(more)? == 1 }))
}

/// A count; that of a channel Redis does not have, or of the empty name, is 0.
fn count(v: &Value) -> Option<usize> {
    if matches!(v, Value::Nil) || bytes(v).is_some_and(<[u8]>::is_empty) {
        return Some(0);
    }
    usize::try_from(int(v)?).ok()
}

/// Fails once the client of a request is gone.
fn check_open(closed: Option<&CancellationToken>) -> Result<(), QueryError> {
    if closed.is_some_and(CancellationToken::is_cancelled) { Err(QueryError::Cancelled) } else { Ok(()) }
}

/// Channels and their totals, as Redis has them.
type Page = Vec<(Vec<u8>, usize)>;

/// A reply of [`CHANNELS_LUA`]; no page when the epoch is not the current one.
fn parse_page(v: &Value) -> Option<Option<Page>> {
    let [current, page] = items(v)? else { return None };
    let (pairs, _) = items(page)?.as_chunks();
    let page: Option<Page> = pairs.iter().map(|[name, total]| Some((bytes(name)?.to_vec(), count(total)?))).collect();
    Some((int(current)? == 1).then_some(page?))
}

/// The pages of a listing.
#[derive(Default)]
struct Listing {
    found: Vec<(String, usize)>,
    /// The last name read: the next page starts after it.
    last: Vec<u8>,
    /// Names that are not UTF-8, which Cabby never writes.
    unreadable: usize,
}

impl Listing {
    /// Adds a page. Every name has to come after the one before, so that the
    /// listing ends.
    fn add(&mut self, page: Page) -> Result<(), BrokerError> {
        for (name, total) in page {
            if name <= self.last {
                return Err(err("Redis listed the Pusher channels out of order"));
            }
            self.last.clone_from(&name);
            match String::from_utf8(name) {
                Ok(name) => self.found.push((name, total)),
                Err(_) => self.unreadable += 1,
            }
        }
        Ok(())
    }

    fn finish(self) -> Vec<(String, usize)> {
        if self.unreadable > 0 {
            log_warn!(log(), "Pusher channel names in Redis that are not UTF-8 were left out",
                "channels" => self.unreadable);
        }
        self.found
    }
}

/// The occupancy of the nodes on one Redis.
pub(super) struct RedisStore {
    inner: Arc<Inner>,
    timing: Timing,
    /// The scripts are loaded ([`Lua::PUSHER`]).
    loaded: AtomicBool,
}

impl RedisStore {
    pub(super) fn new(inner: Arc<Inner>, timing: Timing) -> Self {
        Self { inner, timing, loaded: AtomicBool::new(false) }
    }

    fn eval<T>(
        &self,
        what: &str,
        (lua, keys, args): (Lua, Vec<String>, Vec<Vec<u8>>),
        parse: impl FnOnce(&Value) -> Option<T>,
    ) -> Result<T, BrokerError> {
        if !self.loaded.load(Ordering::Relaxed) && self.inner.load(&Lua::PUSHER).is_ok() {
            self.loaded.store(true, Ordering::Relaxed);
        }
        let calls = vec![Call::Eval { lua, keys, args }];
        self.inner.op(
            || what.to_owned(),
            calls,
            Mode::RETRY,
            |v| parse(&v[0]).ok_or_else(|| unexpected("Pusher channels", &v[0])),
        )
    }
}

/// The shared arguments of [`SYNC_LUA`] and [`SWEEP_LUA`].
fn caller_args(from: &Caller) -> Vec<Vec<u8>> {
    vec![arg(&from.epoch), arg(&from.node), arg(from.call), arg(from.last), arg(LIFETIME_MS), arg(BATCH_LIMIT)]
}

impl Store for RedisStore {
    fn register(&self, proposed: &str) -> Result<String, BrokerError> {
        let keys = self.inner.keys.pusher(proposed, &["counts", "index"]);
        let args = vec![arg(proposed), millis(self.timing.hold), arg(LIFETIME_MS)];
        self.eval("failed to join the Pusher nodes in Redis", (Lua::PusherRegister, keys, args), text)
    }

    fn sync(&self, batch: &Batch) -> Result<Answer<Synced>, BrokerError> {
        let Batch { from, restore, beat, updates } = batch;
        let mut args = caller_args(from);
        args.extend([
            arg(u8::from(*restore)),
            arg(u8::from(*beat)),
            millis(self.timing.lease),
            millis(self.timing.gap),
        ]);
        args.extend(updates.iter().flat_map(|(channel, count)| [channel.as_bytes().to_vec(), arg(count)]));
        let keys = self.inner.keys.pusher_node(&from.epoch, &from.node, None);
        self.eval("failed to count Pusher subscriptions in Redis", (Lua::PusherSync, keys, args), parse_synced)
    }

    fn sweep(&self, sweep: &Sweep) -> Result<Answer<Swept>, BrokerError> {
        let Sweep { from, dead } = sweep;
        let node = dead.as_deref().unwrap_or(&from.node);
        let mut args = caller_args(from);
        args.extend([arg(u8::from(dead.is_none())), arg(node), arg(SWEEP_LIMIT), arg(EXPIRED_MS)]);
        let keys = self.inner.keys.pusher_node(&from.epoch, &from.node, Some(node));
        let what = "failed to take back the Pusher subscriptions of a node in Redis";
        self.eval(what, (Lua::PusherSweep, keys, args), parse_swept)
    }

    fn clean(&self, epoch: &str, node: &str) -> Result<bool, BrokerError> {
        let keys = self.inner.keys.pusher(epoch, &["counts", "index", &format!("n:{node}")]);
        let args = vec![arg(epoch), arg(CLEAN_LIMIT)];
        let what = "failed to delete former Pusher subscription counts from Redis";
        self.eval(what, (Lua::PusherClean, keys, args), |v| Some(int(v)? == 1))
    }

    fn occupied(
        &self,
        epoch: &str,
        prefix: &str,
        closed: Option<&CancellationToken>,
    ) -> Result<Option<Vec<(String, usize)>>, QueryError> {
        // The names are UTF-8, in which no byte is 0xff.
        let end = [b"(", prefix.as_bytes(), b"\xff"].concat();
        let mut start = if prefix.is_empty() { b"(".to_vec() } else { [b"[", prefix.as_bytes()].concat() };
        let mut listing = Listing::default();
        loop {
            check_open(closed)?;
            let keys = self.inner.keys.pusher(epoch, &["counts", "index"]);
            let args = vec![arg(epoch), start, end.clone(), arg(PAGE)];
            let call = (Lua::PusherChannels, keys, args);
            let Some(page) = self.eval("failed to list Pusher channels in Redis", call, parse_page)? else {
                return Ok(None);
            };
            let full = page.len() == PAGE;
            listing.add(page)?;
            if !full {
                return Ok(Some(listing.finish()));
            }
            start = [b"(", listing.last.as_slice()].concat();
        }
    }

    fn counts(
        &self,
        epoch: &str,
        channels: &[&str],
        closed: Option<&CancellationToken>,
    ) -> Result<Option<Vec<usize>>, QueryError> {
        let keys = self.inner.keys.pusher(epoch, &["counts"]);
        let mut found = Vec::with_capacity(channels.len());
        for page in channels.chunks(PAGE) {
            check_open(closed)?;
            let counts = page.iter().fold(Call::keyed("HMGET", keys[1].clone()), |call, channel| call.arg(*channel));
            // The epoch is read after its counts: they were the current ones.
            let calls = vec![counts.into(), Call::keyed("GET", keys[0].clone()).into()];
            let what = || "failed to read Pusher subscription counts from Redis".to_owned();
            let (counts, current) = self.inner.op(what, calls, Mode::RETRY, |v| {
                let counts = items(&v[0]).filter(|counts| counts.len() == page.len());
                let counts: Option<Vec<_>> = counts.and_then(|counts| counts.iter().map(count).collect());
                let head = text(&v[1]).unwrap_or_default();
                let current = head.split_once(':').is_some_and(|(current, _)| current == epoch);
                Ok((counts.ok_or_else(|| unexpected("HMGET", &v[0]))?, current))
            })?;
            if !current {
                return Ok(None);
            }
            found.extend(counts);
        }
        Ok(Some(found))
    }

    fn user_counts(
        &self,
        channels: &[&str],
        closed: Option<&CancellationToken>,
    ) -> Result<Vec<Result<usize, BrokerError>>, QueryError> {
        let mut found = Vec::with_capacity(channels.len());
        for page in channels.chunks(PAGE) {
            check_open(closed)?;
            let calls =
                page.iter().map(|ch| Call::keyed("HLEN", self.inner.keys.presence(ch).swap_remove(0)).into()).collect();
            let what = || "failed to count present users in Redis".to_owned();
            let mode = Mode { idempotent: true, parallel: true };
            let counts = self.inner.op_each(what, calls, mode)?;
            found.extend(counts.into_iter().map(|v| v.and_then(|v| count(&v).ok_or_else(|| unexpected("HLEN", &v)))));
        }
        Ok(found)
    }
}

#[cfg(test)]
pub(super) mod tests;
