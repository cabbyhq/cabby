//! Pusher channel occupancy in Redis (D-250): the [`Store`] that the nodes on
//! one Redis share (see [`crate::pusher::cluster`] for how they use it).
//!
//! In one hash tag, so in one Redis Cluster slot:
//!
//! * `<prefix>:{pusher:occ}:nodes`: a sorted set, node -> when its lease runs
//!   out (unix milliseconds on the Redis clock).
//! * `<prefix>:{pusher:occ}:counts`: a hash, channel -> its subscriptions on
//!   every node. The empty field holds `<epoch>:<hold>`: the epoch of the
//!   counts, and until when nodes report again after a loss of data.
//! * `<prefix>:{pusher:occ}:index`: a sorted set of the same channels, all
//!   with score 0, which reads them in name order by prefix, page by page.
//! * `<prefix>:{pusher:occ}:n:<node>`: a sorted set, channel -> the node's
//!   subscriptions. The score of the empty member is the epoch.
//! * `<prefix>:{pusher:occ}:r:<node>`: the node's latest call and its answer,
//!   `<call>\n<JSON>`, which answers the call when it is sent again.
//!
//! The keys live for [`LIFETIME_MS`] after the last call. A script handles at
//! most one batch, or one page, of channels.
//!
//! Counts that no longer add up start a new epoch, which makes every node
//! report again: a key was lost, or the node's previous call was (a restart
//! from a snapshot, a failover).
//!
//! Members (`member_added`, `member_removed`) follow the announcements of
//! presence instead, in the slot of the channel (see [`ACK_MEMBERS_LUA`]).

use std::sync::Arc;
use std::time::Duration;

use cabby_core::broker::BrokerError;
use cabby_core::hub::Transition;
use redis::Value;

use super::{Call, Inner, Keys, Lua, Mode, int, items, text, unexpected};
use crate::pusher::cluster::{Batch, Read, SWEEP_LIMIT, Store, Sweep, Swept, Synced, Timing};

/// How long the keys stay without a call: past every lease, so the first node
/// to come back finds those of nodes that did not.
const LIFETIME_MS: i64 = 3_600_000;
/// Channels per page of a listing, and per read of counts.
const PAGE: usize = 1000;

/// Shared by [`SYNC_LUA`] and [`SWEEP_LUA`]. KEYS: nodes, counts, index, the
/// node's channels, its latest call.
macro_rules! cluster_lua {
    () => {
        r#"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local function whole(n)
  return string.format('%d', n)
end
local previous, answer = nil, nil
local latest = redis.call('GET', KEYS[5])
if latest then
  previous, answer = string.match(latest, '^([^\n]*)\n(.*)$')
end
local function remember(call, reply, life)
  redis.call('SET', KEYS[5], call .. '\n' .. cjson.encode(reply), 'PX', life)
  return reply
end
-- The epoch and the end of its hold; nothing when a key was lost.
local function tracker()
  local head = redis.call('HGET', KEYS[2], '')
  if not head or not redis.call('ZSCORE', KEYS[3], '') then
    return nil, 0
  end
  local epoch, hold = string.match(head, '^(%d+):(%d+)$')
  return epoch, tonumber(hold)
end
local function start(hold)
  redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4])
  local epoch = whole(tonumber(t[1]) * 1000000 + tonumber(t[2]))
  redis.call('HSET', KEYS[2], '', epoch .. ':' .. whole(hold))
  redis.call('ZADD', KEYS[3], '0', '')
  return epoch
end
-- The channel's total after the change of one node's count.
local function add(channel, by)
  local total = redis.call('HINCRBY', KEYS[2], channel, whole(by))
  if total <= 0 then
    redis.call('HDEL', KEYS[2], channel)
    redis.call('ZREM', KEYS[3], channel)
  elseif total == by then
    redis.call('ZADD', KEYS[3], '0', channel)
  end
  return total
end
"#
    };
}

/// A node's new counts ([`Batch`]). ARGV: node, call, the last call answered,
/// epoch, `1` for a restore, `1` for a beat, lease, gap, hold and key lifetime
/// (ms), then channels and counts. Returns `{what, epoch, ms left of the
/// hold, changes, expired nodes}`, see [`Synced`]; a change is the channel
/// after `+` (occupied) or `-` (vacated).
pub(crate) const SYNC_LUA: &str = concat!(
    cluster_lua!(),
    r#"
if previous == ARGV[2] then
  return cjson.decode(answer)
end
local me, known, restore = ARGV[1], ARGV[4], ARGV[5] == '1'
local lease, gap, life = tonumber(ARGV[7]), tonumber(ARGV[8]), ARGV[10]
local hold_ms = tonumber(ARGV[9])
local epoch, hold = tracker()
local listed = redis.call('ZSCORE', KEYS[1], me)
local mark = redis.call('ZSCORE', KEYS[4], '')
if not epoch and known == '' then
  hold = restore and now + hold_ms or 0
  epoch = start(hold)
  mark = nil
elseif known == '' then
  if mark then
    redis.call('DEL', KEYS[4])
    mark = nil
  end
elseif epoch == known and not listed and not mark and previous == 'expired' then
  return {'expired', epoch, 0, {}, {}}
elseif not epoch or (epoch == known and (not listed or not mark or previous ~= ARGV[3])) then
  start(now + hold_ms)
  return {'lost', '', hold_ms, {}, {}}
elseif epoch ~= known then
  return {'lost', '', math.max(hold - now, 0), {}, {}}
end
local newest = redis.call('ZRANGE', KEYS[1], '-1', '-1', 'WITHSCORES')[2]
if newest and now - (tonumber(newest) - lease) > gap then
  -- No node got through for a while: their leases start again.
  for _, node in ipairs(redis.call('ZRANGE', KEYS[1], '0', '-1')) do
    redis.call('ZADD', KEYS[1], whole(now + lease), node)
  end
end
redis.call('ZADD', KEYS[1], whole(now + lease), me)
if not mark then
  redis.call('ZADD', KEYS[4], epoch, '')
end
local held = hold > now
local changes, expired = {}, {}
local apply = restore or not held
if apply then
  for i = 11, #ARGV, 2 do
    local channel, count = ARGV[i], tonumber(ARGV[i + 1])
    local before = tonumber(redis.call('ZSCORE', KEYS[4], channel) or '0')
    if count ~= before then
      if count > 0 then
        redis.call('ZADD', KEYS[4], whole(count), channel)
      else
        redis.call('ZREM', KEYS[4], channel)
      end
      local total = add(channel, count - before)
      if not restore and total <= 0 then
        changes[#changes + 1] = '-' .. channel
      elseif not restore and total == count - before then
        changes[#changes + 1] = '+' .. channel
      end
    end
  end
end
for i = 1, 4 do
  redis.call('PEXPIRE', KEYS[i], life)
end
if not apply and #ARGV > 10 then
  -- Sent again under the same number once the hold is over.
  redis.call('SET', KEYS[5], ARGV[3] .. '\n', 'PX', life)
  return {'held', epoch, hold - now, {}, {}}
end
if ARGV[6] == '1' and not held then
  expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. whole(now), 'LIMIT', '0', '16')
end
return remember(ARGV[2], {'applied', epoch, 0, changes, expired}, life)
"#
);

/// Takes back a node's counts ([`Sweep`]). KEYS: as [`SYNC_LUA`], then the
/// channels and the latest call of the node swept. ARGV: that node, call,
/// epoch, `1` when it is the calling node, the most channels, hold and key
/// lifetime (ms). Returns `{changes, more}`. A node that is not to be swept
/// (its lease is good again, another node was faster) changes nothing.
pub(crate) const SWEEP_LUA: &str = concat!(
    cluster_lua!(),
    r#"
if previous == ARGV[2] then
  return cjson.decode(answer)
end
local node, leaving, limit, life = ARGV[1], ARGV[4] == '1', tonumber(ARGV[5]), ARGV[7]
local epoch, hold = tracker()
if epoch ~= ARGV[3] then
  -- The node's next report finds out.
  return {{}, 0}
end
local held = hold > now
local deadline = redis.call('ZSCORE', KEYS[1], node)
if not deadline or (not leaving and (held or tonumber(deadline) >= now)) then
  return remember(ARGV[2], {{}, 0}, life)
end
if tonumber(redis.call('ZSCORE', KEYS[6], '') or '0') ~= tonumber(epoch) then
  -- What the node had counted was lost: the totals can't be corrected.
  start(now + tonumber(ARGV[6]))
  return {{}, 0}
end
local changes, names, more = {}, {}, 1
local entries = redis.call('ZRANGE', KEYS[6], '0', whole(limit - 1), 'WITHSCORES')
for i = 1, #entries, 2 do
  local channel = entries[i]
  if channel == '' then
    -- The epoch is the highest score: nothing comes after it.
    more = 0
  else
    names[#names + 1] = channel
    -- While counts are held back, those of other nodes may be missing.
    if add(channel, -tonumber(entries[i + 1])) <= 0 and not held then
      changes[#changes + 1] = '-' .. channel
    end
  end
end
if #names > 0 then
  redis.call('ZREM', KEYS[6], unpack(names))
end
if more == 0 then
  redis.call('DEL', KEYS[6])
  redis.call('ZREM', KEYS[1], node)
  if not leaving then
    redis.call('SET', KEYS[7], 'expired\n', 'PX', life)
  end
end
return remember(ARGV[2], {changes, more}, life)
"#
);

/// A page of the occupied channels. KEYS: counts, index. ARGV: the range of
/// names, the most channels. Returns `{epoch and hold, {channel, count, ...}}`.
pub(crate) const CHANNELS_LUA: &str = r#"
local head = redis.call('HGET', KEYS[1], '') or ''
local names = redis.call('ZRANGE', KEYS[2], ARGV[1], ARGV[2], 'BYLEX', 'LIMIT', '0', ARGV[3])
local page = {}
if #names > 0 then
  local counts = redis.call('HMGET', KEYS[1], unpack(names))
  for i, name in ipairs(names) do
    page[#page + 1] = name
    page[#page + 1] = counts[i] or '0'
  end
end
return {head, page}
"#;

/// Acknowledges delivered announcements as [`super::presence::ACK_LUA`] does,
/// and decides which of them are a Pusher user's. KEYS: those of the presence
/// scripts, then `pmem`, a hash, presence ID -> `1` for the users
/// `member_added` was reported for, and `pack:<node>`, the node's latest call
/// here with its answer. ARGV: the call, key lifetime (ms), then pairs
/// (presence ID, announcement).
///
/// Of all nodes that delivered an announcement, one acknowledges it, and that
/// one reports it. One that a newer one replaced is not reported. A join
/// counts when a Pusher socket made it (the announcement names the socket),
/// a leave when its join was reported, by any node. Returns the presence IDs
/// after `+` (joined) or `-` (left). A call sent again returns the same.
pub(crate) const ACK_MEMBERS_LUA: &str = r#"
local latest = redis.call('GET', KEYS[10])
if latest then
  local call, answer = string.match(latest, '^([^\n]*)\n(.*)$')
  if call == ARGV[1] then
    return cjson.decode(answer)
  end
end
local members = {}
for i = 3, #ARGV, 2 do
  local pid, stored = ARGV[i], ARGV[i + 1]
  if redis.call('HGET', KEYS[5], pid) == stored then
    redis.call('HDEL', KEYS[5], pid)
    redis.call('ZREM', KEYS[6], pid)
    local kind, socket = string.match(stored, '^%d+\n(%a+)\n([^\n]*)\n')
    if kind == 'join' and socket ~= '' then
      if redis.call('HSETNX', KEYS[9], pid, '1') == 1 then
        members[#members + 1] = '+' .. pid
      end
    elseif kind == 'leave' and redis.call('HDEL', KEYS[9], pid) == 1 then
      members[#members + 1] = '-' .. pid
    end
  end
end
if #members > 0 then
  redis.call('PEXPIRE', KEYS[9], ARGV[2])
  redis.call('SET', KEYS[10], ARGV[1] .. '\n' .. cjson.encode(members), 'PX', '60000')
end
return members
"#;

impl Keys {
    fn occupancy(&self, key: &str) -> String {
        format!("{}:{{pusher:occ}}:{key}", self.prefix)
    }

    /// The keys of [`SYNC_LUA`] for `node`.
    pub(super) fn pusher_node(&self, node: &str) -> Vec<String> {
        let mut keys: Vec<_> = ["nodes", "counts", "index"].iter().map(|key| self.occupancy(key)).collect();
        keys.extend(self.pusher_channels(node));
        keys
    }

    fn pusher_channels(&self, node: &str) -> [String; 2] {
        [self.occupancy(&format!("n:{node}")), self.occupancy(&format!("r:{node}"))]
    }

    /// [`Keys::presence`] and `pmem`, whose expiry the presence scripts renew.
    pub(super) fn presence_members(&self, stream: &str) -> Vec<String> {
        let mut keys = self.presence(stream);
        keys.push(format!("{}:{{s:{stream}}}:pmem", self.prefix));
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

fn parse_synced(v: &Value) -> Option<Synced> {
    let [what, epoch, left, changed, expired] = items(v)? else { return None };
    let epoch = text(epoch)?;
    let left = Duration::from_millis(u64::try_from(int(left)?).ok()?);
    Some(match text(what)?.as_str() {
        "applied" => Synced::Applied {
            epoch,
            changes: changes(changed)?,
            expired: items(expired)?.iter().map(text).collect::<Option<_>>()?,
        },
        "held" => Synced::Held { epoch, left },
        "lost" => Synced::Lost { left },
        "expired" => Synced::Expired,
        _ => return None,
    })
}

fn parse_swept(v: &Value) -> Option<Swept> {
    let [changed, more] = items(v)? else { return None };
    Some(Swept { changes: changes(changed)?, more: int(more)? == 1 })
}

/// The epoch in the empty field of `counts`.
fn parse_epoch(v: &Value) -> String {
    text(v).and_then(|head| Some(head.split_once(':')?.0.to_owned())).unwrap_or_default()
}

fn count(v: &Value) -> usize {
    int(v).and_then(|n| usize::try_from(n).ok()).unwrap_or(0)
}

/// The occupancy of the nodes on one Redis, for the node `node`.
pub(super) struct RedisStore {
    inner: Arc<Inner>,
    node: String,
    timing: Timing,
}

impl RedisStore {
    pub(super) fn new(inner: Arc<Inner>, node: String, timing: Timing) -> Self {
        Self { inner, node, timing }
    }

    fn eval<T>(
        &self,
        what: &str,
        (lua, keys, args): (Lua, Vec<String>, Vec<Vec<u8>>),
        parse: impl FnOnce(&Value) -> Option<T>,
    ) -> Result<T, BrokerError> {
        let calls = vec![Call::Eval { lua, keys, args }];
        self.inner.op(
            || what.to_owned(),
            calls,
            Mode::RETRY,
            |v| parse(&v[0]).ok_or_else(|| unexpected("Pusher channels", &v[0])),
        )
    }
}

impl Store for RedisStore {
    fn sync(&self, batch: &Batch) -> Result<Synced, BrokerError> {
        let timing = &self.timing;
        let mut args = vec![
            arg(&self.node),
            arg(batch.call),
            arg(batch.last),
            arg(&batch.epoch),
            arg(u8::from(batch.restore)),
            arg(u8::from(batch.beat)),
            millis(timing.lease),
            millis(timing.gap),
            millis(timing.hold),
            arg(LIFETIME_MS),
        ];
        args.extend(batch.updates.iter().flat_map(|(channel, count)| [channel.as_bytes().to_vec(), arg(count)]));
        let call = (Lua::PusherSync, self.inner.keys.pusher_node(&self.node), args);
        self.eval("failed to count Pusher subscriptions in Redis", call, parse_synced)
    }

    fn sweep(&self, sweep: &Sweep) -> Result<Swept, BrokerError> {
        let node = sweep.dead.as_deref().unwrap_or(&self.node);
        let mut keys = self.inner.keys.pusher_node(&self.node);
        keys.extend(self.inner.keys.pusher_channels(node));
        let args = vec![
            arg(node),
            arg(sweep.call),
            arg(&sweep.epoch),
            arg(u8::from(sweep.dead.is_none())),
            arg(SWEEP_LIMIT),
            millis(self.timing.hold),
            arg(LIFETIME_MS),
        ];
        let what = "failed to take back the Pusher subscriptions of a node in Redis";
        self.eval(what, (Lua::PusherSweep, keys, args), parse_swept)
    }

    fn occupied(&self, prefix: &str) -> Result<Read<Vec<(String, usize)>>, BrokerError> {
        let keys = &self.inner.keys;
        // The names are UTF-8, in which no byte is 0xff.
        let last = [b"(", prefix.as_bytes(), b"\xff"].concat();
        let mut first = if prefix.is_empty() { b"(".to_vec() } else { [b"[", prefix.as_bytes()].concat() };
        let mut found = Read { epoch: String::new(), value: Vec::new() };
        loop {
            let call = (
                Lua::PusherChannels,
                vec![keys.occupancy("counts"), keys.occupancy("index")],
                vec![first, last.clone(), arg(PAGE)],
            );
            let (epoch, page) = self.eval("failed to list Pusher channels in Redis", call, |v| match items(v)? {
                [head, page] => {
                    let (pairs, _) = items(page)?.as_chunks();
                    let page: Option<Vec<_>> =
                        pairs.iter().map(|[name, total]| Some((text(name)?, count(total)))).collect();
                    Some((parse_epoch(head), page?))
                }
                _ => None,
            })?;
            let full = page.len() == PAGE;
            found.epoch = epoch;
            found.value.extend(page);
            match found.value.last().filter(|_| full) {
                Some((name, _)) => first = [b"(", name.as_bytes()].concat(),
                None => return Ok(found),
            }
        }
    }

    fn counts(&self, channels: &[&str]) -> Result<Read<Vec<usize>>, BrokerError> {
        let mut found = Read { epoch: String::new(), value: Vec::with_capacity(channels.len()) };
        for page in channels.chunks(PAGE) {
            let call =
                page.iter().fold(Call::keyed("HMGET", self.inner.keys.occupancy("counts")).arg(""), |call, channel| {
                    call.arg(*channel)
                });
            let what = || "failed to read Pusher subscription counts from Redis".to_owned();
            let (epoch, counts) = self.inner.op(what, vec![call.into()], Mode::RETRY, |v| match items(&v[0]) {
                Some([head, counts @ ..]) if counts.len() == page.len() => {
                    Ok((parse_epoch(head), counts.iter().map(count).collect::<Vec<_>>()))
                }
                _ => Err(unexpected("HMGET", &v[0])),
            })?;
            found.epoch = epoch;
            found.value.extend(counts);
        }
        Ok(found)
    }

    fn user_counts(&self, channels: &[&str]) -> Result<Vec<usize>, BrokerError> {
        let mut found = Vec::with_capacity(channels.len());
        for page in channels.chunks(PAGE) {
            let calls =
                page.iter().map(|ch| Call::keyed("HLEN", self.inner.keys.presence(ch).swap_remove(0)).into()).collect();
            let what = || "failed to count present users in Redis".to_owned();
            let mode = Mode { idempotent: true, parallel: true };
            found.extend(self.inner.op(what, calls, mode, |v| Ok(v.iter().map(count).collect::<Vec<_>>()))?);
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests;
