//! The Redis broker (`--broker=redis`), a Cabby addition (deviation D-069 in
//! `compat/deviations.md` describes its observable behavior).
//!
//! Every node reads and writes the same Redis, so history and sessions are
//! shared without a node-local copy:
//!
//! * `<prefix>:{s:<stream>}:meta`: a hash with the stream's last offset, its
//!   epoch and the Redis instance (`run_id:master_replid`) that wrote it last.
//! * `<prefix>:{s:<stream>}:hist`: the stream's history, a Redis Stream with
//!   the explicit IDs `<offset>-0`; every entry records the epoch it was
//!   written in.
//! * `<prefix>:sess:<sid>`: a session's cached state.
//! * `<prefix>:rev:<sha256>`: the latest remote disconnect of the
//!   identifiers whose SHA-256 (hex) it names (unix microseconds), kept for
//!   the sessions TTL and 30 s (D-084).
//! * `<prefix>:{pusher:occ}:...`: the Pusher subscriptions of every node, when
//!   Pusher is enabled (D-250, see [`pusher_cluster`]).
//!
//! The hash tag keeps a stream's keys in one Redis Cluster slot, so one Lua
//! script assigns the offset, appends and sets the expiries atomically.
//!
//! With Redis pub/sub on the same Redis ([`RedisBroker::publishing`]), the
//! script also publishes the message it stored on the stream's channel (the
//! stream's name, under pub/sub's channel prefix when one is set):
//! Redis runs a stream's scripts one at a time, so every node's subscribers
//! get the stream's messages in offset order, and a stored message is
//! published (deviation D-144). Otherwise the broker hands stored messages
//! to its broadcaster through a [`DeliveryOrder`], in offset order among
//! this node's broadcasts.
//!
//! Epochs are per stream. A stream gets a new one whenever its offsets could
//! repeat: when it is created, when its state was lost (an eviction, a
//! restart without persistence), and when the Redis instance that holds it
//! changed (a restart from a snapshot, which brings the counter back; a
//! failover, which may lose the newest writes). Positional reads
//! (`history_from`) only serve entries of the current epoch, and none while
//! the stream's instance differs from the one it was written on, so a client
//! holding an old position gets `unknown epoch` and resyncs instead of
//! missing messages. `history_since` returns every kept entry with its own
//! epoch.
//!
//! The instance (`run_id:master_replid`) is read with `INFO` by the broker
//! for each connection to a single node (and at most once a second while
//! operations that need it use the connection, by one of them for all), and
//! passed to the scripts. On a Redis Cluster connection, which spans many
//! nodes and moves between them on its own, a copy kept here could be the one
//! of a master that has just been replaced, so the scripts check it on the
//! node they run on: they compare the node's `master_replid` with the one
//! stored with the stream. A master gets a new `master_replid` whenever it
//! starts or is promoted, so the same one means the same instance, and only
//! another one has the scripts read `run_id` too.
//!
//! History reads apply the memory broker's contract: the newest
//! `history_limit` entries (`MAXLEN ~` may keep more), without the entries
//! older than `history_ttl`. Timestamps come from the Redis server's clock
//! (`TIME`), so every node agrees on what has expired.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cabby_core::broker::{
    Broadcaster, Broker, BrokerError, Cacheable, Config, DeliveryOrder, PresenceInfoOptions, Presenter, StreamPosition,
    StreamsTracker, TouchFailures, revocation_key, revocation_ttl, take_by_compare,
};
use cabby_core::common::{PresenceEvent, PresenceInfo, RemoteCommandMessage, StreamMessage};
use cabby_core::logger::Logger;
use cabby_core::toml_config;
use cabby_core::{log_debug, log_error, log_info, log_warn};
use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use redis::Value;
use redis::cluster_routing::{RoutingInfo, SingleNodeRoutingInfo, Slot as ClusterSlot};
use tokio::sync::OnceCell;

#[cfg(test)]
mod instance_tests;
mod presence;
mod pusher_cluster;

/// The join script, for tests that run it directly.
#[doc(hidden)]
pub use presence::JOIN_LUA;

use crate::metrics::Instrumenter;
use crate::pusher::cluster::Cluster;
use crate::redis::connect::{self, Commands, ConnectSpec};
use crate::redis::{ChannelPrefix, RedisConfig};

/// The default key prefix (`[redis_broker] key_prefix`).
pub const DEFAULT_KEY_PREFIX: &str = "__cabby__";
/// The default per-operation timeout in seconds (`[redis_broker] timeout`).
pub const DEFAULT_TIMEOUT: i64 = 5;

/// The Redis commands the broker uses, as ACL rules (`ACL SETUSER <user>
/// ... <rules>`); with `~<prefix>:*` they are all a broker's user needs,
/// plus the streams' channels ([`acl_channels`]) when the broker publishes
/// ([`RedisBroker::publishing`]). `SELECT` is needed only for a database
/// other than 0.
pub const ACL_COMMANDS: &str = "+eval +evalsha +script|load +info +time +hmget +hset +exists +xinfo|stream +xadd \
     +xrevrange +expire +get +set +publish +hget +hdel +hincrby +hgetall +hlen +zadd +zscore +zrem +zrange \
     +zrangebyscore +pexpire +del +incr +hkeys +hexists +hsetnx";

/// The ACL rule for the channels a publishing broker's user needs
/// ([`RedisBroker::publishing`]): every channel (`&*`), or with pub/sub's
/// channel prefix (`[redis_pubsub] channel_prefix`) the channels under it.
pub fn acl_channels(channel_prefix: &str) -> String {
    if channel_prefix.is_empty() { "&*".to_owned() } else { format!("&{channel_prefix}:*") }
}

fn err(message: impl Into<String>) -> BrokerError {
    BrokerError { message: message.into() }
}

/// `[redis_broker]`: settings of the Redis broker (Cabby only, D-069). The
/// connection itself is `[redis]` (`--redis_url` and friends).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedisBrokerConfig {
    /// Prefix of every key the broker writes, so applications can share one Redis.
    pub key_prefix: String,
    /// How long one broker operation may take, in seconds.
    pub timeout: i64,
}

cabby_core::toml_section!(RedisBrokerConfig, "redis_broker.Config" {
    "key_prefix" => key_prefix,
    "timeout" => timeout,
});

impl RedisBrokerConfig {
    pub fn new() -> Self {
        Self { key_prefix: DEFAULT_KEY_PREFIX.to_owned(), timeout: DEFAULT_TIMEOUT }
    }

    /// Renders the annotated TOML section.
    pub fn to_toml(&self) -> String {
        let mut out = String::from("# Prefix of the keys the Redis broker writes (--broker=redis)\n");
        out.push_str(&format!("key_prefix = {}\n", toml_config::toml_quote(&self.key_prefix)));
        out.push_str("# Timeout of one Redis broker operation (seconds)\n");
        out.push_str(&format!("timeout = {}\n", self.timeout));
        out.push('\n');
        out
    }

    /// Checks the settings the broker can't work with.
    pub fn validate(&self) -> Result<(), BrokerError> {
        // A brace in the prefix would move the keys' Redis Cluster hash tag.
        if self.key_prefix.is_empty() || self.key_prefix.contains(['{', '}']) {
            return Err(err("--redis_broker_key_prefix must not be empty or contain '{' or '}'"));
        }
        if self.timeout < 1 {
            return Err(err("--redis_broker_timeout must be at least 1 second"));
        }
        Ok(())
    }
}

/// The broker's key layout (see the module docs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Keys {
    prefix: String,
}

impl Keys {
    pub(crate) fn new(prefix: &str) -> Self {
        Self { prefix: prefix.to_owned() }
    }

    pub(crate) fn session(&self, sid: &str) -> String {
        format!("{}:sess:{sid}", self.prefix)
    }

    /// The latest remote disconnect of `identifiers` (D-084), under their
    /// [`revocation_key`].
    pub(crate) fn revocation(&self, identifiers: &str) -> String {
        format!("{}:rev:{}", self.prefix, revocation_key(identifiers))
    }

    /// The stream's state: last offset, epoch and Redis instance.
    pub(crate) fn meta(&self, stream: &str) -> String {
        format!("{}:{{s:{stream}}}:meta", self.prefix)
    }

    /// The stream's history (a Redis Stream).
    pub(crate) fn hist(&self, stream: &str) -> String {
        format!("{}:{{s:{stream}}}:hist", self.prefix)
    }

    /// The stream's presence (see [`presence`]): `pinfo`, `prefs`, `psids`,
    /// `pdl`, `pout`, `pdue`, `pseq` and `pmoved`, in the order the presence
    /// scripts take them.
    pub(crate) fn presence(&self, stream: &str) -> Vec<String> {
        ["pinfo", "prefs", "psids", "pdl", "pout", "pdue", "pseq", "pmoved"]
            .iter()
            .map(|k| format!("{}:{{s:{stream}}}:{k}", self.prefix))
            .collect()
    }

    /// The presence expiry index (see [`presence`]), in one Redis Cluster
    /// slot: `due`, `ver`, `seq` and `pass`.
    pub(crate) fn presence_index(&self) -> Vec<String> {
        ["due", "ver", "seq", "pass"].iter().map(|k| format!("{}:{{presence}}:{k}", self.prefix)).collect()
    }
}

/// A stored history entry with the epoch it was written in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Item {
    pub offset: u64,
    /// Unix seconds (the Redis server's clock).
    pub timestamp: i64,
    pub data: String,
    pub epoch: String,
}

/// A stream as one read saw it. `low` and `latest` bound the entries the
/// memory broker would still hold (the newest `history_limit` of the current
/// epoch, none older than `history_ttl`; 0 when there are none); `entries`
/// are those the read asked for, oldest first. `stale`: the stream was
/// written on another Redis instance than the one it is on now.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Snapshot {
    pub exists: bool,
    pub epoch: String,
    pub low: u64,
    pub latest: u64,
    pub entries: Vec<Item>,
    pub stale: bool,
}

impl Snapshot {
    /// `history_from`: the entries after `offset` (the read asked only for
    /// those), with the memory broker's errors when the epoch is not the
    /// stream's or the offset is no longer (or not yet) in the history. A
    /// stale stream knows no position: its offsets may have been issued
    /// again since.
    pub(crate) fn after(self, epoch: &str, offset: u64) -> Result<Vec<Item>, BrokerError> {
        if !self.exists {
            return Err(err("stream not found"));
        }
        if self.stale {
            return Err(err(format!("unknown epoch: {epoch}, current: {} (the Redis instance changed)", self.epoch)));
        }
        if self.epoch != epoch {
            return Err(err(format!("unknown epoch: {epoch}, current: {}", self.epoch)));
        }
        if self.low > offset {
            return Err(err(format!("requested offset couldn't be found: {offset}, lowest: {}", self.low)));
        }
        if self.latest == 0 {
            return Err(err("stream is empty"));
        }
        if offset > self.latest {
            return Err(err(format!("requested offset couldn't be found: {offset}, latest: {}", self.latest)));
        }
        Ok(self.entries)
    }
}

/// The Go JSON encoding of `msg` without its offset and epoch and without
/// the closing brace: the broadcast script appends them (they come last).
fn json_head(msg: &StreamMessage) -> Vec<u8> {
    let mut head = if msg.offset == 0 && msg.epoch.is_empty() {
        // Not stored yet, as nearly every message is: encoded as it is.
        cabby_core::gojson::to_vec(msg)
    } else {
        cabby_core::gojson::to_vec(&StreamMessage { offset: 0, epoch: String::new(), ..msg.clone() })
    };
    head.pop();
    head
}

fn unexpected(what: &str, v: &Value) -> BrokerError {
    err(format!("unexpected {what} reply from Redis: {v:?}"))
}

fn items(v: &Value) -> Option<&[Value]> {
    match v {
        Value::Array(items) => Some(items),
        _ => None,
    }
}

fn bytes(v: &Value) -> Option<&[u8]> {
    match v {
        Value::BulkString(b) => Some(b),
        Value::SimpleString(s) => Some(s.as_bytes()),
        Value::VerbatimString { text, .. } => Some(text.as_bytes()),
        _ => None,
    }
}

/// A stream's position from its meta hash (`HMGET meta offset epoch`): the
/// offset and epoch the broadcast script last assigned.
fn meta_position(v: &Value) -> StreamPosition {
    match v {
        Value::Array(fields) => match (fields.first(), fields.get(1)) {
            (Some(Value::Nil), Some(Value::Nil)) => StreamPosition::Empty,
            (Some(offset), Some(epoch)) => match (text(offset).and_then(|o| o.parse::<u64>().ok()), text(epoch)) {
                (Some(offset), Some(epoch)) if offset > 0 && !epoch.is_empty() => StreamPosition::At { epoch, offset },
                _ => StreamPosition::Unknown,
            },
            _ => StreamPosition::Unknown,
        },
        _ => StreamPosition::Unknown,
    }
}

fn text(v: &Value) -> Option<String> {
    bytes(v).map(|b| String::from_utf8_lossy(b).into_owned())
}

fn int(v: &Value) -> Option<i64> {
    match v {
        Value::Int(n) => Some(*n),
        other => std::str::from_utf8(bytes(other)?).ok()?.parse().ok(),
    }
}

fn uint(v: &Value) -> Option<u64> {
    int(v).and_then(|n| u64::try_from(n).ok())
}

/// What a broadcast did to the stream's epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EpochChange {
    /// The stream continued in its epoch (or the broadcast was a resend).
    Kept,
    /// A new stream, in a new epoch.
    NewStream,
    /// The stream's state was lost or its Redis instance changed: new epoch.
    Rotated,
}

/// The add script's reply: the offset, the epoch and what happened to it.
pub(crate) fn parse_added(v: &Value) -> Result<(u64, String, EpochChange), BrokerError> {
    let parsed = items(v).and_then(|i| match i {
        [offset, epoch, change] => {
            let change = match int(change)? {
                0 => EpochChange::Kept,
                1 => EpochChange::NewStream,
                2 => EpochChange::Rotated,
                _ => return None,
            };
            Some((uint(offset)?, text(epoch)?, change))
        }
        _ => None,
    });
    parsed.ok_or_else(|| unexpected("broadcast", v))
}

/// One entry of the read script's reply: `[offset, ts, data, epoch]`.
fn parse_item(v: &Value) -> Option<Item> {
    let [offset, timestamp, data, epoch] = items(v)? else { return None };
    Some(Item { offset: uint(offset)?, timestamp: int(timestamp)?, data: text(data)?, epoch: text(epoch)? })
}

/// The read script's reply: `[exists, epoch, low, latest, entries, stale]`,
/// entries newest first.
pub(crate) fn parse_snapshot(v: &Value) -> Result<Snapshot, BrokerError> {
    let parsed = items(v).and_then(|i| match i {
        [exists, epoch, low, latest, entries, stale] => {
            let mut entries = items(entries)?.iter().map(parse_item).collect::<Option<Vec<_>>>()?;
            entries.reverse();
            Some(Snapshot {
                exists: int(exists)? > 0,
                epoch: text(epoch).unwrap_or_default(),
                low: uint(low)?,
                latest: uint(latest)?,
                entries,
                stale: int(stale)? > 0,
            })
        }
        _ => None,
    });
    parsed.ok_or_else(|| unexpected("history", v))
}

/// The Redis instance in `INFO` output: `run_id:master_replid`, and whether
/// both were there (without them a restart or failover goes unnoticed).
pub(crate) fn parse_instance(info: &str) -> (String, bool) {
    let field = |name: &str| {
        info.lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'))
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
    };
    let (run_id, replid) = (field("run_id"), field("master_replid"));
    let complete = run_id.is_some() && replid.is_some();
    (format!("{}:{}", run_id.unwrap_or_default(), replid.unwrap_or_default()), complete)
}

/// `redis_broker_errors_total`: failed operations (timeouts included).
pub const METRIC_ERRORS: &str = "redis_broker_errors_total";
/// `redis_broker_timeouts_total`: operations that ran out of time.
pub const METRIC_TIMEOUTS: &str = "redis_broker_timeouts_total";
/// `redis_broker_reconnects_total`: connections opened again after a failure.
pub const METRIC_RECONNECTS: &str = "redis_broker_reconnects_total";
/// `redis_broker_epoch_rotations_total`: streams that got a new epoch because
/// their state was lost or their Redis instance changed.
pub const METRIC_EPOCH_ROTATIONS: &str = "redis_broker_epoch_rotations_total";
/// `redis_broker_operation_ms`: the duration of the last operation.
pub const METRIC_OPERATION_MS: &str = "redis_broker_operation_ms";

/// How long a caller waits past the operation timeout for the Redis runtime
/// to report (it always does unless the runtime is wedged).
const REPORT_GRACE: Duration = Duration::from_secs(1);
/// The least time between two warnings about rotated epochs (a restart
/// rotates every stream it holds, at its next broadcast).
const ROTATION_WARNING_INTERVAL: Duration = Duration::from_secs(60);
/// How often the instance of a single-node connection is read again while
/// the connection is used.
const INSTANCE_REFRESH: Duration = Duration::from_secs(1);
/// How often a failure during the back-off is logged (the others are
/// counted in the next record).
const UNAVAILABLE_LOG_INTERVAL: Duration = Duration::from_secs(1);

/// The broker's logger (`context=broker provider=redis`).
fn log() -> &'static Logger {
    static LOG: OnceLock<Logger> = OnceLock::new();
    LOG.get_or_init(|| Logger::default().with("context", "broker").with("provider", "redis"))
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Seconds as a positive TTL (Redis rejects 0 and negative expiries).
fn ttl_secs(secs: i64) -> i64 {
    secs.max(1)
}

/// A count for `COUNT` / `MAXLEN` (Redis takes a signed 64-bit integer).
fn count_arg(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn unix_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// A random broadcast token (16 bytes, hex).
fn token() -> String {
    let mut b = [0u8; 16];
    let _ = getrandom::fill(&mut b);
    cabby_core::utils::hex(&b)
}

/// The broker's Lua scripts. Each touches the keys of one stream, those of
/// the presence index, those of the Pusher channel counts, or one session's
/// key (one Redis Cluster slot). [`ADD_LUA`] and [`READ_LUA`] get the Redis
/// instance as their last argument (an empty one, on a cluster connection,
/// makes them read it on their node).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lua {
    /// See [`ADD_LUA`].
    Add,
    /// See [`READ_LUA`].
    Read,
    /// See [`presence::JOIN_LUA`].
    Join,
    /// See [`presence::LEAVE_LUA`].
    Leave,
    /// See [`presence::TOUCH_LUA`].
    Touch,
    /// See [`presence::EXPIRE_LUA`].
    Expire,
    /// See [`presence::MOVE_LUA`].
    Move,
    /// See [`presence::ACK_LUA`].
    Ack,
    /// See [`presence::INDEX_LUA`].
    Index,
    /// See [`presence::CLAIM_LUA`].
    Claim,
    /// See [`presence::RECORD_LUA`].
    Record,
    CommitSession,
    MoveSession,
    TouchSession,
    /// See [`REVOKE_LUA`].
    Revoke,
    /// See [`pusher_cluster::ACK_MEMBERS_LUA`].
    AckMembers,
    /// See [`pusher_cluster::REGISTER_LUA`].
    PusherRegister,
    /// See [`pusher_cluster::SYNC_LUA`].
    PusherSync,
    /// See [`pusher_cluster::SWEEP_LUA`].
    PusherSweep,
    /// See [`pusher_cluster::CLEAN_LUA`].
    PusherClean,
    /// See [`pusher_cluster::CHANNELS_LUA`].
    PusherChannels,
}

/// The node's instance, read in a script, given the one stored with the
/// stream (`false`: none): the stored one when its `master_replid` is the
/// node's (see the module docs), which saves reading `INFO server`. Two
/// single-section `INFO` calls: they work on every Redis version and measured
/// faster than one `INFO server replication` (Redis 8.12, 16 clients).
macro_rules! instance_lua {
    () => {
        r#"
local function current_instance(stored)
  local replid = string.match(redis.call('INFO', 'replication'), 'master_replid:(%x+)')
  if stored and replid and string.match(stored, ':(%x+)$') == replid then
    return stored
  end
  return (string.match(redis.call('INFO', 'server'), 'run_id:(%x+)') or '') .. ':' .. (replid or '')
end
"#
    };
}

/// The broadcast script. KEYS: meta, hist. ARGV: data, history limit,
/// history TTL, state TTL, a new epoch, the broadcast's token, the channel
/// to publish on (empty: none), the message's JSON without its offset,
/// epoch and closing brace, the instance. Returns `{offset, epoch, change}`
/// (see [`EpochChange`]). A resend of the last broadcast (same token)
/// returns its offset and epoch and stores (and publishes) nothing. With a
/// channel, the message is published once it is stored; Redis 7 and later
/// check first that the user may publish on it, so a broadcast it may not
/// publish is not stored either. Public for tests.
///
/// Redis 6.2 with `lua-replicate-commands no` refuses a write after `INFO`,
/// `TIME`, `XINFO` or `XADD` unless the script replicates its commands, as
/// Redis 7 always does.
pub const ADD_LUA: &str = concat!(
    "redis.replicate_commands()",
    instance_lua!(),
    r#"
local meta = redis.call('HMGET', KEYS[1], 'offset', 'epoch', 'instance', 'token')
if meta[1] and meta[2] and meta[4] == ARGV[6] then
  return {tonumber(meta[1]), meta[2], 0}
end
local channel = ARGV[7]
if channel ~= '' and redis.acl_check_cmd and not redis.acl_check_cmd('publish', channel, '') then
  return redis.error_reply('NOPERM this user has no permissions to publish on the channel ' .. channel)
end
local instance = ARGV[9]
if instance == '' then
  instance = current_instance(meta[3])
end
local now = tonumber(redis.call('TIME')[1])
local offset = tonumber(meta[1])
local epoch = meta[2]
local change = 0
if not offset or not epoch or meta[3] ~= instance then
  -- A new epoch; offsets continue after the newest one the history saw.
  change = (offset and epoch) and 2 or 1
  offset = offset or 0
  epoch = ARGV[5]
  if redis.call('EXISTS', KEYS[2]) == 1 then
    local stream = redis.call('XINFO', 'STREAM', KEYS[2])
    for i = 1, #stream, 2 do
      if stream[i] == 'last-generated-id' then
        offset = math.max(offset, tonumber(string.match(stream[i + 1], '^%d+')))
      end
    end
    change = 2
  end
end
offset = offset + 1
redis.call('HSET', KEYS[1], 'offset', string.format('%d', offset), 'epoch', epoch, 'instance', instance, 'token', ARGV[6])
redis.call('EXPIRE', KEYS[1], ARGV[4])
if tonumber(ARGV[2]) > 0 then
  redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[2], string.format('%d-0', offset), 'd', ARGV[1], 't', now, 'e', epoch)
  redis.call('EXPIRE', KEYS[2], ARGV[3])
end
if channel ~= '' then
  redis.call('PUBLISH', channel, ARGV[8] .. string.format(',"offset":%d,"epoch":"%s"}', offset, epoch))
end
return {offset, epoch, change}
"#
);

/// The read script. KEYS: meta, hist. ARGV: history limit, history TTL,
/// mode (`from`, `since` or `peak`), `after` (offset), `since` (unix
/// seconds), the client's epoch, the instance. Returns `{exists, epoch, low,
/// latest, entries, stale}`: the window of the current epoch, and the
/// entries asked for, newest first, as `{offset, ts, data, epoch}`: `from`
/// those of the window after `after` (none when the client's epoch is not
/// the stream's, or the stream is stale: written on another instance);
/// `since` every kept entry at or after `since`, whatever its epoch. It
/// writes nothing, so it can read `INFO` and `TIME` however scripts replicate.
pub const READ_LUA: &str = concat!(
    instance_lua!(),
    r#"
local meta = redis.call('HMGET', KEYS[1], 'offset', 'epoch', 'instance')
local epoch = meta[2]
if not meta[1] or not epoch then
  return {0, '', 0, 0, {}, 0}
end
local mode = ARGV[3]
if mode == 'from' then
  local instance = ARGV[7]
  if instance == '' then
    instance = current_instance(meta[3])
  end
  if meta[3] ~= instance then
    return {1, epoch, 0, 0, {}, 1}
  end
end
local cutoff = tonumber(redis.call('TIME')[1]) - tonumber(ARGV[2])
local after = tonumber(ARGV[4])
local since = tonumber(ARGV[5])
local wanted = ARGV[6] == epoch
local entries = {}
if tonumber(ARGV[1]) > 0 then
  entries = redis.call('XREVRANGE', KEYS[2], '+', '-', 'COUNT', ARGV[1])
end
local low, latest, out = 0, 0, {}
for _, entry in ipairs(entries) do
  local fields = {}
  for i = 1, #entry[2], 2 do
    fields[entry[2][i]] = entry[2][i + 1]
  end
  local ts = tonumber(fields['t'])
  if ts < cutoff or (mode ~= 'since' and fields['e'] ~= epoch) then
    break
  end
  local offset = tonumber(string.match(entry[1], '^%d+'))
  if latest == 0 then
    latest = offset
  end
  low = offset
  if (mode == 'from' and wanted and offset > after) or (mode == 'since' and ts >= since) then
    out[#out + 1] = {offset, ts, fields['d'], fields['e']}
  end
end
return {1, epoch, low, latest, out, 0}
"#
);

/// Each script operates on one session key, including in Redis Cluster.
/// The marker cannot be a JSON session. Commit and touch return 1 for moved.
pub const COMMIT_LUA: &str = r#"
if redis.call('GET', KEYS[1]) == '~moved~' then return 1 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return 0
"#;

pub const MOVE_LUA: &str = r#"
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], '~moved~', 'EX', ARGV[2])
return 1
"#;

pub const TOUCH_LUA: &str = r#"
local value = redis.call('GET', KEYS[1])
if not value then return 0 end
redis.call('EXPIRE', KEYS[1], ARGV[1])
if value == '~moved~' then return 1 end
return 0
"#;

fn session_reply(value: &Value) -> Result<(), BrokerError> {
    match int(value) {
        Some(0) => Ok(()),
        Some(1) => Err(BrokerError::session_moved()),
        _ => Err(unexpected("session", value)),
    }
}

/// A remote disconnect kept (D-084). KEYS: the identifiers' revocation.
/// ARGV: its time (unix microseconds), the revocation TTL (seconds). Keeps
/// the later of the stored time and this one, for the TTL from now. The time
/// stays the text it was written as (a Lua number would print it rounded).
pub const REVOKE_LUA: &str = r#"
local at = ARGV[1]
local kept = redis.call('GET', KEYS[1])
if kept and tonumber(kept) and tonumber(kept) > tonumber(at) then
  at = kept
end
redis.call('SET', KEYS[1], at, 'EX', ARGV[2])
return 1
"#;

impl Lua {
    /// The scripts every broker uses, loaded when it starts.
    const CORE: [Lua; 15] = [
        Lua::Add,
        Lua::Read,
        Lua::Join,
        Lua::Leave,
        Lua::Touch,
        Lua::Expire,
        Lua::Move,
        Lua::Ack,
        Lua::Index,
        Lua::Claim,
        Lua::Record,
        Lua::CommitSession,
        Lua::MoveSession,
        Lua::TouchSession,
        Lua::Revoke,
    ];
    /// Those only a node with Pusher uses, loaded when it first does.
    const PUSHER: [Lua; 6] = [
        Lua::AckMembers,
        Lua::PusherRegister,
        Lua::PusherSync,
        Lua::PusherSweep,
        Lua::PusherClean,
        Lua::PusherChannels,
    ];
    const COUNT: usize = Self::CORE.len() + Self::PUSHER.len();

    fn body(self) -> &'static str {
        match self {
            Lua::Add => ADD_LUA,
            Lua::Read => READ_LUA,
            Lua::Join => presence::JOIN_LUA,
            Lua::Leave => presence::LEAVE_LUA,
            Lua::Touch => presence::TOUCH_LUA,
            Lua::Expire => presence::EXPIRE_LUA,
            Lua::Move => presence::MOVE_LUA,
            Lua::Ack => presence::ACK_LUA,
            Lua::Index => presence::INDEX_LUA,
            Lua::Claim => presence::CLAIM_LUA,
            Lua::Record => presence::RECORD_LUA,
            Lua::CommitSession => COMMIT_LUA,
            Lua::MoveSession => MOVE_LUA,
            Lua::TouchSession => TOUCH_LUA,
            Lua::Revoke => REVOKE_LUA,
            Lua::AckMembers => pusher_cluster::ACK_MEMBERS_LUA,
            Lua::PusherRegister => pusher_cluster::REGISTER_LUA,
            Lua::PusherSync => pusher_cluster::SYNC_LUA,
            Lua::PusherSweep => pusher_cluster::SWEEP_LUA,
            Lua::PusherClean => pusher_cluster::CLEAN_LUA,
            Lua::PusherChannels => pusher_cluster::CHANNELS_LUA,
        }
    }

    /// Loads the script on a node, which answers with its digest.
    fn load_call(self) -> Call {
        let mut c = redis::cmd("SCRIPT");
        c.arg("LOAD").arg(self.body());
        Call::AnyNode(c)
    }

    fn index(self) -> usize {
        self as usize
    }

    /// Whether the script reads the Redis instance (its last argument).
    fn takes_instance(self) -> bool {
        matches!(self, Lua::Add | Lua::Read)
    }
}

/// What the read script returns (see [`READ_LUA`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    From,
    Since,
    Peak,
}

impl ReadMode {
    fn arg(self) -> &'static str {
        match self {
            ReadMode::From => "from",
            ReadMode::Since => "since",
            ReadMode::Peak => "peak",
        }
    }
}

/// One command of an operation. A script call that reads the instance gets
/// it appended as its last argument when it is sent.
#[derive(Clone)]
enum Call {
    Eval {
        lua: Lua,
        keys: Vec<String>,
        args: Vec<Vec<u8>>,
    },
    Keyed(Keyed),
    /// A command every node answers the same way (the server's version, a
    /// script's digest): on a cluster connection it goes to one node it is
    /// connected to, so a master that can't be reached doesn't fail it, and
    /// the reply is that node's, not a map of every master's.
    AnyNode(redis::Cmd),
}

/// A command on one key ([`Call::keyed`]): the key comes first, after the
/// command's name, and is kept for the checks of the key's slot.
#[derive(Clone)]
struct Keyed {
    key: String,
    cmd: redis::Cmd,
}

impl Keyed {
    /// Adds an argument after the key and those before.
    fn arg(mut self, arg: impl redis::ToRedisArgs) -> Self {
        self.cmd.arg(arg);
        self
    }
}

impl From<Keyed> for Call {
    fn from(keyed: Keyed) -> Self {
        Call::Keyed(keyed)
    }
}

impl Call {
    /// The command `name` on `key` ([`Keyed::arg`] adds the rest).
    fn keyed(name: &str, key: String) -> Keyed {
        let mut cmd = redis::cmd(name);
        cmd.arg(key.as_str());
        Keyed { key, cmd }
    }

    /// The keys the call names (none for [`Call::AnyNode`]).
    fn keys(&self) -> impl Iterator<Item = &str> {
        let (keys, key): (&[String], Option<&String>) = match self {
            Call::Eval { keys, .. } => (keys, None),
            Call::Keyed(keyed) => (&[], Some(&keyed.key)),
            Call::AnyNode(_) => (&[], None),
        };
        keys.iter().chain(key).map(String::as_str)
    }
}

/// Whether a call takes the Redis instance ([`Lua::takes_instance`]).
fn take_instance(calls: &[Call]) -> bool {
    calls.iter().any(|call| matches!(call, Call::Eval { lua, .. } if lua.takes_instance()))
}

/// The Redis Cluster slot of each key the calls name.
fn slots(calls: &[Call]) -> impl Iterator<Item = (ClusterSlot, &str)> {
    calls.iter().flat_map(Call::keys).map(|key| (ClusterSlot::for_key(key.as_bytes()), key))
}

/// Whether `commands` serves the slots of `keys`: a read-only `EXISTS` of
/// each, all answered within `limit`. A key's command goes to the master of
/// its slot, or is redirected there (`MOVED`), so a node that answers in
/// place of a master the connection can't reach does not count.
async fn serves(commands: &Commands, keys: &[String], limit: Duration) -> Result<(), String> {
    let checks = keys.iter().map(|key| {
        let mut c = commands.clone();
        async move { redis::cmd("EXISTS").arg(key.as_str()).query_async::<Value>(&mut c).await }
    });
    match tokio::time::timeout(limit, futures_util::future::try_join_all(checks)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(format!("it did not serve the slots that timed out: {e}")),
        Err(_) => Err("it did not answer the check of the slots that timed out in time".to_owned()),
    }
}

/// Why an operation failed, before it is described.
enum Failure {
    Closed,
    Timeout(Duration),
    /// After a failure, until a new connection opens: during the back-off
    /// ([`BACKOFF`]), or while an attempt goes on that an operation timed
    /// out waiting for.
    Unavailable,
    /// The operation is on one Redis Cluster slot, which stalls
    /// ([`TimedOut`]).
    Stalled,
    Connect(String),
    Redis(redis::RedisError),
    Reply(BrokerError),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failure::Closed => f.write_str("Redis broker is shut down"),
            Failure::Timeout(d) => write!(f, "operation timed out after {}s", d.as_secs()),
            Failure::Unavailable => {
                f.write_str("Redis is unavailable after a failure; a new connection is being opened or will be shortly")
            }
            Failure::Stalled => write!(
                f,
                "the Redis Cluster master of the operation's slot timed out less than {}s ago",
                STALLED_FOR.as_secs()
            ),
            Failure::Connect(e) => write!(f, "{e}"),
            Failure::Redis(e) => write!(f, "{e}"),
            Failure::Reply(e) => write!(f, "{e}"),
        }
    }
}

/// How long operations fail at once after a timeout on a single-node
/// connection or a failed connection attempt, instead of each waiting the
/// full timeout again.
const BACKOFF: Duration = Duration::from_secs(1);

/// Errors of a node that can't take writes now (a demoted master, a replica
/// loading its data or cut off from its master): Redis ran nothing. Redis
/// 7 returns them from scripts with their own code; Redis 6.2 wraps them
/// (`ERR Error running script ... -READONLY ...`).
fn ran_nothing(e: &redis::RedisError) -> bool {
    const CODES: [&str; 3] = ["READONLY", "LOADING", "MASTERDOWN"];
    match e.code() {
        Some(code) if CODES.contains(&code) => true,
        Some(_) => {
            let text = e.to_string();
            CODES.iter().any(|c| text.contains(&format!("-{c} ")))
        }
        None => false,
    }
}

/// Whether the connection should be opened again after `e`.
fn is_connection_error(e: &redis::RedisError) -> bool {
    e.is_io_error() || e.is_connection_dropped() || e.is_unrecoverable_error() || ran_nothing(e)
}

/// Reads the instance of the node `conn` is connected to (one section per
/// `INFO`, as every Redis version takes it).
async fn read_instance(conn: &mut Commands) -> redis::RedisResult<(String, bool)> {
    let (server, replication): (String, String) =
        redis::pipe().cmd("INFO").arg("server").cmd("INFO").arg("replication").query_async(conn).await?;
    Ok(parse_instance(&(server + &replication)))
}

/// A connection attempt, shared by the operations waiting for it. It runs on
/// the Redis runtime to its end ([`Inner::attempt`]), whether or not
/// operations still wait for it.
type Connecting = futures_util::future::Shared<BoxFuture<'static, Opened>>;

/// What came of a connection attempt: the connection and the instance of
/// its node (empty for a cluster), or why it failed.
type Opened = Result<(Commands, String), String>;

/// The instance of a connection to a single node: read when it opened, then
/// again at most once a [`INSTANCE_REFRESH`] while operations need it.
struct Instance {
    /// Empty from when a read is due until it is done: the first operation
    /// reads it, and those that need it meanwhile wait for that read.
    read: Arc<OnceCell<String>>,
    /// When it is read again.
    due: Instant,
}

impl Instance {
    fn new(read: OnceCell<String>) -> Self {
        Self { read: Arc::new(read), due: Instant::now() + INSTANCE_REFRESH }
    }

    /// The instance read when `commands` was opened; `None` for a cluster
    /// connection (the scripts check it on their node).
    fn opened(commands: &Commands, instance: &str) -> Option<Self> {
        match commands {
            Commands::Cluster(_) => None,
            Commands::Single(_) => Some(Self::new(OnceCell::new_with(Some(instance.to_owned())))),
        }
    }

    /// The instance for an operation that needs it.
    fn current(&mut self) -> Arc<OnceCell<String>> {
        if Instant::now() >= self.due {
            *self = Self::new(OnceCell::new());
        }
        self.read.clone()
    }
}

/// The wait between the candidates that may replace a Redis Cluster
/// connection after timeouts ([`Inner::timed_out`]): 1 s after the first,
/// doubling with each one tried, across replacements too, up to
/// [`MAX_REPLACEMENT_WAIT`]; one dropped only because slots kept timing
/// out for the first time ([`MAX_CHECK_ROUNDS`]) does not count: the next
/// waits as long as after the last. Once a timeout comes that long after
/// the next candidate was due, the wait starts again from 1 s.
const REPLACEMENT_WAIT: Duration = Duration::from_secs(1);
const MAX_REPLACEMENT_WAIT: Duration = Duration::from_secs(30);

/// The check rounds a candidate makes after its first, each for the slots
/// that timed out for the first time since the last; with new ones still
/// after that, it is dropped.
const MAX_CHECK_ROUNDS: u32 = 4;

/// How long operations on a Redis Cluster slot fail at once after an
/// operation on that slot alone timed out ([`TimedOut`]).
const STALLED_FOR: Duration = Duration::from_secs(1);

/// The most Redis Cluster slots a connection keeps as timed out
/// ([`TimedOut`]): those the candidate under way has yet to check stay
/// first, then the latest.
const MAX_TIMED_OUT: usize = 64;

/// The Redis Cluster slots that timed out on a connection
/// ([`Inner::timed_out`]), at most [`MAX_TIMED_OUT`], each with one of
/// its keys for the check of the next candidate ([`serves`]); a new
/// connection starts with none. An operation on one slot fails at once
/// when an operation on that slot alone timed out in the last
/// [`STALLED_FOR`]: it would wait the timeout too. An operation on several
/// slots is sent: its calls on the other masters run when they are sent at
/// once, or come before the one that waits. Its timeout marks none of its
/// slots, since any one may have held it up.
#[derive(Default)]
struct TimedOut {
    slots: Vec<SlotTimedOut>,
    /// Until when an operation may fail at once ([`TimedOut::stalls`]).
    stalled_until: Option<Instant>,
}

struct SlotTimedOut {
    slot: ClusterSlot,
    key: String,
    /// The last timeout of an operation that named the slot.
    at: Instant,
    /// The last timeout of an operation that named only this slot.
    alone: Option<Instant>,
    /// Whether the candidate under way checks it: it timed out before the
    /// candidate started, or was handed to one of its later rounds.
    checked: bool,
}

/// The Redis Cluster slots `calls` name, with one key of each.
fn named_slots(calls: &[Call]) -> Vec<(ClusterSlot, String)> {
    let mut seen = std::collections::HashSet::new();
    slots(calls).filter(|(slot, _)| seen.insert(*slot)).map(|(slot, key)| (slot, key.to_owned())).collect()
}

/// The Redis Cluster slot of every key `calls` name, when they share one.
fn single_slot(calls: &[Call]) -> Option<ClusterSlot> {
    let mut slots = slots(calls).map(|(slot, _)| slot);
    let first = slots.next()?;
    slots.all(|slot| slot == first).then_some(first)
}

impl TimedOut {
    /// After an operation on the `named` slots ([`named_slots`]) timed out.
    fn record(&mut self, named: Vec<(ClusterSlot, String)>) {
        let now = Instant::now();
        let alone = (named.len() == 1).then_some(now);
        if alone.is_some() {
            self.stalled_until = Some(now + STALLED_FOR);
        }
        for (slot, key) in named {
            match self.slots.iter_mut().find(|t| t.slot == slot) {
                Some(t) => {
                    t.at = now;
                    t.alone = alone.or(t.alone);
                }
                None => self.slots.push(SlotTimedOut { slot, key, at: now, alone, checked: false }),
            }
        }
        if self.slots.len() > MAX_TIMED_OUT {
            // The slots the candidate under way has yet to check stay first.
            self.slots.sort_unstable_by_key(|t| (t.checked, std::cmp::Reverse(t.at)));
            self.slots.truncate(MAX_TIMED_OUT);
        }
    }

    /// A key of each slot the candidate under way is to check, which marks
    /// them: every slot when it starts (`from_start`), then those that timed
    /// out for the first time since.
    fn check(&mut self, from_start: bool) -> Vec<String> {
        self.slots
            .iter_mut()
            .filter(|t| from_start || !t.checked)
            .map(|t| {
                t.checked = true;
                t.key.clone()
            })
            .collect()
    }

    /// Whether an operation on the one slot `slot` gives ([`single_slot`])
    /// fails at once. Once the last mark has passed, it answers without
    /// working out the slot or looking at the slots kept.
    fn stalls(&mut self, slot: impl FnOnce() -> Option<ClusterSlot>) -> bool {
        match self.stalled_until {
            Some(until) if Instant::now() < until => slot().is_some_and(|slot| {
                self.slots.iter().any(|t| t.slot == slot && t.alone.is_some_and(|at| at.elapsed() < STALLED_FOR))
            }),
            Some(_) => {
                self.stalled_until = None;
                false
            }
            None => false,
        }
    }
}

/// The new connection that may replace a Redis Cluster connection
/// after a timeout ([`Inner::timed_out`]): the candidate under way (its
/// generation), how many were tried, and when the next may start.
#[derive(Clone, Copy, Default)]
struct Replacement {
    running: Option<u64>,
    /// The check rounds the candidate under way made after its first, for
    /// slots that timed out for the first time meanwhile (at most
    /// [`MAX_CHECK_ROUNDS`]).
    rounds: u32,
    tried: u32,
    next: Option<Instant>,
}

impl Replacement {
    /// Back to the first wait when no candidate is under way and the next
    /// one was due [`MAX_REPLACEMENT_WAIT`] ago or more.
    fn rested(self) -> Self {
        match (self.running, self.next) {
            (None, Some(at)) if at.elapsed() >= MAX_REPLACEMENT_WAIT => Replacement::default(),
            _ => self,
        }
    }

    /// Whether a new candidate may start: none is under way, and the wait
    /// after the last one has passed.
    fn due(&self) -> bool {
        self.running.is_none() && self.next.is_none_or(|at| Instant::now() >= at)
    }

    /// After the candidate under way ended: the next waits twice as long as
    /// the last when it counts as `tried`, as long as the last when not.
    fn ended(self, tried: bool) -> Self {
        let doublings = self.tried.saturating_sub(u32::from(!tried)).min(5);
        let wait = REPLACEMENT_WAIT.saturating_mul(1 << doublings).min(MAX_REPLACEMENT_WAIT);
        let tried = self.tried.saturating_add(u32::from(tried));
        Replacement { running: None, rounds: 0, tried, next: Some(Instant::now() + wait) }
    }
}

/// An open connection and its generation.
struct Ready {
    generation: u64,
    commands: Commands,
    /// `None` for a cluster connection.
    instance: Option<Instance>,
    replacement: Replacement,
    timed_out: TimedOut,
}

impl Ready {
    /// Connection `generation`, opened on the node of `instance` (a single
    /// node; ignored for a cluster).
    fn new(generation: u64, commands: Commands, instance: &str, replacement: Replacement) -> Self {
        let instance = Instance::opened(&commands, instance);
        Ready { generation, commands, instance, replacement, timed_out: TimedOut::default() }
    }

    /// The connection for an operation of `calls`.
    fn conn(&mut self, calls: &[Call]) -> Conn {
        let instance = self.instance.as_mut().filter(|_| take_instance(calls)).map(Instance::current);
        Conn { generation: self.generation, commands: self.commands.clone(), instance, fresh: false }
    }
}

/// The broker's connection. One connection attempt at a time, shared by the
/// operations waiting for it; every connection has a generation, so a
/// failure only drops the connection it happened on.
enum Slot {
    Idle,
    /// An attempt under way; `overdue` once an operation timed out waiting
    /// for it: operations then fail at once until it ends.
    Connecting {
        generation: u64,
        attempt: Connecting,
        overdue: bool,
    },
    Ready(Ready),
    /// Operations fail at once until then (see [`BACKOFF`]).
    BackingOff(Instant),
}

impl Slot {
    /// The back-off from now.
    fn backing_off() -> Self {
        Slot::BackingOff(Instant::now() + BACKOFF)
    }
}

/// What an operation did with the broker's connection, for what its timeout
/// does ([`Inner::timed_out`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Use {
    Nothing,
    /// It waited for attempt `generation`.
    Awaiting(u64),
    /// It sent its calls on connection `generation`.
    Holding(u64),
}

/// Where an operation records its [`Use`]: an atomic, so recording it and
/// reading it never wait for the slot, nor the slot for it.
#[derive(Default)]
struct Used(AtomicU64);

/// An operation under way: its calls (none when it only opens the
/// connection) and what it did with the connection.
struct Operation {
    calls: Vec<Call>,
    used: Used,
}

impl Used {
    fn set(&self, used: Use) {
        let packed = match used {
            Use::Nothing => 0,
            Use::Awaiting(g) => g << 1,
            Use::Holding(g) => (g << 1) | 1,
        };
        self.0.store(packed, Ordering::SeqCst);
    }

    fn get(&self) -> Use {
        match self.0.load(Ordering::SeqCst) {
            0 => Use::Nothing,
            packed if packed & 1 == 0 => Use::Awaiting(packed >> 1),
            packed => Use::Holding(packed >> 1),
        }
    }
}

/// A connection as an operation got it: its generation, the connection, the
/// instance to pass to the scripts (read first while it is empty; `None` on a
/// cluster connection, or when no call takes it), and whether this operation
/// waited for it to open.
struct Conn {
    generation: u64,
    commands: Commands,
    instance: Option<Arc<OnceCell<String>>>,
    fresh: bool,
}

/// State shared with the operations running on the Redis runtime.
struct Inner {
    spec: ConnectSpec,
    keys: Keys,
    timeout: Duration,
    slot: Mutex<Slot>,
    generation: AtomicU64,
    /// A connection was lost or failed since the last one opened.
    lost: AtomicBool,
    /// `SCRIPT LOAD` digests by [`Lua::index`]; unknown ones are sent with `EVAL`.
    digests: [OnceLock<String>; Lua::COUNT],
    metrics: Option<Arc<dyn Instrumenter>>,
    closed: AtomicBool,
    /// When the last back-off failure was logged, and how many were not.
    unavailable_logged: Mutex<(Option<Instant>, u64)>,
    /// Where the broker pauses next, by point ([`Inner::paused`]).
    #[cfg(test)]
    pause: Mutex<Vec<(&'static str, Arc<std::sync::Barrier>)>>,
}

impl Inner {
    fn count(&self, name: &str) {
        if let Some(m) = &self.metrics {
            m.counter_increment(name);
        }
    }

    fn command(&self, call: &Call, cached: bool, instance: &str) -> redis::Cmd {
        match call {
            Call::Keyed(Keyed { cmd: c, .. }) | Call::AnyNode(c) => c.clone(),
            Call::Eval { lua, keys, args } => {
                let mut c = match self.digests[lua.index()].get().filter(|_| cached) {
                    Some(sha) => {
                        let mut c = redis::cmd("EVALSHA");
                        c.arg(sha);
                        c
                    }
                    None => {
                        let mut c = redis::cmd("EVAL");
                        c.arg(lua.body());
                        c
                    }
                };
                c.arg(keys.len());
                for k in keys {
                    c.arg(k.as_bytes());
                }
                for a in args {
                    c.arg(a.as_slice());
                }
                if lua.takes_instance() {
                    c.arg(instance);
                }
                c
            }
        }
    }

    fn next_generation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// The current connection, or the one being opened (starting an attempt
    /// when there is none), for operation `op`, which records what it does
    /// with it. An operation on one Redis Cluster slot that stalls
    /// ([`TimedOut`]) fails at once.
    async fn connection(self: &Arc<Self>, op: &Operation) -> Result<Conn, Failure> {
        let used = &op.used;
        let (generation, attempt) = {
            let mut slot = lock(&self.slot);
            match &mut *slot {
                Slot::Ready(ready) => {
                    self.paused("ready");
                    if ready.timed_out.stalls(|| single_slot(&op.calls)) {
                        return Err(Failure::Stalled);
                    }
                    used.set(Use::Holding(ready.generation));
                    return Ok(ready.conn(&op.calls));
                }
                Slot::BackingOff(until) if Instant::now() < *until => return Err(Failure::Unavailable),
                Slot::Connecting { overdue: true, .. } => return Err(Failure::Unavailable),
                Slot::Connecting { generation, attempt, .. } => (*generation, attempt.clone()),
                Slot::Idle | Slot::BackingOff(_) => {
                    let generation = self.next_generation();
                    let attempt = self.attempt(generation, Vec::new()).shared();
                    *slot = Slot::Connecting { generation, attempt: attempt.clone(), overdue: false };
                    (generation, attempt)
                }
            }
        };
        used.set(Use::Awaiting(generation));
        let (commands, instance) = attempt.await.map_err(Failure::Connect)?;
        used.set(Use::Holding(generation));
        let instance = Instance::opened(&commands, &instance).map(|instance| instance.read);
        Ok(Conn { generation, commands, instance, fresh: true })
    }

    /// Starts connection attempt `generation` on the Redis runtime and
    /// returns its outcome. It runs to its end whether or not anything waits
    /// for it (the returned future need not be polled): opening the
    /// connection takes at most one connect timeout for each step that waits
    /// for servers plus the operation timeout (what the start allows); with
    /// keys in `probe`, it then has the operation timeout to show that it
    /// serves their slots ([`serves`]). The outcome is recorded in the slot
    /// ([`Inner::opened`]), also when the attempt ends unexpectedly.
    fn attempt(self: &Arc<Self>, generation: u64, probe: Vec<String>) -> BoxFuture<'static, Opened> {
        let (spec, timeout, inner) = (self.spec.clone(), self.timeout, Arc::downgrade(self));
        #[cfg(test)]
        let checking = inner.clone();
        let limit = spec.open_timeout() + timeout;
        let task = connect::runtime().spawn(async move {
            let open = async {
                // No response timeout on the connection: each step of
                // opening it has the connect timeout, the instance read and
                // the check the operation timeout, operations their own.
                let mut c = spec.commands(None).await.map_err(|e| e.to_string())?;
                let instance = match c {
                    Commands::Cluster(_) => String::new(),
                    Commands::Single(_) => {
                        connect::within(timeout, read_instance(&mut c)).await.map_err(|e| e.to_string())?.0
                    }
                };
                Ok((c, instance))
            };
            let (c, instance) = tokio::time::timeout(limit, open)
                .await
                .unwrap_or_else(|_| Err(format!("the connection did not open within {limit:?}")))?;
            if !probe.is_empty() {
                serves(&c, &probe, timeout).await?;
                #[cfg(test)]
                if let Some(inner) = checking.upgrade() {
                    inner.paused("checked");
                }
            }
            Ok((c, instance))
        });
        let unexpected = |e: tokio::task::JoinError| format!("opening the connection failed unexpectedly: {e}");
        // Watched on the runtime too, so the outcome is recorded even when
        // nothing waits for it.
        let watched = connect::runtime().spawn(async move {
            let mut opened = task.await.unwrap_or_else(|e| Err(unexpected(e)));
            // A candidate checks, round by round, the slots that timed out
            // for the first time while it was opened and checked: the slot
            // is locked only to take each round's slots and to decide, never
            // across a check. The rounds share one operation timeout.
            let deadline = tokio::time::Instant::now() + timeout;
            while let Some(more) = inner.upgrade().map(|inner| inner.opened(generation, &opened)) {
                let Ok((c, _)) = &opened else { break };
                if more.is_empty() {
                    break;
                }
                // Its own task, as the first check: one that ends unexpectedly
                // drops the candidate instead of leaving it under way.
                let (c, limit) = (c.clone(), deadline.saturating_duration_since(tokio::time::Instant::now()));
                let check = connect::runtime().spawn(async move { serves(&c, &more, limit).await });
                if let Err(e) = check.await.unwrap_or_else(|e| Err(unexpected(e))) {
                    opened = Err(e);
                }
            }
            opened
        });
        watched.map(move |joined| joined.unwrap_or_else(|e| Err(unexpected(e)))).boxed()
    }

    /// Where a test pauses the broker at `point` (see the tests): it waits
    /// there until the test lets it go on (on the Redis runtime, the
    /// runtime's other work goes on meanwhile).
    #[cfg(test)]
    fn paused(&self, point: &str) {
        let pause = {
            let mut pauses = lock(&self.pause);
            pauses.iter().position(|(at, _)| *at == point).map(|i| pauses.swap_remove(i).1)
        };
        if let Some(barrier) = pause {
            cabby_core::utils::blocking::wait(|| {
                barrier.wait();
                barrier.wait();
            });
        }
    }

    #[cfg(not(test))]
    fn paused(&self, _point: &str) {}

    /// Records what came of connection attempt `generation`, when the slot
    /// still expects it (a later attempt, a shutdown or a connection
    /// dropped since make it a stale one, ignored). An attempt operations
    /// wait for opens the connection or starts the back-off. A candidate
    /// ([`Inner::timed_out`]) that passed its check replaces the connection
    /// when it checked every slot that timed out on it; it is given the keys
    /// of those that timed out for the first time while it was opened and
    /// checked to check next (returned; empty once it is decided), for at
    /// most [`MAX_CHECK_ROUNDS`] rounds, and then it is dropped, the next
    /// candidate coming after the same wait. A candidate that failed its
    /// check is dropped, and the connection stays.
    fn opened(&self, generation: u64, opened: &Opened) -> Vec<String> {
        let mut slot = lock(&self.slot);
        self.paused("opened");
        match &mut *slot {
            Slot::Connecting { generation: g, .. } if *g == generation => match opened {
                Ok((commands, instance)) => {
                    *slot = Slot::Ready(Ready::new(generation, commands.clone(), instance, Replacement::default()));
                    drop(slot);
                    if self.lost.swap(false, Ordering::SeqCst) {
                        self.count(METRIC_RECONNECTS);
                    }
                }
                Err(_) => {
                    *slot = Slot::backing_off();
                    self.lost.store(true, Ordering::SeqCst);
                }
            },
            Slot::Ready(ready) if ready.replacement.running == Some(generation) => {
                let more = if opened.is_ok() { ready.timed_out.check(false) } else { Vec::new() };
                if !more.is_empty() && ready.replacement.rounds < MAX_CHECK_ROUNDS {
                    ready.replacement.rounds += 1;
                    return more;
                }
                let outcome: Result<&(Commands, String), &str> = match opened {
                    Ok(_) if !more.is_empty() => Err("other slots timed out while it was opened and checked"),
                    Ok(opened) => Ok(opened),
                    Err(e) => Err(e),
                };
                let replacement = ready.replacement.ended(more.is_empty());
                match outcome {
                    Ok((commands, instance)) => {
                        *slot = Slot::Ready(Ready::new(generation, commands.clone(), instance, replacement));
                        drop(slot);
                        self.count(METRIC_RECONNECTS);
                        log_info!(
                            log(),
                            "Redis Cluster connection replaced by a new one that serves the slots that timed out"
                        );
                    }
                    Err(e) => {
                        ready.replacement = replacement;
                        drop(slot);
                        log_warn!(
                            log(),
                            &format!("a new Redis Cluster connection was not used, the current one stays, cause: {e}")
                        );
                    }
                }
            }
            _ => {}
        }
        Vec::new()
    }

    /// Puts `next` in place of connection `generation`, when it is the
    /// current one.
    fn discard(&self, generation: u64, next: Slot) {
        let mut slot = lock(&self.slot);
        if matches!(&*slot, Slot::Ready(ready) if ready.generation == generation) {
            *slot = next;
            self.lost.store(true, Ordering::SeqCst);
        }
    }

    /// Drops connection `generation` after a connection error; the next
    /// operation opens a new one.
    fn forget(&self, generation: u64) {
        self.discard(generation, Slot::Idle);
    }

    /// After a timeout on single-node connection `generation`, or a node
    /// that still can't take writes on it when it is new: it is not used
    /// again, and operations fail at once for [`BACKOFF`].
    fn back_off(&self, generation: u64) {
        self.discard(generation, Slot::backing_off());
    }

    /// After operation `op` timed out, by what it did:
    ///
    /// * It waited for an attempt: the attempt goes on, and operations fail
    ///   at once until it ends.
    /// * It used a single-node connection (a plain one or the master a
    ///   Sentinel named): the connection is not used again, and operations
    ///   fail at once for [`BACKOFF`]. Every later command on it would wait
    ///   behind the unanswered one, a connection cut off without notice
    ///   never answers again, and through Sentinel the next attempt asks for
    ///   the master again.
    /// * It used a Redis Cluster connection: the connection stays. A master
    ///   that does not answer holds up the operations that name its slots
    ///   (all of an operation's slots wait for it); the connection goes on
    ///   serving the other masters. The slots of the operation are kept
    ///   ([`TimedOut`]). A candidate, a new connection with a fresh slot
    ///   map, is opened in the background and replaces the connection only
    ///   when it serves every slot kept ([`serves`]): it finds a master that
    ///   replaced the silent one behind a connection that does not notice. A
    ///   candidate without the silent master would stall every operation
    ///   while the `redis` crate refreshes its slot map and dials that
    ///   master, so one that fails the check is dropped. One candidate at a
    ///   time; the wait between them doubles from [`REPLACEMENT_WAIT`] up to
    ///   [`MAX_REPLACEMENT_WAIT`].
    fn timed_out(self: &Arc<Self>, op: &Operation) {
        self.paused("timed out");
        let named = named_slots(&op.calls);
        let mut slot = lock(&self.slot);
        match (op.used.get(), &mut *slot) {
            (Use::Awaiting(g), Slot::Connecting { generation, overdue, .. }) if *generation == g => *overdue = true,
            (Use::Holding(g), Slot::Ready(ready)) if ready.generation == g => match ready.commands {
                Commands::Single(_) => {
                    drop(slot);
                    self.back_off(g);
                }
                Commands::Cluster(_) => {
                    ready.timed_out.record(named);
                    ready.replacement = ready.replacement.rested();
                    if ready.replacement.due() && !ready.timed_out.slots.is_empty() {
                        let next = self.next_generation();
                        ready.replacement.running = Some(next);
                        // Detached: it records its outcome itself.
                        drop(self.attempt(next, ready.timed_out.check(true)));
                    }
                }
            },
            _ => {}
        }
    }

    fn close(&self) {
        *lock(&self.slot) = Slot::Idle;
    }

    /// Runs one call, falling back to `EVAL` when Redis doesn't know the script.
    async fn exec_one(&self, conn: &mut Commands, call: &Call, instance: &str) -> redis::RedisResult<Value> {
        if let (Call::AnyNode(cmd), Commands::Cluster(cluster)) = (call, &mut *conn) {
            let any = RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random);
            return cluster.route_command(cmd.clone(), any).await;
        }
        match self.command(call, true, instance).query_async::<Value>(conn).await {
            Err(e) if e.code() == Some("NOSCRIPT") => self.command(call, false, instance).query_async(conn).await,
            other => other,
        }
    }

    /// Runs the calls: pipelined on one node; in a cluster (their keys may be
    /// in different slots) one after the other, or all at once when
    /// `parallel` (calls whose order does not matter). The replies come per
    /// call; an error that concerns the connection (see
    /// [`is_connection_error`]) or a timeout fails them all.
    async fn exec_on(
        &self,
        conn: &mut Commands,
        calls: &[Call],
        instance: &str,
        parallel: bool,
    ) -> redis::RedisResult<Vec<redis::RedisResult<Value>>> {
        let out = if calls.len() == 1 {
            vec![self.exec_one(conn, &calls[0], instance).await]
        } else if matches!(conn, Commands::Cluster(_)) {
            if parallel {
                let runs = calls.iter().map(|call| {
                    let mut conn = conn.clone();
                    async move { self.exec_one(&mut conn, call, instance).await }
                });
                futures_util::future::join_all(runs).await
            } else {
                // In order: a failed call stops the rest and fails them all.
                let mut out = Vec::with_capacity(calls.len());
                for call in calls {
                    out.push(Ok(self.exec_one(conn, call, instance).await?));
                }
                out
            }
        } else {
            let mut pipe = redis::pipe();
            pipe.ignore_errors();
            for call in calls {
                pipe.add_command(self.command(call, true, instance));
            }
            let replies: Vec<redis::RedisResult<Value>> = pipe.query_async(conn).await?;
            let mut out = Vec::with_capacity(calls.len());
            for (call, reply) in calls.iter().zip(replies) {
                out.push(match reply {
                    // Not run: safe to send again with the script's body.
                    Err(e) if e.code() == Some("NOSCRIPT") => {
                        self.command(call, false, instance).query_async(conn).await
                    }
                    other => other,
                });
            }
            out
        };
        if let Some(e) = out.iter().find_map(|r| r.as_ref().err().filter(|e| is_connection_error(e) || e.is_timeout()))
        {
            return Err(e.clone());
        }
        Ok(out)
    }

    /// Runs the calls on `conn`, reading its instance first when they take it
    /// and it is due.
    async fn exec_with(
        &self,
        conn: &mut Conn,
        calls: &[Call],
        parallel: bool,
    ) -> redis::RedisResult<Vec<redis::RedisResult<Value>>> {
        let commands = &mut conn.commands;
        let instance = match &conn.instance {
            Some(instance) => {
                instance.get_or_try_init(|| async { read_instance(commands).await.map(|(i, _)| i) }).await?
            }
            None => "",
        };
        self.exec_on(commands, calls, instance, parallel).await
    }

    /// Runs the calls. After a connection error the connection is dropped,
    /// and the calls run once more on a new one when that is safe: they are
    /// idempotent, or Redis ran nothing (see [`ran_nothing`]). A node that
    /// still can't take writes on a new connection starts the back-off.
    async fn exec(self: Arc<Self>, op: Arc<Operation>, mode: Mode) -> Result<Vec<redis::RedisResult<Value>>, Failure> {
        let mut retried = false;
        loop {
            let mut conn = self.connection(&op).await?;
            let generation = conn.generation;
            match self.exec_with(&mut conn, &op.calls, mode.parallel).await {
                Err(e) if e.is_timeout() => return Err(Failure::Timeout(self.timeout)),
                Err(e) if ran_nothing(&e) && (retried || conn.fresh) => {
                    self.back_off(generation);
                    return Err(Failure::Redis(e));
                }
                Err(e) if is_connection_error(&e) => {
                    self.forget(generation);
                    if !retried && (mode.idempotent || ran_nothing(&e)) {
                        retried = true;
                        continue;
                    }
                    return Err(Failure::Redis(e));
                }
                other => return other.map_err(Failure::Redis),
            }
        }
    }

    /// Runs the calls within the operation timeout; the replies come per call.
    fn run(self: &Arc<Self>, calls: Vec<Call>, mode: Mode) -> Result<Vec<redis::RedisResult<Value>>, Failure> {
        let expected = calls.len();
        let values = self.within(self.timeout, calls, |inner, op| inner.exec(op, mode))?;
        if values.len() != expected {
            return Err(Failure::Reply(err(format!("expected {expected} replies from Redis, got {}", values.len()))));
        }
        Ok(values)
    }

    /// Opens the connection (or waits for the attempt under way) within
    /// `timeout`.
    fn open(self: &Arc<Self>, timeout: Duration) -> Result<(), Failure> {
        self.within(timeout, Vec::new(), |inner, op| async move { inner.connection(&op).await.map(drop) })
    }

    /// Runs the work `task` makes of operation `calls` (given the shared
    /// state and the operation) on the Redis runtime, within `timeout`; see
    /// [`Inner::timed_out`] for what a timeout does.
    fn within<T, F>(
        self: &Arc<Self>,
        timeout: Duration,
        calls: Vec<Call>,
        task: impl FnOnce(Arc<Self>, Arc<Operation>) -> F,
    ) -> Result<T, Failure>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, Failure>> + Send + 'static,
    {
        if self.closed.load(Ordering::SeqCst) {
            return Err(Failure::Closed);
        }
        let op = Arc::new(Operation { calls, used: Used::default() });
        let task = task(self.clone(), op.clone());
        let result = connect::wait_on(timeout + REPORT_GRACE, async move { tokio::time::timeout(timeout, task).await });
        let result = result.and_then(Result::ok).unwrap_or(Err(Failure::Timeout(timeout)));
        if matches!(result, Err(Failure::Timeout(_))) {
            self.timed_out(&op);
            self.count(METRIC_TIMEOUTS);
        }
        result
    }

    /// Reports a failure: logged, counted, and returned as `<what>, cause:
    /// <reason>`.
    fn failed(&self, what: impl FnOnce() -> String, failure: Failure) -> BrokerError {
        if matches!(failure, Failure::Closed) {
            return err(failure.to_string());
        }
        self.count(METRIC_ERRORS);
        let message = format!("{}, cause: {failure}", what());
        if matches!(failure, Failure::Unavailable | Failure::Stalled) {
            self.log_unavailable(&message);
        } else {
            log_error!(log(), &message);
        }
        err(message)
    }

    fn timed<T>(&self, started: Instant, result: T) -> T {
        if let Some(m) = &self.metrics {
            m.gauge_set(METRIC_OPERATION_MS, u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX));
        }
        result
    }

    /// One operation: runs `calls` within the operation timeout, parses the
    /// replies and reports failures (see [`Inner::failed`]); one failed call
    /// fails the operation.
    fn op<T>(
        self: &Arc<Self>,
        what: impl FnOnce() -> String,
        calls: Vec<Call>,
        mode: Mode,
        parse: impl FnOnce(&[Value]) -> Result<T, BrokerError>,
    ) -> Result<T, BrokerError> {
        let started = Instant::now();
        let result = self.run(calls, mode).and_then(|replies| {
            let values = replies.into_iter().collect::<redis::RedisResult<Vec<Value>>>().map_err(Failure::Redis)?;
            parse(&values).map_err(Failure::Reply)
        });
        self.timed(started, result).map_err(|failure| self.failed(what, failure))
    }

    /// One operation whose calls succeed or fail each on its own (a batch):
    /// the replies per call, each failed call reported as `<what>, cause:
    /// ...`; a failure of the connection fails them all.
    fn op_each(
        self: &Arc<Self>,
        what: impl Fn() -> String,
        calls: Vec<Call>,
        mode: Mode,
    ) -> Result<Vec<Result<Value, BrokerError>>, BrokerError> {
        let started = Instant::now();
        let result = self.timed(started, self.run(calls, mode)).map_err(|failure| self.failed(&what, failure))?;
        Ok(result.into_iter().map(|r| r.map_err(|e| self.failed(&what, Failure::Redis(e)))).collect())
    }

    /// Loads `scripts` on a node.
    fn load(self: &Arc<Self>, scripts: &[Lua]) -> Result<(), BrokerError> {
        let calls = scripts.iter().map(|lua| lua.load_call()).collect();
        let what = || "failed to load scripts into Redis".to_owned();
        self.op(what, calls, Mode::RETRY, |digests| self.loaded(scripts, digests))
    }

    /// Keeps the digests `SCRIPT LOAD` answered for `scripts`.
    fn loaded(&self, scripts: &[Lua], digests: &[Value]) -> Result<(), BrokerError> {
        for (lua, digest) in scripts.iter().zip(digests) {
            let _ = self.digests[lua.index()].set(text(digest).ok_or_else(|| unexpected("SCRIPT LOAD", digest))?);
        }
        Ok(())
    }

    /// Logs a failure during the back-off at most once a second, with the
    /// number of those not logged since.
    fn log_unavailable(&self, message: &str) {
        let suppressed = {
            let mut logged = lock(&self.unavailable_logged);
            if logged.0.is_some_and(|at| at.elapsed() < UNAVAILABLE_LOG_INTERVAL) {
                logged.1 += 1;
                return;
            }
            let suppressed = logged.1;
            *logged = (Some(Instant::now()), 0);
            suppressed
        };
        if suppressed == 0 {
            log_error!(log(), message);
        } else {
            log_error!(log(), &format!("{message} ({suppressed} more since the last record)"));
        }
    }
}

/// How an operation's calls may run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Mode {
    /// Safe to run again after a connection error.
    pub idempotent: bool,
    /// The calls' order does not matter: on a cluster they run at once.
    pub parallel: bool,
}

impl Mode {
    pub(crate) const RETRY: Mode = Mode { idempotent: true, parallel: false };
    pub(crate) const ONCE: Mode = Mode { idempotent: false, parallel: false };
}

/// The Redis broker (see the module docs): multi-node stream history and
/// session cache in one Redis, shared by every node using the same key prefix.
pub struct RedisBroker {
    inner: Arc<Inner>,
    presence: Arc<presence::Presence>,
    /// Set when Pusher is enabled ([`RedisBroker::pusher_cluster`]).
    pusher: OnceLock<Arc<Cluster>>,
    broadcaster: Option<Arc<dyn Broadcaster>>,
    /// Hands stored broadcasts to the broadcaster in offset order, unless
    /// the script publishes them (D-144).
    delivery: DeliveryOrder,
    /// The broadcast script publishes what it stores ([`RedisBroker::publishing`]).
    publishing: bool,
    /// The prefix of the channels it publishes on ([`RedisBroker::channel_prefix`]).
    channels: ChannelPrefix,
    conf: Config,
    tracker: StreamsTracker,
    /// When the last rotation warning was logged (unix seconds, 0: never).
    rotation_warned: AtomicU64,
    announce: String,
}

impl RedisBroker {
    /// A broker on `redis` with `options`; nothing is sent to Redis before
    /// [`Broker::start`]. Fails on invalid options or Redis settings.
    pub fn new(
        broadcaster: Option<Arc<dyn Broadcaster>>,
        presenter: Option<Arc<dyn Presenter>>,
        config: &Config,
        redis: &RedisConfig,
        options: &RedisBrokerConfig,
        metrics: Option<Arc<dyn Instrumenter>>,
    ) -> Result<Self, BrokerError> {
        options.validate()?;
        let spec =
            redis.connect_spec().map_err(|e| err(format!("failed to configure the Redis broker, cause: {e}")))?;
        let mut resolved = redis.clone();
        let _ = resolved.to_client_options();
        let announce = format!(
            "{} (key prefix: {}, history limit: {}, history ttl: {}s, sessions ttl: {}s, presence ttl: {}s)",
            crate::redis::pubsub_start_message("Using Redis broker", &resolved),
            options.key_prefix,
            config.history_limit,
            config.history_ttl,
            config.sessions_ttl,
            config.presence_ttl,
        );
        let timeout = Duration::from_secs(u64::try_from(options.timeout).unwrap_or(1));
        if let Some(m) = &metrics {
            m.register_counter(METRIC_ERRORS, "The total number of failed Redis broker operations");
            m.register_counter(METRIC_TIMEOUTS, "The total number of Redis broker operations that timed out");
            m.register_counter(
                METRIC_RECONNECTS,
                "The total number of Redis broker connections opened again after a failure",
            );
            m.register_counter(
                METRIC_EPOCH_ROTATIONS,
                "The total number of streams the Redis broker gave a new epoch because their state was lost or their Redis instance changed",
            );
            m.register_gauge(METRIC_OPERATION_MS, "The duration of the last Redis broker operation (milliseconds)");
        }
        Ok(Self {
            inner: Arc::new(Inner {
                spec,
                keys: Keys::new(&options.key_prefix),
                timeout,
                slot: Mutex::new(Slot::Idle),
                generation: AtomicU64::new(0),
                lost: AtomicBool::new(false),
                digests: Default::default(),
                metrics,
                closed: AtomicBool::new(false),
                unavailable_logged: Mutex::new((None, 0)),
                #[cfg(test)]
                pause: Mutex::new(Vec::new()),
            }),
            presence: Arc::new(presence::Presence::new(presenter, presence::Timing::new(config.presence_ttl, timeout))),
            pusher: OnceLock::new(),
            delivery: DeliveryOrder::new(broadcaster.clone()),
            broadcaster,
            publishing: false,
            channels: ChannelPrefix::default(),
            conf: config.clone(),
            tracker: StreamsTracker::new(),
            rotation_warned: AtomicU64::new(0),
            announce,
        })
    }

    /// Makes the broadcast script publish each message it stores on the
    /// stream's Redis pub/sub channel, for Redis pub/sub on the same Redis
    /// (the subscriber's channels are the stream names, under the prefix
    /// [`RedisBroker::channel_prefix`] gives): every node then
    /// gets a stream's messages in offset order, and a stored message is
    /// published. The broadcaster still gets transient messages and remote
    /// commands, and the streams its pub/sub refuses
    /// ([`Broadcaster::stream_refusal`], D-178, D-194), which get nothing
    /// published on pub/sub's own channels. The broker's user needs
    /// `PUBLISH` on the streams' channels.
    pub fn publishing(mut self) -> Self {
        self.publishing = true;
        self
    }

    /// Publishes on `<prefix>:<stream>` instead of the stream's name, as
    /// Redis pub/sub does with that channel prefix (`[redis_pubsub]
    /// channel_prefix`; empty: the stream's name).
    pub fn channel_prefix(mut self, prefix: &str) -> Self {
        self.channels = ChannelPrefix::new(prefix);
        self
    }

    /// Shares this node's Pusher channel occupancy with the other nodes on
    /// the same Redis (D-250), once the result is started. Presence then
    /// reports the members of Pusher channels there too, once for all nodes.
    /// Its scripts record these members from the first call on, which
    /// therefore comes before the broker starts.
    pub(crate) fn pusher_cluster(&self) -> Arc<Cluster> {
        let cluster = self.pusher.get_or_init(|| {
            let timing = crate::pusher::cluster::Timing::new(self.conf.presence_ttl, self.inner.timeout);
            let store = pusher_cluster::RedisStore::new(self.inner.clone(), timing);
            let cluster = Cluster::new(Arc::new(store), timing);
            self.presence.report_members(cluster.clone(), token());
            cluster
        });
        cluster.clone()
    }

    /// Counts a rotated epoch; warns at most once a minute.
    fn rotated(&self, stream: &str, epoch: &str) {
        self.inner.count(METRIC_EPOCH_ROTATIONS);
        let now = unix_secs();
        let last = self.rotation_warned.load(Ordering::SeqCst);
        if now.saturating_sub(last) >= ROTATION_WARNING_INTERVAL.as_secs()
            && self.rotation_warned.compare_exchange(last, now, Ordering::SeqCst, Ordering::SeqCst).is_ok()
        {
            log_warn!(
                log(),
                "a stream got a new epoch: its state was lost or its Redis instance changed (a restart, a failover); clients resync",
                "stream" => stream,
                "epoch" => epoch
            );
        } else {
            log_debug!(log(), "a stream got a new epoch", "stream" => stream, "epoch" => epoch);
        }
    }

    /// A read of the stream (see [`READ_LUA`]).
    fn snapshot(
        &self,
        stream: &str,
        mode: ReadMode,
        limit: usize,
        after: u64,
        since: i64,
        epoch: &str,
    ) -> Result<Snapshot, BrokerError> {
        let keys = &self.inner.keys;
        let call = Call::Eval {
            lua: Lua::Read,
            keys: vec![keys.meta(stream), keys.hist(stream)],
            args: vec![
                count_arg(limit).to_string().into_bytes(),
                self.conf.history_ttl.to_string().into_bytes(),
                mode.arg().as_bytes().to_vec(),
                after.to_string().into_bytes(),
                since.to_string().into_bytes(),
                epoch.as_bytes().to_vec(),
            ],
        };
        let what = || format!("failed to read history from Redis: stream={stream}");
        self.inner.op(what, vec![call], Mode::RETRY, |v| parse_snapshot(&v[0]))
    }

    fn message(stream: &str, item: Item) -> StreamMessage {
        StreamMessage { stream: stream.to_owned(), data: item.data, offset: item.offset, epoch: item.epoch, meta: None }
    }

    fn session_eval(&self, sid: &str, lua: Lua, data: Option<Vec<u8>>) -> Call {
        let mut args: Vec<_> = data.into_iter().collect();
        args.push(ttl_secs(self.conf.sessions_ttl).to_string().into_bytes());
        Call::Eval { lua, keys: vec![self.inner.keys.session(sid)], args }
    }

    fn touch_call(&self, sid: &str) -> Call {
        self.session_eval(sid, Lua::TouchSession, None)
    }

    /// The command `name` on a session's entry.
    fn session_call(&self, name: &str, sid: &str) -> Keyed {
        Call::keyed(name, self.inner.keys.session(sid))
    }
}

impl Drop for RedisBroker {
    fn drop(&mut self) {
        self.presence.stop();
        if let Some(cluster) = self.pusher.get() {
            cluster.stop();
        }
    }
}

impl Broker for RedisBroker {
    /// Opens the connection, then loads the scripts and reads the server's
    /// version and instance. Opening the connection may take one connect
    /// timeout for each step of it that waits for servers
    /// ([`ConnectSpec::open_timeout`]), with the operation timeout on top;
    /// the rest gets the operation timeout.
    fn start(&self) -> Result<(), BrokerError> {
        // On a cluster, the version and the instance check come from one
        // node, and the scripts are loaded there: the other nodes get them
        // with `EVAL` when `EVALSHA` finds them missing.
        let mut calls: Vec<Call> = Lua::CORE.iter().map(|lua| lua.load_call()).collect();
        for section in ["server", "replication"] {
            let mut info = redis::cmd("INFO");
            info.arg(section);
            calls.push(Call::AnyNode(info));
        }
        let what = || "failed to start the Redis broker".to_owned();
        let opening = self.inner.spec.open_timeout() + self.inner.timeout;
        self.inner.open(opening).map_err(|failure| self.inner.failed(what, failure))?;
        let info = self.inner.op(what, calls, Mode::RETRY, |v| {
            let (digests, info) = v.split_at(Lua::CORE.len());
            self.inner.loaded(&Lua::CORE, digests)?;
            Ok(info.iter().filter_map(text).collect::<String>())
        })?;
        let version = info.lines().find_map(|l| l.strip_prefix("redis_version:")).unwrap_or("unknown").trim();
        if !parse_instance(&info).1 {
            log_warn!(
                log(),
                "Redis reports no run_id or master_replid: restart and failover detection is off, so offsets may repeat in an epoch after a restart from a snapshot or a failover"
            );
        }
        self.presence.spawn(&self.inner)?;
        let publishing = if self.publishing { ", publishing to Redis pub/sub" } else { "" };
        log_info!(log(), &format!("Redis broker is ready (Redis {version}, epochs per stream{publishing})"));
        Ok(())
    }

    fn shutdown(&self) -> Result<(), BrokerError> {
        self.shutdown_within(self.inner.timeout + REPORT_GRACE)
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), BrokerError> {
        let deadline = Instant::now() + remaining;
        // The acknowledgements still queued go first (within one operation).
        self.presence.finish(remaining.min(self.inner.timeout + REPORT_GRACE));
        // Then this node's Pusher subscriptions, which no longer count.
        if let Some(cluster) = self.pusher.get() {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster.finish(left.min(self.inner.timeout + REPORT_GRACE));
        }
        self.inner.closed.store(true, Ordering::SeqCst);
        self.inner.close();
        log_debug!(log(), "Redis broker is shut down");
        Ok(())
    }

    fn announce(&self) -> String {
        self.announce.clone()
    }

    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        if msg.meta.as_ref().is_some_and(|m| m.transient) {
            if let Some(b) = &self.broadcaster {
                b.broadcast(msg);
            }
            return Ok(());
        }
        let keys = &self.inner.keys;
        let ttl = ttl_secs(self.conf.history_ttl);
        // The script publishes on the channel it is given. A stream whose
        // channel name is empty (an empty stream without a channel prefix),
        // or that the broadcaster's pub/sub refuses (D-178, D-194), goes to
        // the broadcaster instead, as without publishing: an empty channel
        // tells the script not to publish.
        let refused = || self.broadcaster.as_ref().is_some_and(|b| b.stream_refusal(&msg.stream).is_some());
        let channel = if self.publishing && !refused() { self.channels.channel(&msg.stream) } else { "".into() };
        let publishing = !channel.is_empty();
        let head = if publishing { json_head(msg) } else { Vec::new() };
        let call = Call::Eval {
            lua: Lua::Add,
            keys: vec![keys.meta(&msg.stream), keys.hist(&msg.stream)],
            args: vec![
                msg.data.as_bytes().to_vec(),
                count_arg(self.conf.history_limit).to_string().into_bytes(),
                ttl.to_string().into_bytes(),
                ttl.saturating_mul(10).to_string().into_bytes(),
                cabby_core::utils::nanoid(6).into_bytes(),
                token().into_bytes(),
                channel.as_bytes().to_vec(),
                head,
            ],
        };
        let what = || format!("failed to add message to Redis stream: stream={}", msg.stream);
        let ticket = (!publishing).then(|| self.delivery.begin(&msg.stream));
        // Not run again by the broker after a connection error (unless Redis
        // ran nothing): the broadcast may have been stored. A resend by the
        // Redis Cluster client carries the same token and is stored once.
        let (offset, epoch, change) = self.inner.op(what, vec![call], Mode::ONCE, |v| parse_added(&v[0]))?;
        if change == EpochChange::Rotated {
            self.rotated(&msg.stream, &epoch);
        }
        if let Some(ticket) = ticket {
            ticket.deliver(StreamMessage { epoch, offset, ..msg.clone() });
        }
        Ok(())
    }

    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        if let Some(b) = &self.broadcaster {
            b.broadcast_command(msg);
        }
        Ok(())
    }

    fn subscribe(&self, stream: &str) -> String {
        self.tracker.add(stream, &mut || {
            if let Some(b) = &self.broadcaster {
                b.subscribe(stream);
            }
        });
        stream.to_owned()
    }

    fn unsubscribe(&self, stream: &str) -> String {
        self.tracker.remove(stream, &mut || {
            if let Some(b) = &self.broadcaster {
                b.unsubscribe(stream);
            }
        });
        stream.to_owned()
    }

    fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        let snapshot = self.snapshot(stream, ReadMode::From, self.conf.history_limit, offset, i64::MIN, epoch)?;
        Ok(snapshot.after(epoch, offset)?.into_iter().map(|i| Self::message(stream, i)).collect())
    }

    /// Every kept message at or after `ts`, each with the epoch it was
    /// written in.
    fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        let snapshot = self.snapshot(stream, ReadMode::Since, self.conf.history_limit, 0, ts, "")?;
        if !snapshot.exists {
            return Ok(None);
        }
        Ok(Some(snapshot.entries.into_iter().map(|i| Self::message(stream, i)).collect()))
    }

    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
        let data = session.to_cache_entry().map_err(|e| err(format!("failed to serialize session, cause: {e}")))?;
        let call = self.session_eval(sid, Lua::CommitSession, Some(data));
        let reply = self.inner.op(
            || "failed to save session to Redis".to_owned(),
            vec![call],
            Mode::RETRY,
            |v| Ok(v[0].clone()),
        )?;
        session_reply(&reply)
    }

    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        let c = self.session_call("GET", sid);
        self.inner.op(
            || "failed to restore session from Redis".to_owned(),
            vec![c.into()],
            Mode::RETRY,
            |v| match &v[0] {
                Value::Nil => Ok(None),
                other => bytes(other)
                    .map(|b| (b != cabby_core::broker::MOVED_SESSION).then(|| b.to_vec()))
                    .ok_or_else(|| unexpected("session", other)),
            },
        )
    }

    /// A `GET`, then [`MOVE_LUA`] with what it read.
    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        take_by_compare(
            take,
            || Ok(self.restore_session(sid)?.map(|data| (data, ()))),
            |data, ()| {
                let call = self.session_eval(sid, Lua::MoveSession, Some(data.to_vec()));
                let what = || "failed to take session from Redis".to_owned();
                self.inner.op(what, vec![call], Mode::RETRY, |v| {
                    int(&v[0]).map(|n| n == 1).ok_or_else(|| unexpected("session take", &v[0]))
                })
            },
        )
    }

    fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
        self.touch_sessions(&[sid.to_owned()])
            .map_err(|e| e.first)
            .and_then(|moved| if moved.is_empty() { Ok(()) } else { Err(BrokerError::session_moved()) })
    }

    /// Pipeline one conditional refresh per key, retaining each reply.
    fn touch_sessions(&self, sids: &[String]) -> Result<Vec<String>, TouchFailures> {
        if sids.is_empty() {
            return Ok(vec![]);
        }
        let calls = sids.iter().map(|sid| self.touch_call(sid)).collect();
        let mode = Mode { idempotent: true, parallel: true };
        let results = self
            .inner
            .op_each(|| format!("failed to touch {} sessions in Redis", sids.len()), calls, mode)
            .map_err(|e| TouchFailures::all(sids.len(), e))?;
        TouchFailures::of(sids, results.into_iter().map(|r| r.and_then(|v| session_reply(&v))))
    }

    fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
        let c = self.session_call("DEL", sid);
        self.inner.op(|| "failed to delete session from Redis".to_owned(), vec![c.into()], Mode::RETRY, |_| Ok(()))
    }

    /// Presence is shared through Redis (D-143, see [`presence`]).
    fn supports_presence(&self) -> bool {
        true
    }

    fn presence_add(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: serde_json::Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.presence.add(&self.inner, stream, sid, pid, info, false)
    }

    fn presence_replace(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: serde_json::Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.presence.add(&self.inner, stream, sid, pid, info, true)
    }

    fn presence_remove(&self, stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        self.presence.remove(&self.inner, stream, sid)
    }

    fn presence_info(&self, stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        self.presence.info(&self.inner, stream, opts)
    }

    fn restore_presence(&self, prev_sid: &str, sid: &str, streams: &[String]) -> Result<(), BrokerError> {
        self.presence.restore(&self.inner, prev_sid, sid, streams)
    }

    /// Queues the touch: it is sent to Redis by the broker's touch thread.
    fn touch_presence(&self, sid: &str) -> Result<(), BrokerError> {
        self.presence.touch(sid);
        Ok(())
    }

    fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        // The newest entry decides: no entries are needed back.
        let snapshot = self.snapshot(stream, ReadMode::Peak, self.conf.history_limit.min(1), 0, i64::MIN, "")?;
        if !snapshot.exists || snapshot.latest == 0 {
            return Ok(None);
        }
        Ok(Some(StreamMessage { offset: snapshot.latest, epoch: snapshot.epoch, ..Default::default() }))
    }

    /// [`READ_LUA`] asked for one entry: the newest kept, in whichever epoch
    /// it was written.
    fn latest_message(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        let limit = self.conf.history_limit.min(1);
        let mut snapshot = self.snapshot(stream, ReadMode::Since, limit, 0, i64::MIN, "")?;
        Ok(snapshot.entries.pop().map(|item| Self::message(stream, item)))
    }

    fn shares_history(&self) -> bool {
        true
    }

    /// [`REVOKE_LUA`] on the identifiers' key (one Redis Cluster slot).
    fn record_revocation(&self, identifiers: &str, at: i64) -> Result<(), BrokerError> {
        let ttl = revocation_ttl(&self.conf).as_secs();
        let call = Call::Eval {
            lua: Lua::Revoke,
            keys: vec![self.inner.keys.revocation(identifiers)],
            args: vec![at.to_string().into_bytes(), ttl.to_string().into_bytes()],
        };
        self.inner.op(|| "failed to keep a remote disconnect in Redis".to_owned(), vec![call], Mode::RETRY, |_| Ok(()))
    }

    fn revoked_at(&self, identifiers: &str) -> Result<Option<i64>, BrokerError> {
        let c = Call::keyed("GET", self.inner.keys.revocation(identifiers));
        self.inner.op(
            || "failed to read remote disconnects from Redis".to_owned(),
            vec![c.into()],
            Mode::RETRY,
            |v| match &v[0] {
                Value::Nil => Ok(None),
                other => int(other).map(Some).ok_or_else(|| unexpected("revocation", other)),
            },
        )
    }

    /// One `HMGET` of each stream's meta hash, pipelined (on a Redis Cluster,
    /// sent at once to the nodes that hold them). Reads no message.
    fn stream_positions(&self, streams: &[&str]) -> Result<Vec<StreamPosition>, BrokerError> {
        if streams.is_empty() {
            return Ok(Vec::new());
        }
        let calls = streams
            .iter()
            .map(|stream| Call::keyed("HMGET", self.inner.keys.meta(stream)).arg("offset").arg("epoch").into())
            .collect();
        let replies = self.inner.op_each(
            || "failed to read stream positions from Redis".to_owned(),
            calls,
            Mode { idempotent: true, parallel: true },
        )?;
        Ok(replies.into_iter().map(|r| r.map_or(StreamPosition::Unknown, |v| meta_position(&v))).collect())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cabby_core::broker::{Memory, SystemClock};
    use redis::cluster_routing::Slot;

    use super::*;

    fn entry(offset: u64, timestamp: i64, data: &str) -> Item {
        Item { offset, timestamp, data: data.to_owned(), epoch: "e1".to_owned() }
    }

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec())
    }

    fn broker(options: &RedisBrokerConfig, metrics: Option<Arc<dyn Instrumenter>>) -> Result<RedisBroker, BrokerError> {
        let mut config = Config::new();
        config.history_limit = 7;
        RedisBroker::new(None, None, &config, &RedisConfig::new(), options, metrics)
    }

    /// Deviation D-143: the Redis broker keeps presence. A touch only queues
    /// the session, and one without presence on this node is not even queued:
    /// neither waits for Redis (here, none is running).
    #[test]
    fn deviation_d143_presence_is_supported_and_touches_never_wait() {
        let broker = broker(&RedisBrokerConfig::new(), None).unwrap();
        assert!(broker.supports_presence());
        let started = Instant::now();
        assert_eq!(Ok(()), broker.touch_presence("sid"));
        assert!(started.elapsed() < Duration::from_millis(100));
    }

    /// Deviation D-143: a stream's presence keys share its history's slot, and
    /// the presence index is in one slot of its own, so no presence script
    /// spans two slots.
    #[test]
    fn deviation_d143_presence_keys_share_the_streams_slot_and_the_index_its_own() {
        let keys = Keys::new("app");
        assert_eq!(
            vec![
                "app:{s:chat/1}:pinfo",
                "app:{s:chat/1}:prefs",
                "app:{s:chat/1}:psids",
                "app:{s:chat/1}:pdl",
                "app:{s:chat/1}:pout",
                "app:{s:chat/1}:pdue",
                "app:{s:chat/1}:pseq",
                "app:{s:chat/1}:pmoved"
            ],
            keys.presence("chat/1")
        );
        assert_eq!(
            vec!["app:{presence}:due", "app:{presence}:ver", "app:{presence}:seq", "app:{presence}:pass"],
            keys.presence_index()
        );
        for stream in ["", "a", "a}b", "{x}", "presence-room", "{presence}"] {
            let slot = Slot::for_key(keys.meta(stream));
            assert!(keys.presence(stream).iter().all(|k| Slot::for_key(k) == slot), "{stream:?}");
        }
        let index = keys.presence_index();
        assert!(index.iter().all(|k| Slot::for_key(k) == Slot::for_key(&index[0])));
    }

    /// Deviation D-143: the times derived from `presence_ttl` and the
    /// operation timeout.
    #[test]
    fn deviation_d143_presence_timing() {
        let t = presence::Timing::new(15, Duration::from_secs(5));
        assert_eq!(
            "Timing { ttl_ms: 15000, lifetime_ms: 90000, lease_ms: 12000, hold_ms: 15000, claim_age_ms: 6000, live: 8.5s, stale: 40s, reindex: 15s }",
            format!("{t:?}")
        );
        let t = presence::Timing::new(0, Duration::from_secs(1));
        assert_eq!(
            "Timing { ttl_ms: 0, lifetime_ms: 60000, lease_ms: 4000, hold_ms: 1000, claim_age_ms: 2000, live: 1s, stale: 10s, reindex: 1s }",
            format!("{t:?}")
        );
    }

    /// Each script's digest slot is its position in [`Lua::CORE`], then
    /// [`Lua::PUSHER`].
    #[test]
    fn every_script_is_listed_in_order() {
        for (i, lua) in Lua::CORE.iter().chain(&Lua::PUSHER).enumerate() {
            assert_eq!(i, lua.index(), "{lua:?}");
        }
        assert_eq!(Lua::COUNT, Lua::PusherChannels.index() + 1);
    }

    #[test]
    fn announce_names_the_redis_and_the_settings() {
        let broker = broker(&RedisBrokerConfig::new(), None).unwrap();
        assert_eq!(
            "Using Redis broker: localhost:6379 (key prefix: __cabby__, history limit: 7, history ttl: 300s, sessions ttl: 300s, presence ttl: 15s)",
            broker.announce()
        );
    }

    #[test]
    fn invalid_options_are_rejected_before_connecting() {
        let options = RedisBrokerConfig { key_prefix: "{app}".into(), timeout: 5 };
        assert!(broker(&options, None).is_err());
        let mut redis = RedisConfig::new();
        redis.url = "redis://localhost:notaport".into();
        let e = RedisBroker::new(None, None, &Config::new(), &redis, &RedisBrokerConfig::new(), None).err().unwrap();
        assert!(e.message.starts_with("failed to configure the Redis broker, cause: "), "{e}");
    }

    /// A Redis Cluster master that takes connections and never answers,
    /// both given in the URL and named by the slot map, holds up opening the
    /// connection for one dial timeout for the given nodes and one for the
    /// masters of the slot map. The start allows for both, then loads the
    /// scripts on the healthy master within the operation timeout. It used to
    /// fail after the operation timeout plus one dial timeout.
    #[test]
    fn start_waits_for_each_step_of_opening_a_cluster_connection() {
        use crate::redis::sentinel_tests::{Fake, Script, bulk, cluster_slots};
        let bind = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        // The stalled master: the system takes its connections.
        let (listener, stalled_listener) = (bind(), bind());
        let (healthy, stalled) = (listener.local_addr().unwrap(), stalled_listener.local_addr().unwrap());
        let master = Fake::serving(
            listener,
            Script {
                replies: vec![
                    ("CLUSTER SLOTS", cluster_slots(&[healthy, stalled])),
                    ("SCRIPT LOAD", bulk("0123456789abcdef0123456789abcdef01234567")),
                    ("INFO", bulk("redis_version:7.2.4\nrun_id:r1\nmaster_replid:m1\n")),
                ],
                ..Script::default()
            },
        );
        let mut redis = RedisConfig::new();
        redis.url = format!("redis://{healthy}?addr={stalled}&dial_timeout=1500ms");
        let options = RedisBrokerConfig { timeout: 1, ..RedisBrokerConfig::new() };
        let broker = RedisBroker::new(None, None, &Config::new(), &redis, &options, None).unwrap();

        let started = Instant::now();
        let result = broker.start().map_err(|e| e.message);
        let elapsed = started.elapsed();
        let _ = broker.shutdown();

        assert_eq!(Ok(()), result);
        assert_eq!(Lua::CORE.len(), master.count("SCRIPT LOAD"));
        // Longer than the operation timeout plus one dial timeout: the
        // stalled master held up both steps.
        assert!(elapsed > Duration::from_millis(2500), "{elapsed:?}");
    }

    /// The reply of a node without cluster support to `CLUSTER SLOTS`.
    const NOT_A_CLUSTER: &str = "-ERR This instance has cluster support disabled\r\n";

    /// A Redis Cluster of two fake masters: the first half of the slots on
    /// `healthy`, the second on `stalled`, which `frozen` silences
    /// (`held`: commands it answers only once released). `healthy`
    /// answers `MOVED` for the other master's slots, as a node of a real
    /// cluster does. Connect timeout 1.5 s (longer than the operation
    /// timeout, as by default), operation timeout 1 s.
    struct FakeCluster {
        broker: RedisBroker,
        metrics: Arc<crate::metrics::Metrics>,
        frozen: Arc<AtomicBool>,
        healthy_frozen: Arc<AtomicBool>,
        masters: [crate::redis::sentinel_tests::Fake; 2],
    }

    impl FakeCluster {
        fn start(held: Option<(&'static str, Arc<connect::Signal>)>) -> Self {
            Self::holding(held.into_iter().collect())
        }

        /// With the commands `stalled` holds.
        fn holding(held: Vec<(&'static str, Arc<connect::Signal>)>) -> Self {
            use crate::redis::sentinel_tests::{Fake, Script, bulk, cluster_slots};
            let bind = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let (healthy_listener, stalled_listener) = (bind(), bind());
            let (healthy, stalled) = (healthy_listener.local_addr().unwrap(), stalled_listener.local_addr().unwrap());
            let (frozen, healthy_frozen) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
            let script = |frozen: &Arc<AtomicBool>| Script {
                replies: vec![
                    ("CLUSTER SLOTS", cluster_slots(&[healthy, stalled])),
                    ("SCRIPT LOAD", bulk("0123456789abcdef0123456789abcdef01234567")),
                    ("INFO", bulk("redis_version:7.2.4\nrun_id:r1\nmaster_replid:m1\n")),
                ],
                frozen: Some(frozen.clone()),
                ..Script::default()
            };
            let masters = [
                Fake::serving(
                    healthy_listener,
                    Script { moved: Some(((8192, 16383), stalled)), ..script(&healthy_frozen) },
                ),
                Fake::serving(stalled_listener, Script { held, ..script(&frozen) }),
            ];
            let mut redis = RedisConfig::new();
            redis.url = format!("redis://{healthy}?addr={stalled}&dial_timeout=1500ms");
            let options = RedisBrokerConfig { timeout: 1, ..RedisBrokerConfig::new() };
            let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
            let broker = RedisBroker::new(None, None, &Config::new(), &redis, &options, Some(metrics.clone())).unwrap();
            broker.start().unwrap();
            FakeCluster { broker, metrics, frozen, healthy_frozen, masters }
        }

        /// Session ids whose keys' slots are the stalled master's, or not.
        fn sids(&self, on_stalled: bool) -> impl Iterator<Item = String> + '_ {
            let healthy: std::collections::HashSet<Slot> = (0..8192).filter_map(Slot::new).collect();
            let keys = &self.broker.inner.keys;
            (0..)
                .map(|i| format!("s{i}"))
                .filter(move |sid| healthy.contains(&Slot::for_key(keys.session(sid))) != on_stalled)
        }

        fn count(&self, name: &str) -> u64 {
            self.metrics.counter(name).unwrap().value()
        }

        /// The current connection's generation, connection and replacement.
        fn ready(&self) -> (u64, Commands, Replacement) {
            match &*lock(&self.broker.inner.slot) {
                super::Slot::Ready(ready) => (ready.generation, ready.commands.clone(), ready.replacement),
                _ => panic!("no open connection"),
            }
        }

        /// Sets the current connection's replacement.
        fn set_replacement(&self, replacement: Replacement) {
            if let super::Slot::Ready(ready) = &mut *lock(&self.broker.inner.slot) {
                ready.replacement = replacement;
            }
        }

        /// No candidate comes for a minute.
        fn no_candidate(&self) {
            self.set_replacement(Replacement {
                next: Some(Instant::now() + Duration::from_secs(60)),
                ..Replacement::default()
            });
        }

        /// How many checks of `sid`'s entry (`EXISTS`) the masters received.
        fn checks(&self, sid: &str) -> usize {
            let name = format!("EXISTS {}", self.broker.inner.keys.session(sid));
            self.masters.iter().map(|master| master.count(&name)).sum()
        }

        /// An operation on a healthy master's slot: it succeeds within the
        /// operation timeout.
        fn succeeds(&self, sid: &str) {
            let started = Instant::now();
            self.broker.delete_session(sid).unwrap_or_else(|e| panic!("{sid}: {e}"));
            assert!(started.elapsed() < Duration::from_secs(1), "{sid} took {:?}", started.elapsed());
        }

        /// An operation that gets no answer: it times out after the
        /// operation timeout.
        fn times_out(&self, sid: &str) {
            let started = Instant::now();
            let e = self.broker.delete_session(sid).unwrap_err();
            assert!(e.message.ends_with("cause: operation timed out after 1s"), "{e}");
            let elapsed = started.elapsed();
            assert!(
                elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(1) + REPORT_GRACE,
                "{elapsed:?}"
            );
        }
    }

    /// One master of a Redis Cluster stops answering on an open connection.
    /// Operations on its slots time out; the connection keeps serving the
    /// other master, whose operations all succeed within the operation
    /// timeout, also while a candidate connection is checked and after it
    /// has been dropped: the candidate has no connection to the silent
    /// master, so the check on its slot (redirected there by `MOVED`) gets no
    /// answer. Once the master answers again, operations on its slots
    /// succeed. A timeout used to drop the connection, and the connection
    /// that replaced it stalled every operation while the `redis` crate
    /// refreshed its slot map.
    #[test]
    fn a_frozen_cluster_master_holds_up_only_the_operations_on_its_slots() {
        let cluster = FakeCluster::start(None);
        cluster.frozen.store(true, Ordering::SeqCst);
        /// Stops the other thread when the test ends, also on a failure.
        struct Stop<'a>(&'a AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let stopped = AtomicBool::new(false);
        std::thread::scope(|s| {
            // Operations on the frozen master's slots all along.
            s.spawn(|| {
                for sid in cluster.sids(true) {
                    if stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    cluster.times_out(&sid);
                    std::thread::sleep(Duration::from_millis(200));
                }
            });
            let _stop = Stop(&stopped);
            // Until two candidates were checked and dropped, and after.
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut healthy = cluster.sids(false);
            let mut done = 0;
            loop {
                cluster.succeeds(&healthy.next().unwrap());
                done += 1;
                let replacement = cluster.ready().2;
                if replacement.running.is_none() && replacement.tried >= 2 && done >= 100 {
                    break;
                }
                assert!(Instant::now() < deadline, "two candidates within 30 s ({done} operations)");
                std::thread::sleep(Duration::from_millis(20));
            }
            for sid in healthy.take(50) {
                cluster.succeeds(&sid);
            }
        });
        assert_eq!(0, cluster.count(METRIC_RECONNECTS), "no candidate replaced the connection");

        cluster.frozen.store(false, Ordering::SeqCst);
        cluster.broker.delete_session(&cluster.sids(true).next().unwrap()).expect("the master answers again");
        let _ = cluster.broker.shutdown();
    }

    /// With every master silent, an operation on a slot that has not just
    /// timed out waits the operation timeout: the connection is kept, so
    /// there is no back-off. (A repeat on a slot that timed out less than
    /// 1 s ago fails at once.)
    #[test]
    fn with_every_cluster_master_silent_there_is_no_back_off() {
        let cluster = FakeCluster::start(None);
        cluster.frozen.store(true, Ordering::SeqCst);
        cluster.healthy_frozen.store(true, Ordering::SeqCst);
        for sid in cluster.sids(false).take(3) {
            cluster.times_out(&sid);
        }
        cluster.frozen.store(false, Ordering::SeqCst);
        cluster.healthy_frozen.store(false, Ordering::SeqCst);
        let _ = cluster.broker.shutdown();
    }

    /// A master that answers checks and reads but not writes passes the
    /// check, so candidates replace the connection, ever less often: the wait between
    /// them doubles (1 s, 2 s, 4 s, ...). Without it a new connection was
    /// opened after each timeout.
    #[test]
    fn candidates_for_a_master_that_answers_only_reads_come_ever_less_often() {
        let answer = Arc::new(connect::Signal::default());
        let cluster = FakeCluster::start(Some(("DEL", answer.clone())));
        let started = Instant::now();
        let mut timeouts = 0;
        for sid in cluster.sids(true) {
            if started.elapsed() > Duration::from_millis(6500) {
                break;
            }
            cluster.times_out(&sid);
            timeouts += 1;
        }
        // Candidates at the first timeout, at least 1 s after it ended, then
        // 2 s after that: three in 6.5 s at most.
        let replaced = cluster.count(METRIC_RECONNECTS);
        assert!((2..=3).contains(&replaced), "{replaced} candidates replaced it after {timeouts} timeouts");
        answer.set();
        let _ = cluster.broker.shutdown();
    }

    /// The outcome of a candidate the slot no longer expects (an older one,
    /// or one recorded already) changes nothing: only the candidate under
    /// way replaces the connection.
    #[test]
    fn a_late_outcome_of_an_older_candidate_leaves_the_connection_alone() {
        let cluster = FakeCluster::start(None);
        let inner = &cluster.broker.inner;
        let (current, commands, _) = cluster.ready();
        let (older, newer) = (inner.next_generation(), inner.next_generation());
        expect_candidate(inner, newer);
        let opened: Opened = Ok((commands, String::new()));

        inner.opened(older, &opened);
        inner.opened(older, &Err("late".to_owned()));
        let (generation, _, replacement) = cluster.ready();
        assert_eq!((current, Some(newer)), (generation, replacement.running));

        inner.opened(newer, &opened);
        assert_eq!(newer, cluster.ready().0);
        inner.opened(older, &opened);
        inner.opened(newer, &Err("again".to_owned()));
        let (generation, _, replacement) = cluster.ready();
        assert_eq!((newer, None, 1), (generation, replacement.running, replacement.tried));
        assert_eq!(1, cluster.count(METRIC_RECONNECTS));
        let _ = cluster.broker.shutdown();
    }

    /// Runs `work` on its own thread; panics when it does not finish within
    /// 10 s (a deadlock).
    fn finishes(what: &'static str, work: impl FnOnce() + Send + 'static) -> impl FnOnce() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            work();
            let _ = tx.send(());
        });
        move || rx.recv_timeout(Duration::from_secs(10)).unwrap_or_else(|_| panic!("{what} did not finish"))
    }

    /// Pauses the broker the next time it comes to `point`
    /// ([`Inner::paused`]): the first wait on the barrier returns when it
    /// is there, the second lets it go on.
    fn pause_at(inner: &Inner, point: &'static str) -> Arc<std::sync::Barrier> {
        let barrier = Arc::new(std::sync::Barrier::new(2));
        lock(&inner.pause).push((point, barrier.clone()));
        barrier
    }

    /// Records `opened` for candidate `generation` on its own thread, and
    /// returns once it holds the slot: with the function that lets it go
    /// on, and the one that waits for it to finish.
    fn pause_opened(inner: &Arc<Inner>, generation: u64, opened: Opened) -> (impl FnOnce(), impl FnOnce()) {
        let barrier = pause_at(inner, "opened");
        let inner = inner.clone();
        let done = finishes("the replacement", move || drop(inner.opened(generation, &opened)));
        meet(&barrier);
        (move || meet(&barrier), done)
    }

    /// Makes candidate `generation` the one under way, as a timeout starts
    /// it: it checks the slots that timed out so far.
    fn expect_candidate(inner: &Inner, generation: u64) {
        if let super::Slot::Ready(ready) = &mut *lock(&inner.slot) {
            ready.replacement.running = Some(generation);
            ready.timed_out.check(true);
        }
    }

    /// An operation times out while a candidate replaces the connection: the timeout
    /// comes to the slot while the replacement holds it, waits, and then finds
    /// its connection replaced, so it starts no candidate. An operation
    /// started meanwhile gets the new connection. The points come in that
    /// order whatever the timing: the broker is paused at each. Where an
    /// operation records what it used is an atomic, so no path holds it and
    /// the slot together (it used to be a lock, taken in either order).
    #[test]
    fn a_timeout_overlapping_a_replacement() {
        let cluster = FakeCluster::start(None);
        let inner = cluster.broker.inner.clone();
        let (_, commands, _) = cluster.ready();
        let candidate = inner.next_generation();
        expect_candidate(&inner, candidate);
        cluster.frozen.store(true, Ordering::SeqCst);

        let timing_out = pause_at(&inner, "timed out");
        let timed_out = {
            let (inner, call) =
                (inner.clone(), cluster.broker.session_call("DEL", &cluster.sids(true).next().unwrap()).into());
            finishes("the operation that times out", move || {
                let result = inner.run(vec![call], Mode::RETRY).map(drop);
                assert!(matches!(result, Err(Failure::Timeout(_))), "it timed out");
            })
        };
        meet(&timing_out);
        let (resume, replaced) = pause_opened(&inner, candidate, Ok((commands, String::new())));
        meet(&timing_out);
        let other = {
            let (inner, call) = (inner.clone(), cluster.broker.touch_call(&cluster.sids(false).next().unwrap()));
            finishes("an operation", move || {
                inner.run(vec![call], Mode::RETRY).map(drop).unwrap_or_else(|f| panic!("{f}"));
            })
        };
        resume();
        replaced();
        timed_out();
        other();

        let (generation, _, replacement) = cluster.ready();
        assert_eq!((candidate, None), (generation, replacement.running), "the candidate replaced it; no new one");
        assert_eq!(1, cluster.count(METRIC_TIMEOUTS));
        cluster.frozen.store(false, Ordering::SeqCst);
        let _ = cluster.broker.shutdown();
    }

    /// An operation times out while its task holds the slot (paused there
    /// past the timeout and its grace): the operation's timeout comes to the
    /// slot first and waits for it, then the task goes on. Both finish. It
    /// used to deadlock: the timeout held the lock where operations record
    /// what they used while it waited for the slot, and the task held the
    /// slot while it waited for that lock.
    #[test]
    fn an_operation_that_times_out_while_its_task_holds_the_slot() {
        use crate::redis::sentinel_tests::{Fake, Script, bulk};
        let node = Fake::scripted(Script {
            replies: vec![
                ("CLUSTER SLOTS", NOT_A_CLUSTER.to_owned()),
                ("INFO", bulk("redis_version:7.2.4\nrun_id:r1\nmaster_replid:m1\n")),
            ],
            ..Script::default()
        });
        let mut redis = RedisConfig::new();
        redis.url = format!("redis://{}", node.addr);
        let options = RedisBrokerConfig { timeout: 1, ..RedisBrokerConfig::new() };
        let broker = RedisBroker::new(None, None, &Config::new(), &redis, &options, None).unwrap();
        // Opened without starting the broker: no background operation of
        // its own waits for the slot on the shared Redis runtime meanwhile.
        let inner = broker.inner.clone();
        assert!(inner.open(Duration::from_secs(5)).is_ok(), "the connection opens");

        let holding = pause_at(&inner, "ready");
        let timing_out = pause_at(&inner, "timed out");
        let operation = {
            let (inner, call) = (inner.clone(), broker.touch_call("s"));
            finishes("the operation", move || {
                let result = inner.run(vec![call], Mode::RETRY).map(drop);
                assert!(matches!(result, Err(Failure::Timeout(_))), "it timed out");
            })
        };
        meet(&holding);
        meet(&timing_out);
        meet(&timing_out);
        // The operation's timeout waits for the slot.
        std::thread::sleep(Duration::from_millis(100));
        meet(&holding);
        operation();
        finishes("the task", move || drop(lock(&inner.slot)))();
        let _ = broker.shutdown();
    }

    /// After a timeout on one slot, operations on that slot alone fail at
    /// once for a second: they would wait the timeout too. Operations on
    /// other slots do not, also of the same master. An operation that names
    /// the slot among others is sent (its other calls, sent at once, run) and
    /// times out; such a timeout marks none of its slots, since any one could
    /// have held it up. After the second the next operation waits again; a
    /// candidate that replaces the connection ends it.
    #[test]
    fn operations_on_a_slot_that_just_timed_out_fail_at_once() {
        let cluster = FakeCluster::start(None);
        let inner = cluster.broker.inner.clone();
        cluster.no_candidate();
        cluster.frozen.store(true, Ordering::SeqCst);
        let mut stalled = cluster.sids(true);
        let (sid, other) = (stalled.next().unwrap(), stalled.next().unwrap());
        let healthy = cluster.sids(false).next().unwrap();
        let fails_at_once = |result: Result<(), String>| {
            let e = result.unwrap_err();
            assert!(e.ends_with(&format!("cause: {}", Failure::Stalled)), "{e}");
        };

        cluster.times_out(&sid);
        let started = Instant::now();
        fails_at_once(cluster.broker.delete_session(&sid).map_err(|e| e.message));
        assert!(started.elapsed() < Duration::from_millis(500), "{:?}", started.elapsed());
        let e = cluster.broker.touch_sessions(&[healthy.clone(), sid.clone()]).unwrap_err().first;
        assert!(e.message.ends_with("cause: operation timed out after 1s"), "{e}");
        let touch = format!("EVALSHA 0123456789abcdef0123456789abcdef01234567 1 {}", inner.keys.session(&healthy));
        assert_eq!(1, cluster.masters[0].count(&touch), "the batch's call on the healthy master ran");
        cluster.succeeds(&healthy);
        cluster.times_out(&other);

        let (both, alone) = (cluster.sids(false).nth(1).unwrap(), stalled.next().unwrap());
        assert!(cluster.broker.touch_sessions(&[both.clone(), alone.clone()]).is_err());
        cluster.succeeds(&both);
        cluster.times_out(&alone);

        std::thread::sleep(STALLED_FOR);
        cluster.times_out(&sid);
        let (_, commands, _) = cluster.ready();
        let candidate = inner.next_generation();
        expect_candidate(&inner, candidate);
        inner.opened(candidate, &Ok((commands, String::new())));
        cluster.frozen.store(false, Ordering::SeqCst);
        cluster.succeeds(&sid);
        let _ = cluster.broker.shutdown();
    }

    /// The wait between candidates doubles with each one tried, but once a
    /// timeout comes `MAX_REPLACEMENT_WAIT` after the next one was due, it
    /// starts again from 1 s; otherwise it goes on doubling.
    #[test]
    fn after_a_quiet_period_the_wait_between_candidates_starts_again_from_1s() {
        let cluster = FakeCluster::start(None);
        cluster.frozen.store(true, Ordering::SeqCst);
        for (quiet, sid, waits) in [(true, 0, REPLACEMENT_WAIT), (false, 1, REPLACEMENT_WAIT * 16)] {
            let due = MAX_REPLACEMENT_WAIT * u32::from(quiet) + Duration::from_secs(1);
            let next = Instant::now().checked_sub(due);
            let tried = 4;
            cluster.set_replacement(Replacement { tried, next, ..Replacement::default() });
            cluster.times_out(&cluster.sids(true).nth(sid).unwrap());
            assert!(cluster.ready().2.running.is_some(), "a candidate");
            let deadline = Instant::now() + Duration::from_secs(15);
            while cluster.ready().2.running.is_some() {
                assert!(Instant::now() < deadline, "the candidate is dropped within 15 s");
                std::thread::sleep(Duration::from_millis(2));
            }
            let replacement = cluster.ready().2;
            let wait = replacement.next.unwrap().saturating_duration_since(Instant::now());
            let expected_tried = if quiet { 1 } else { tried + 1 };
            assert_eq!(expected_tried, replacement.tried, "quiet={quiet}");
            assert!(wait <= waits && wait > waits / 4, "quiet={quiet}: {wait:?}");
        }
        cluster.frozen.store(false, Ordering::SeqCst);
        let _ = cluster.broker.shutdown();
    }

    /// A candidate checks a key of every slot that timed out on the
    /// connection, not only those of the operation that started it (the
    /// master answers checks, not writes; a write it holds leaves every later
    /// command on that connection waiting).
    #[test]
    fn a_candidate_checks_every_slot_that_timed_out() {
        let answer = Arc::new(connect::Signal::default());
        let cluster = FakeCluster::start(Some(("DEL", answer.clone())));
        cluster.no_candidate();
        let sids: Vec<String> = cluster.sids(true).take(3).collect();
        cluster.times_out(&sids[0]);
        cluster.times_out(&sids[1]);
        assert!(cluster.ready().2.running.is_none(), "no candidate yet");
        cluster.set_replacement(Replacement::default());
        cluster.times_out(&sids[2]);
        // The candidate may come from another operation on the master
        // timing out first: either way it checks the earlier slots.
        crate::node::session_cache_tests::eventually("the candidate checks the earlier slots", || {
            sids[..2].iter().all(|sid| cluster.checks(sid) == 1)
        });
        answer.set();
        let _ = cluster.broker.shutdown();
    }

    /// Waits on `barrier` with the broker; panics when the broker does not
    /// come there within 10 s.
    fn meet(barrier: &Arc<std::sync::Barrier>) {
        let barrier = barrier.clone();
        finishes("the broker at its pause point", move || {
            barrier.wait();
        })();
    }

    /// Starts a candidate on the cluster's current connection as a timeout
    /// of an operation on `sid` does, paused after its first check.
    fn start_candidate(cluster: &FakeCluster, sid: &str) -> Arc<std::sync::Barrier> {
        let inner = &cluster.broker.inner;
        cluster.set_replacement(Replacement::default());
        let checked = pause_at(inner, "checked");
        let op = Operation { calls: vec![cluster.broker.session_call("DEL", sid).into()], used: Used::default() };
        op.used.set(Use::Holding(cluster.ready().0));
        inner.timed_out(&op);
        meet(&checked);
        checked
    }

    /// Whether `sid`'s slot is kept as timed out on the current connection.
    fn kept(cluster: &FakeCluster, sid: &str) -> bool {
        let slot = ClusterSlot::for_key(cluster.broker.inner.keys.session(sid).as_bytes());
        match &*lock(&cluster.broker.inner.slot) {
            super::Slot::Ready(ready) => ready.timed_out.slots.iter().any(|t| t.slot == slot),
            _ => panic!("no open connection"),
        }
    }

    /// A slot times out for the first time while a candidate is checked (it
    /// is paused after its first check): the candidate checks that slot too
    /// in another round, and replaces the connection once it serves it (the
    /// master answers checks, not writes; the write it holds leaves later
    /// commands on that connection waiting). While that check waits (the
    /// master silenced), operations on the other master go on.
    #[test]
    fn a_slot_that_times_out_while_a_candidate_is_checked_is_checked_on_it_too() {
        let answer = Arc::new(connect::Signal::default());
        let cluster = FakeCluster::start(Some(("DEL", answer.clone())));
        let mut stalled = cluster.sids(true);
        let (a, b) = (stalled.next().unwrap(), stalled.next().unwrap());
        let (current, _, _) = cluster.ready();
        cluster.no_candidate();
        cluster.times_out(&a);

        let checked = start_candidate(&cluster, &a);
        let candidate = cluster.ready().2.running.expect("a candidate");
        cluster.times_out(&b);
        cluster.frozen.store(true, Ordering::SeqCst);
        meet(&checked);
        crate::node::session_cache_tests::eventually("the check of `b` is sent", || cluster.ready().2.rounds == 1);
        cluster.succeeds(&cluster.sids(false).next().unwrap());
        assert_eq!(Some(candidate), cluster.ready().2.running, "the check of `b` is still pending");
        cluster.frozen.store(false, Ordering::SeqCst);
        crate::node::session_cache_tests::eventually("the candidate replaces the connection", || {
            cluster.ready().0 != current
        });
        assert_eq!(candidate, cluster.ready().0, "that candidate replaced the connection");
        assert_eq!(1, cluster.checks(&b), "the candidate checked `b`");
        assert_eq!((1, 0), (cluster.ready().2.tried, cluster.ready().2.rounds));
        assert_eq!(1, cluster.count(METRIC_RECONNECTS));
        answer.set();
        let _ = cluster.broker.shutdown();
    }

    /// The wait before the next candidate doubles after one that counts as
    /// tried, and stays as long as the last after one that does not.
    #[test]
    fn the_wait_between_candidates_doubles_only_after_one_tried() {
        let mut replacement = Replacement::default();
        for (tried, secs) in [(true, 1), (true, 2), (false, 2), (false, 2), (true, 4), (true, 8)] {
            replacement.running = Some(1);
            let before = Instant::now();
            replacement = replacement.ended(tried);
            let wait = replacement.next.unwrap() - before;
            let expected = Duration::from_secs(secs);
            assert!(wait >= expected && wait < expected + Duration::from_millis(100), "{tried}: {wait:?}");
        }
        assert_eq!(4, replacement.tried);
    }

    /// Slots keep timing out for the first time while a candidate is
    /// checked: it checks them in up to `MAX_CHECK_ROUNDS` more rounds, and
    /// when more still come after the last, it is dropped, the connection
    /// stays, and the next candidate comes after the same wait as the last
    /// (it does not count as tried).
    #[test]
    fn a_candidate_dropped_after_its_last_round_keeps_the_wait() {
        let cluster = FakeCluster::start(None);
        let inner = cluster.broker.inner.clone();
        let (current, commands, _) = cluster.ready();
        cluster.set_replacement(Replacement { tried: 2, ..Replacement::default() });
        let candidate = inner.next_generation();
        expect_candidate(&inner, candidate);
        let opened: Opened = Ok((commands, String::new()));
        let mut stalled = cluster.sids(true);
        for round in 1..=MAX_CHECK_ROUNDS + 1 {
            let sid = stalled.next().unwrap();
            let op = Operation { calls: vec![cluster.broker.session_call("DEL", &sid).into()], used: Used::default() };
            op.used.set(Use::Holding(current));
            inner.timed_out(&op);
            let before = Instant::now();
            let more = inner.opened(candidate, &opened);
            let (generation, _, replacement) = cluster.ready();
            assert_eq!(current, generation, "round {round}: the connection stays");
            if round <= MAX_CHECK_ROUNDS {
                assert_eq!(vec![inner.keys.session(&sid)], more, "round {round}");
                assert_eq!((Some(candidate), round), (replacement.running, replacement.rounds));
            } else {
                assert!(more.is_empty(), "{more:?}");
                assert_eq!((None, 0, 2), (replacement.running, replacement.rounds, replacement.tried));
                let wait = replacement.next.unwrap() - before;
                assert!(wait >= REPLACEMENT_WAIT * 2 && wait < REPLACEMENT_WAIT * 2 + REPORT_GRACE, "{wait:?}");
            }
        }
        assert_eq!(0, cluster.count(METRIC_RECONNECTS));
        let _ = cluster.broker.shutdown();
    }

    /// A slot of the silent master times out for the first time while a
    /// candidate is checked (it is paused after its check of a slot of the
    /// other master): the candidate does not answer the check of that slot,
    /// so it does not replace the connection, the wait doubles as after any
    /// failed check, and the slot stays for the next candidate.
    #[test]
    fn a_candidate_that_does_not_serve_a_slot_timed_out_while_it_was_checked_is_dropped() {
        let cluster = FakeCluster::start(None);
        let (a, b) = (cluster.sids(false).next().unwrap(), cluster.sids(true).next().unwrap());
        let (current, _, _) = cluster.ready();
        let checked = start_candidate(&cluster, &a);
        cluster.frozen.store(true, Ordering::SeqCst);
        cluster.times_out(&b);
        meet(&checked);
        crate::node::session_cache_tests::eventually("the candidate is dropped", || {
            cluster.ready().2.running.is_none()
        });

        let (generation, _, replacement) = cluster.ready();
        assert_eq!((current, 1), (generation, replacement.tried), "the connection stays");
        assert_eq!(0, cluster.count(METRIC_RECONNECTS));
        assert!(kept(&cluster, &b), "`b` stays for the next candidate");
        cluster.frozen.store(false, Ordering::SeqCst);
        let _ = cluster.broker.shutdown();
    }

    /// Operations on new slots of the silent master time out all along,
    /// spread over each second, also while a candidate is checked. While its
    /// check waits on the master (held), an operation on the other master
    /// succeeds: no check holds the slot. Once the master answers checks,
    /// the candidate checks the slots that timed out meanwhile and replaces
    /// the connection. Dropping the candidate for those slots used to keep
    /// every candidate out.
    #[test]
    fn concurrent_timeouts_on_new_slots_do_not_keep_a_candidate_out() {
        const THREADS: usize = 8;
        let (writes, checks) = (Arc::new(connect::Signal::default()), Arc::new(connect::Signal::default()));
        let cluster = FakeCluster::holding(vec![("DEL", writes.clone()), ("EXISTS", checks.clone())]);
        let sids: Vec<String> = cluster.sids(true).take(THREADS * 12).collect();
        let healthy = cluster.sids(false).next().unwrap();
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            for (i, chunk) in sids.chunks(12).enumerate() {
                let (cluster, stop) = (&cluster, &stop);
                s.spawn(move || {
                    std::thread::sleep(Duration::from_millis((1000 * i / THREADS) as u64));
                    for sid in chunk.iter().take_while(|_| !stop.load(Ordering::SeqCst)) {
                        let _ = cluster.broker.delete_session(sid);
                    }
                });
            }
            struct Stop<'a>(&'a AtomicBool);
            impl Drop for Stop<'_> {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _stop = Stop(&stop);

            // The candidate under way, once slots timed out since it started.
            let unchecked = || match &*lock(&cluster.broker.inner.slot) {
                super::Slot::Ready(ready) if ready.timed_out.slots.iter().any(|t| !t.checked) => {
                    ready.replacement.running
                }
                _ => None,
            };
            let mut pending = None;
            crate::node::session_cache_tests::eventually(
                "a candidate waits on its check, and new slots time out",
                || {
                    pending = unchecked().filter(|_| cluster.masters[1].count("EXISTS") > 0);
                    pending.is_some()
                },
            );
            cluster.succeeds(&healthy);
            assert_eq!(pending, cluster.ready().2.running, "the check is still pending");
            checks.set();
            crate::node::session_cache_tests::eventually("the candidate replaces the connection", || {
                cluster.count(METRIC_RECONNECTS) > 0
            });
            assert_eq!(pending, Some(cluster.ready().0), "that candidate replaced the connection");
        });
        writes.set();
        let _ = cluster.broker.shutdown();
    }

    /// A shutdown while a candidate replaces the connection (the slot held) leaves no
    /// connection, and so does a candidate's outcome after the shutdown.
    #[test]
    fn a_shutdown_overlapping_a_replacement() {
        for late in [false, true] {
            let cluster = FakeCluster::start(None);
            let inner = cluster.broker.inner.clone();
            let (_, commands, _) = cluster.ready();
            let candidate = inner.next_generation();
            expect_candidate(&inner, candidate);
            let opened: Opened = Ok((commands, String::new()));
            let broker = Arc::new(cluster.broker);
            if late {
                broker.shutdown().unwrap();
                inner.opened(candidate, &opened);
            } else {
                let (resume, replaced) = pause_opened(&inner, candidate, opened);
                let shutdown = {
                    let broker = broker.clone();
                    finishes("the shutdown", move || broker.shutdown().unwrap())
                };
                resume();
                replaced();
                shutdown();
            }
            assert!(matches!(&*lock(&inner.slot), super::Slot::Idle), "late={late}");
            assert_eq!("Redis broker is shut down", broker.delete_session("s").unwrap_err().message);
        }
    }

    /// A connection attempt goes on when the operations waiting for it time
    /// out (the node's reply to `CLUSTER SLOTS`, the check for a cluster
    /// node that opening a single-node connection makes within the connect
    /// timeout, waits for `answer`). Concurrent operations
    /// share it; after their timeout, operations fail at once while it goes
    /// on, and once it opens the next operation uses it. A timeout used to
    /// end the attempt, so every attempt on a slow node was cut short.
    #[test]
    fn a_connection_attempt_outlives_the_operations_that_timed_out_waiting_for_it() {
        use crate::redis::sentinel_tests::{Fake, Script, bulk};
        let answer = Arc::new(connect::Signal::default());
        let node = Fake::scripted(Script {
            replies: vec![
                ("CLUSTER SLOTS", NOT_A_CLUSTER.to_owned()),
                ("INFO", bulk("redis_version:7.2.4\nrun_id:r1\nmaster_replid:m1\n")),
            ],
            held: vec![("CLUSTER SLOTS", answer.clone())],
            ..Script::default()
        });
        let mut redis = RedisConfig::new();
        redis.url = format!("redis://{}", node.addr);
        let options = RedisBrokerConfig { timeout: 1, ..RedisBrokerConfig::new() };
        let broker = RedisBroker::new(None, None, &Config::new(), &redis, &options, None).unwrap();

        std::thread::scope(|s| {
            for i in 0..8 {
                let broker = &broker;
                s.spawn(move || {
                    let e = broker.delete_session(&format!("s{i}")).unwrap_err();
                    assert!(e.message.ends_with("cause: operation timed out after 1s"), "{e}");
                });
            }
        });
        let started = Instant::now();
        let e = broker.delete_session("s").unwrap_err();
        assert!(started.elapsed() < Duration::from_millis(500), "{:?}", started.elapsed());
        assert!(e.message.ends_with(&format!("cause: {}", Failure::Unavailable)), "{e}");

        answer.set();
        crate::node::session_cache_tests::eventually("the attempt opens the connection", || {
            broker.delete_session("s").is_ok()
        });
        assert_eq!(1, node.connections(), "one connection, opened by the attempt the operations shared");
        assert_eq!(1, node.count("CLUSTER SLOTS"), "one attempt");
        let _ = broker.shutdown();
    }

    /// Reading the instance of a single node, the last step of opening a
    /// connection to it, has the operation timeout: an attempt on a node
    /// that never answers `INFO` fails then, and after the back-off the next
    /// operation starts another. It used to wait for every connect timeout
    /// the start allows (21 s here).
    #[test]
    fn a_node_that_does_not_answer_info_fails_the_attempt_after_the_operation_timeout() {
        use crate::redis::sentinel_tests::{Fake, Script};
        let never = Arc::new(connect::Signal::default());
        let node = Fake::scripted(Script {
            replies: vec![("CLUSTER SLOTS", NOT_A_CLUSTER.to_owned())],
            held: vec![("INFO", never)],
            ..Script::default()
        });
        let mut redis = RedisConfig::new();
        redis.url = format!("redis://{}", node.addr);
        let options = RedisBrokerConfig { timeout: 1, ..RedisBrokerConfig::new() };
        let broker = RedisBroker::new(None, None, &Config::new(), &redis, &options, None).unwrap();

        // The operation and the instance read end together: either reports.
        assert!(broker.delete_session("s").is_err());
        crate::node::session_cache_tests::eventually("a second attempt", || {
            let _ = broker.delete_session("s");
            node.connections() == 2
        });
        let _ = broker.shutdown();
    }

    #[test]
    fn metrics_are_registered() {
        let m = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        broker(&RedisBrokerConfig::new(), Some(m.clone())).unwrap();
        for counter in [METRIC_ERRORS, METRIC_TIMEOUTS, METRIC_RECONNECTS, METRIC_EPOCH_ROTATIONS] {
            assert_eq!(Some(0), m.counter(counter).map(|c| c.value()), "{counter}");
        }
        assert_eq!(Some(0), m.gauge(METRIC_OPERATION_MS).map(|g| g.value()));
        assert!(m.prometheus().contains("anycable_go_redis_broker_errors_total 0"), "{}", m.prometheus());
    }

    /// The scripts only touch the keys they are given (so Redis Cluster can
    /// route them, one slot each): every call but `TIME`, `INFO` and
    /// `PUBLISH` (a channel, which has no slot in a script) names a
    /// `KEYS[n]`, and the commands they use are in [`ACL_COMMANDS`].
    #[test]
    fn scripts_touch_only_their_keys_with_the_documented_commands() {
        for lua in Lua::CORE.iter().chain(&Lua::PUSHER) {
            let calls: Vec<&str> = lua.body().split("redis.call(").skip(1).collect();
            assert!(!calls.is_empty(), "{lua:?}");
            for call in calls {
                let args = call.split(')').next().unwrap_or("");
                let command = args.split(',').next().unwrap_or("").trim_matches(['\'', ' ']).to_lowercase();
                let rule = match command.as_str() {
                    "xinfo" => "+xinfo|stream".to_owned(),
                    // `INFO` gets its section from a variable.
                    "" | "section" => "+info".to_owned(),
                    other => format!("+{other}"),
                };
                assert!(ACL_COMMANDS.split(' ').any(|r| r == rule), "{lua:?} uses {rule}, not in ACL_COMMANDS");
                assert!(
                    matches!(rule.as_str(), "+time" | "+info" | "+publish") || args.contains("KEYS["),
                    "{lua:?} calls {command} on a key it wasn't given: {call}"
                );
            }
        }
    }

    /// Redis 6.2 with `lua-replicate-commands no` refuses a write after a
    /// command it flags `random`, unless the script replicates its commands
    /// from the start. [`READ_LUA`] writes nothing.
    #[test]
    fn scripts_that_write_after_a_nondeterministic_command_replicate_their_commands() {
        /// The commands of [`ACL_COMMANDS`] that Redis 6.2 flags `random`.
        const RANDOM: [&str; 5] = ["HGETALL", "INFO", "TIME", "XADD", "XINFO"];
        for lua in Lua::CORE.iter().chain(&Lua::PUSHER).filter(|lua| **lua != Lua::Read) {
            let body = lua.body();
            let random = RANDOM.iter().any(|command| body.contains(&format!("redis.call('{command}'")));
            let start = body.split("redis.call(").next().unwrap_or("");
            assert!(!random || start.contains("redis.replicate_commands()"), "{lua:?}");
        }
    }

    /// The script publishes the head and `,"offset":N,"epoch":"E"}`: that is
    /// the Go JSON encoding of the stored message, metadata included.
    #[test]
    fn deviation_d144_the_published_message_is_the_go_encoding() {
        let meta = cabby_core::common::StreamMessageMetadata {
            exclude_socket: "42".into(),
            broadcast_type: "whisper".into(),
            transient: false,
            presence_seq: 0,
            ..Default::default()
        };
        for meta in [None, Some(meta)] {
            let msg = StreamMessage { stream: "s<1>".into(), data: "{\"a\":\"&\"}".into(), meta, ..Default::default() };
            let mut published = json_head(&msg);
            published.extend_from_slice(br#","offset":12,"epoch":"Ab_-9z"}"#);
            let stored = StreamMessage { offset: 12, epoch: "Ab_-9z".into(), ..msg };
            assert_eq!(
                String::from_utf8(cabby_core::gojson::to_vec(&stored)).unwrap(),
                String::from_utf8(published).unwrap()
            );
        }
    }

    fn server_error(resp: &str) -> redis::RedisError {
        match redis::parse_redis_value(resp.as_bytes()).unwrap() {
            Value::ServerError(e) => e.into(),
            other => panic!("not an error: {other:?}"),
        }
    }

    /// A node that can't take writes now (a demoted master, a replica still
    /// loading or cut off from its master) ran nothing: the broker connects
    /// again and retries, even a broadcast.
    #[test]
    fn unavailable_nodes_are_connection_errors_that_ran_nothing() {
        for resp in [
            "-READONLY You can't write against a read only replica. script: b8a6, on @user_script:27.\r\n",
            "-LOADING Redis is loading the dataset in memory\r\n",
            "-MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.\r\n",
        ] {
            let e = server_error(resp);
            assert!(is_connection_error(&e), "{e}");
            assert!(ran_nothing(&e), "{e}");
        }
        let wrapped = "-ERR Error running script (call to f_73f5): @user_script:1: @user_script: 1: -READONLY You can't write against a read only replica.\r\n";
        let e = server_error(wrapped);
        assert!(is_connection_error(&e) && ran_nothing(&e), "Redis 6.2 wraps the error: {e}");
        let e = server_error("-ERR Error running script\r\n");
        assert!(!is_connection_error(&e) && !ran_nothing(&e), "{e}");
        let io = redis::RedisError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert!(is_connection_error(&io) && !ran_nothing(&io));
    }

    #[test]
    fn keys_share_the_prefix_and_a_hash_tag_per_stream() {
        let keys = Keys::new("__cabby__");
        assert_eq!("__cabby__:sess:abc", keys.session("abc"));
        assert_eq!("__cabby__:{s:chat/1}:meta", keys.meta("chat/1"));
        assert_eq!("__cabby__:{s:chat/1}:hist", keys.hist("chat/1"));
    }

    /// A publishing broker's user needs every channel, or with a channel
    /// prefix the channels under it.
    #[test]
    fn the_acl_channels_follow_the_channel_prefix() {
        assert_eq!("&*", acl_channels(""));
        assert_eq!("&staging:*", acl_channels("staging"));
    }

    /// A stream's keys land in one Redis Cluster slot whatever its name, so
    /// the scripts never touch two slots; different streams spread out.
    #[test]
    fn a_streams_keys_share_one_cluster_slot() {
        let keys = Keys::new("app");
        for stream in ["", "a", "a}b", "{x}", "a{b}c", "}", "{", "{}", "chat:1:{room}", "ünïcode"] {
            assert_eq!(
                Slot::for_key(keys.meta(stream)),
                Slot::for_key(keys.hist(stream)),
                "meta and hist of {stream:?} in different slots"
            );
            // Any other key of the stream would share it too: the tag lies in
            // the part the keys have in common, and is never empty.
            assert_eq!(Slot::for_key(keys.meta(stream)), Slot::for_key(format!("{}:other", keys.meta(stream))));
        }
        let slots: std::collections::HashSet<_> = (0..64).map(|i| Slot::for_key(keys.meta(&format!("s{i}")))).collect();
        assert!(slots.len() > 1, "streams are spread over slots");
    }

    #[test]
    fn a_prefix_with_braces_or_an_empty_prefix_is_rejected() {
        let mut c = RedisBrokerConfig::new();
        assert_eq!(Ok(()), c.validate());
        for bad in ["", "a{b", "a}b", "{app}"] {
            c.key_prefix = bad.into();
            assert!(c.validate().is_err(), "{bad:?}");
        }
        c.key_prefix = "app:prod".into();
        assert_eq!(Ok(()), c.validate());
        c.timeout = 0;
        assert_eq!("--redis_broker_timeout must be at least 1 second", c.validate().unwrap_err().message);
        c.key_prefix = String::new();
        c.timeout = 5;
        assert_eq!(
            "--redis_broker_key_prefix must not be empty or contain '{' or '}'",
            c.validate().unwrap_err().message
        );
    }

    #[test]
    fn config_toml_round_trip() {
        let c = RedisBrokerConfig::new();
        assert_eq!(
            "# Prefix of the keys the Redis broker writes (--broker=redis)\nkey_prefix = \"__cabby__\"\n\
             # Timeout of one Redis broker operation (seconds)\ntimeout = 5\n\n",
            c.to_toml()
        );
        let custom = RedisBrokerConfig { key_prefix: "app:\"x\"".into(), timeout: 9 };
        let mut back = RedisBrokerConfig::new();
        let unknown = toml_config::decode(&mut back, &custom.to_toml()).unwrap();
        assert!(unknown.is_empty(), "{unknown:?}");
        assert_eq!(custom, back);
    }

    /// What the read script returns for `visible` (the window, oldest first)
    /// when asked for the entries after `after`.
    fn read_reply(epoch: &str, visible: &[Item], after: u64) -> Snapshot {
        Snapshot {
            exists: true,
            epoch: epoch.to_owned(),
            low: visible.first().map_or(0, |e| e.offset),
            latest: visible.last().map_or(0, |e| e.offset),
            entries: visible.iter().filter(|e| e.offset > after).cloned().collect(),
            stale: false,
        }
    }

    /// `Snapshot::after` answers exactly as the memory broker's `history_from`
    /// for every offset, including trimmed and future ones (same errors).
    #[test]
    fn history_from_errors_match_the_memory_broker() {
        for limit in [1usize, 2, 3, 10] {
            let mut config = Config::new();
            config.history_limit = limit;
            let memory = Memory::new(None, None, &config, Arc::new(SystemClock));
            let mut all = Vec::new();
            for (i, data) in ["a", "b", "c", "d", "e"].iter().enumerate() {
                memory.add("s", data);
                all.push(entry(i as u64 + 1, 0, data));
            }
            let visible = &all[all.len().saturating_sub(limit)..];
            for offset in 0..8 {
                let expected = memory
                    .history_from("s", &memory.epoch(), offset)
                    .map(|h| h.into_iter().map(|m| (m.offset, m.data)).collect::<Vec<_>>());
                let actual = read_reply("e1", visible, offset)
                    .after("e1", offset)
                    .map(|h| h.into_iter().map(|e| (e.offset, e.data)).collect::<Vec<_>>());
                assert_eq!(expected, actual, "limit {limit}, offset {offset}");
            }
        }
        assert_eq!("stream is empty", read_reply("e1", &[], 0).after("e1", 0).unwrap_err().message);
        assert_eq!("stream not found", Snapshot::default().after("e1", 0).unwrap_err().message);
        assert_eq!(
            "unknown epoch: e0, current: e1",
            read_reply("e1", &[entry(1, 0, "a")], 0).after("e0", 0).unwrap_err().message
        );
        let stale = Snapshot { stale: true, ..read_reply("e1", &[entry(1, 0, "a")], 0) };
        assert_eq!(
            "unknown epoch: e1, current: e1 (the Redis instance changed)",
            stale.after("e1", 1).unwrap_err().message,
            "no position is known on a stale stream"
        );
    }

    #[test]
    fn parses_script_replies() {
        let added = Value::Array(vec![Value::Int(42), bulk("abc123"), Value::Int(2)]);
        assert_eq!((42, "abc123".to_owned(), EpochChange::Rotated), parse_added(&added).unwrap());
        let added = Value::Array(vec![Value::Int(1), bulk("abc123"), Value::Int(1)]);
        assert_eq!(EpochChange::NewStream, parse_added(&added).unwrap().2);
        assert!(parse_added(&Value::Array(vec![Value::Int(1), bulk("e"), Value::Int(7)])).is_err());
        assert!(parse_added(&Value::Nil).is_err());

        let reply = Value::Array(vec![
            Value::Int(1),
            bulk("e1"),
            Value::Int(5),
            Value::Int(7),
            Value::Array(vec![
                Value::Array(vec![Value::Int(7), Value::Int(1699999999), bulk("{\"x\":1}"), bulk("e1")]),
                Value::Array(vec![Value::Int(6), Value::Int(1699999998), bulk("b"), bulk("e1")]),
            ]),
            Value::Int(0),
        ]);
        assert_eq!(
            Snapshot {
                exists: true,
                epoch: "e1".into(),
                low: 5,
                latest: 7,
                entries: vec![entry(6, 1699999998, "b"), entry(7, 1699999999, "{\"x\":1}")],
                stale: false,
            },
            parse_snapshot(&reply).unwrap()
        );
        let empty = || Value::Array(vec![]);
        let missing = Value::Array(vec![Value::Int(0), bulk(""), Value::Int(0), Value::Int(0), empty(), Value::Int(0)]);
        assert_eq!(Snapshot::default(), parse_snapshot(&missing).unwrap());
        let stale = Value::Array(vec![Value::Int(1), bulk("e1"), Value::Int(0), Value::Int(0), empty(), Value::Int(1)]);
        assert!(parse_snapshot(&stale).unwrap().stale);
        let bad =
            Value::Array(vec![Value::Int(1), bulk("e"), Value::Int(0), Value::Int(0), Value::Int(3), Value::Int(0)]);
        assert!(parse_snapshot(&bad).is_err());
    }

    #[test]
    fn instances_come_from_info() {
        let info = "# Server\r\nredis_version:7.4.12\r\nrun_id:6dd4\r\n# Replication\r\nrole:master\r\nmaster_replid:7fd9\r\nmaster_replid2:0000\r\n";
        assert_eq!(("6dd4:7fd9".to_owned(), true), parse_instance(info));
        assert_eq!((":7fd9".to_owned(), false), parse_instance("master_replid:7fd9\r\n"), "no run_id");
        assert_eq!((":".to_owned(), false), parse_instance(""));
    }

    #[test]
    fn broadcast_tokens_are_random_hex() {
        let (a, b) = (token(), token());
        assert_eq!(32, a.len());
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()), "{a}");
        assert_ne!(a, b);
    }
}
