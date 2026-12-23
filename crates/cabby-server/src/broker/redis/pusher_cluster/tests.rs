//! D-250 on a real Redis, `CABBY_TEST_REDIS_URL`, the oldest version that
//! Cabby works with, `CABBY_TEST_REDIS62_URL`, and a real Redis Cluster,
//! `CABBY_TEST_REDIS_CLUSTER_URL`. A test is skipped without any.

use cabby_core::broker::{Broker as _, Config};

use super::*;
use crate::broker::{RedisBroker, RedisBrokerConfig};
use crate::pusher::cluster::tests::{self as scenarios, Backend, TIMING};
use crate::redis::RedisConfig;

impl RedisBroker {
    /// Ends the broker's threads as a crash of the node would: nothing is
    /// taken back.
    pub(crate) fn stop_without_a_word(&self) {
        self.presence.stop();
        self.pusher.get().expect("a cluster").stop();
    }
}

pub(in crate::broker::redis) struct Server {
    pub(in crate::broker::redis) broker: RedisBroker,
}

impl Server {
    fn run(&self, calls: impl IntoIterator<Item = super::super::Keyed>) -> Vec<Value> {
        let calls: Vec<_> = calls.into_iter().map(Call::from).collect();
        if calls.is_empty() {
            return Vec::new();
        }
        self.broker.inner.op(|| "a test".into(), calls, Mode::RETRY, |v| Ok(v.to_vec())).unwrap()
    }

    fn one(&self, call: super::super::Keyed) -> Value {
        self.run([call]).remove(0)
    }

    fn keys(&self) -> &Keys {
        &self.broker.inner.keys
    }

    fn redis_store(&self) -> RedisStore {
        RedisStore::new(self.broker.inner.clone(), TIMING)
    }

    fn epoch(&self) -> Option<String> {
        let head = text(&self.one(Call::keyed("GET", self.keys().pusher_head())))?;
        Some(head.split_once(':').expect("an epoch").0.to_owned())
    }

    /// Every key of the current epoch, and `head`.
    fn epoch_keys(&self) -> Vec<String> {
        let Some(epoch) = self.epoch() else { return Vec::new() };
        let nodes = self.keys().pusher(&epoch, &["nodes"]).remove(1);
        let nodes = self.one(Call::keyed("ZRANGE", nodes).arg("0").arg("-1"));
        let nodes: Vec<_> = items(&nodes).unwrap().iter().map(|node| text(node).unwrap()).collect();
        let mut keys = self.keys().pusher(&epoch, &["nodes", "counts", "index", "log", "lag"]);
        keys.extend(nodes.iter().flat_map(|node| self.keys().pusher_node(&epoch, node, None).split_off(6)));
        keys
    }
}

fn delete(keys: &[String]) -> impl Iterator<Item = super::super::Keyed> {
    keys.iter().map(|key| Call::keyed("DEL", key.clone()))
}

impl Backend for Server {
    fn store(&self, _: &str) -> Arc<dyn Store> {
        Arc::new(self.redis_store())
    }

    fn lose_data(&self) {
        self.run(delete(&self.epoch_keys()));
    }

    fn save(&self) -> Box<dyn Fn() + '_> {
        let keys = self.epoch_keys();
        let saved = self.run(keys.iter().map(|key| Call::keyed("DUMP", key.clone())));
        Box::new(move || {
            self.lose_data();
            let saved = keys.iter().zip(&saved).filter_map(|(key, value)| Some((key, bytes(value)?)));
            self.run(saved.map(|(key, value)| Call::keyed("RESTORE", key.clone()).arg("60000").arg(value)));
        })
    }
}

/// Runs `test` on every server the environment names, with keys of its own.
pub(in crate::broker::redis) fn on_redis(test: impl Fn(&Server)) {
    for var in ["CABBY_TEST_REDIS_URL", "CABBY_TEST_REDIS62_URL", "CABBY_TEST_REDIS_CLUSTER_URL"] {
        let Some(url) = std::env::var(var).ok().filter(|url| !url.is_empty()) else { continue };
        let mut redis = RedisConfig::new();
        redis.url = url;
        let options = RedisBrokerConfig {
            key_prefix: format!("cabby_test_{}", super::super::token()),
            ..RedisBrokerConfig::new()
        };
        let broker = RedisBroker::new(None, None, &Config::new(), &redis, &options, None).unwrap();
        broker.start().unwrap();
        let server = Server { broker };
        test(&server);
        server.lose_data();
        server.broker.shutdown().unwrap();
    }
}

#[test]
fn deviation_d250_redis_two_nodes_share_occupancy() {
    on_redis(|server| scenarios::two_nodes_share_occupancy(server));
}

#[test]
fn deviation_d250_redis_a_stopped_node_expires_once() {
    on_redis(|server| scenarios::a_stopped_node_expires_once(server));
}

#[test]
fn deviation_d250_redis_lost_data_is_restored() {
    on_redis(|server| scenarios::lost_data_is_restored(server));
}

#[test]
fn deviation_d250_redis_applies_each_call_once() {
    on_redis(|server| scenarios::a_store_applies_each_call_once(server));
}

#[test]
fn deviation_d250_redis_a_partly_swept_node_starts_over() {
    on_redis(|server| scenarios::a_partly_swept_node_starts_over(server));
}

#[test]
fn deviation_d250_redis_a_sweep_notices_older_data() {
    on_redis(|server| scenarios::a_sweep_notices_older_data(server));
}

#[test]
fn deviation_d250_redis_a_new_epoch_waits_for_every_node() {
    on_redis(|server| scenarios::a_new_epoch_waits_for_every_node(server));
}

#[test]
fn deviation_d250_redis_kept_changes_are_reported_in_order() {
    on_redis(|server| scenarios::kept_changes_are_reported_in_order(server));
}

#[test]
fn deviation_d250_redis_counts_survive_repeated_losses() {
    on_redis(|server| scenarios::counts_survive_repeated_losses(server));
}

#[test]
fn deviation_d250_redis_a_starting_node_can_report() {
    on_redis(|server| scenarios::a_starting_node_can_report(server));
}

fn batch(epoch: &str, call: u64, updates: &[(&str, usize)]) -> Batch {
    let from = Caller { epoch: epoch.into(), node: "a".into(), call, last: call - 1 };
    let updates = updates.iter().map(|&(channel, count)| (channel.into(), count)).collect();
    Batch { from, restore: false, beat: false, updates }
}

/// One change that is kept back, number 7, with `lag`.
fn kept_back(key: &dyn Fn(&str) -> String, lag: &[(&str, &str)]) -> Vec<super::super::Keyed> {
    let lag = lag.iter().fold(Call::keyed("HSET", key("lag")), |call, (field, value)| call.arg(*field).arg(*value));
    vec![Call::keyed("ZADD", key("log")).arg("7").arg("7:1:other"), lag]
}

type Damage = fn(&dyn Fn(&str) -> String) -> Vec<super::super::Keyed>;

/// What does not add up in the changes kept back. In the last four, there is
/// one, and all is good but its number: none, no number, one that Redis does
/// not count on from, or too low a one.
const BAD_LAG: [(&str, Damage); 5] = [
    ("numbers without a log", |key| vec![Call::keyed("HSET", key("lag")).arg("room").arg("1")]),
    ("no latest number", |key| kept_back(key, &[("other", "1")])),
    ("a word for a number", |key| kept_back(key, &[("other", "1"), ("", "many")])),
    ("an exponent", |key| kept_back(key, &[("other", "1"), ("", "1e3")])),
    ("a former number", |key| kept_back(key, &[("other", "1"), ("", "6")])),
];

/// A key that is gone, of another type, or with a value that is no count, or
/// too low a one, ends the epoch before anything else is changed.
#[test]
fn deviation_d250_redis_data_that_does_not_add_up_ends_the_epoch() {
    let damages: [(&str, Damage); 9] = [
        ("counts gone", |key| delete(&[key("counts")]).collect()),
        ("index gone", |key| delete(&[key("index")]).collect()),
        ("node gone", |key| delete(&[key("n:a")]).collect()),
        ("call gone", |key| delete(&[key("r:a")]).collect()),
        ("no number", |key| vec![Call::keyed("HSET", key("counts")).arg("room").arg("many")]),
        ("a fraction", |key| vec![Call::keyed("HSET", key("counts")).arg("room").arg("2.5")]),
        ("too low", |key| vec![Call::keyed("HSET", key("counts")).arg("room").arg("1")]),
        ("no entry", |key| {
            vec![Call::keyed("ZADD", key("log")).arg("1").arg("what"), Call::keyed("HSET", key("lag")).arg("").arg("1")]
        }),
        ("another type", |key| delete(&[key("n:a")]).chain([Call::keyed("SET", key("n:a")).arg("x")]).collect()),
    ];
    // Also when the third call is a sweep that finds nothing to take back.
    let synced = damages.iter().chain(&BAD_LAG).map(|damage| (damage, false));
    let calls: Vec<_> = synced.chain(BAD_LAG.iter().map(|damage| (damage, true))).collect();
    on_redis(|server| {
        for &(&(what, damage), sweeps) in &calls {
            let store = server.redis_store();
            let epoch = store.register(what.replace(' ', "-").as_str()).unwrap();
            store.sync(&batch(&epoch, 1, &[("room", 2)])).unwrap();
            std::thread::sleep(TIMING.hold);
            store.sync(&batch(&epoch, 2, &[])).unwrap();
            let keys = server.epoch_keys();
            server.run(damage(&|name| server.keys().pusher(&epoch, &[name]).remove(1)));
            let dump = || server.run(keys[1..].iter().map(|key| Call::keyed("DUMP", key.clone())));
            let before = dump();
            let third = batch(&epoch, 3, &[("room", 0), ("new", 1)]);
            let lost = if sweeps {
                store.sweep(&Sweep { from: third.from, dead: Some("gone".into()) }).unwrap() == Answer::Lost
            } else {
                store.sync(&third).unwrap() == Answer::Lost
            };
            assert!(lost, "{what}, a sweep: {sweeps}");
            assert_eq!((before, None), (dump(), server.epoch()), "{what}, a sweep: {sweeps}");
            server.run(delete(&keys));
        }

        // An answer that can't be read again, or is none that a script gave.
        let bad = [
            "{",
            "{}",
            "[]",
            "3",
            r#"["done"]"#,
            r#"["lost",{},-1,{}]"#,
            r#"["done","+room",-1,{}]"#,
            r#"["done",["room"],-1,{}]"#,
            r#"["done",["+"],-1,{}]"#,
            r#"["done",{"x":"+room"},-1,{}]"#,
            r#"["done",{},"soon",{}]"#,
            r#"["done",{},"-1",{}]"#,
            r#"["done",{},0.5,{}]"#,
            r#"["done",{},-1,[1]]"#,
            r#"["done",{},-1,[""]]"#,
        ];
        let good_sweep = r#"["done",{},-1,0]"#;
        for (n, answer) in bad.into_iter().chain([good_sweep]).enumerate() {
            let store = server.redis_store();
            let epoch = store.register(&format!("answer-{n}")).unwrap();
            let sync = batch(&epoch, 1, &[("room", 1)]);
            let first = store.sync(&sync).unwrap();
            assert_eq!(first, store.sync(&sync).unwrap());
            let keys = server.epoch_keys();
            server.run([Call::keyed("SET", keys[7].clone()).arg(format!("1\n{answer}"))]);
            assert_eq!((Answer::Lost, None), (store.sync(&sync).unwrap(), server.epoch()), "{answer}");
            server.run(delete(&keys));
        }
        // The same for a sweep.
        for answer in ["{}", r#"["done",{},-1,{}]"#, r#"["done",{},-1,2]"#] {
            let store = server.redis_store();
            let epoch = store.register("a-sweep").unwrap();
            store.sync(&batch(&epoch, 1, &[])).unwrap();
            let sweep = Sweep { from: batch(&epoch, 2, &[]).from, dead: Some("b".into()) };
            let first = store.sweep(&sweep).unwrap();
            assert_eq!(first, store.sweep(&sweep).unwrap());
            let keys = server.epoch_keys();
            server.run([Call::keyed("SET", keys[7].clone()).arg(format!("2\n{answer}"))]);
            assert_eq!((Answer::Lost, None), (store.sweep(&sweep).unwrap(), server.epoch()), "{answer}");
            server.run(delete(&keys));
        }
    });
}

/// While full batches keep the log of the changes kept back from emptying,
/// Redis forgets the sums of the channels that have none in it any more.
#[test]
fn deviation_d250_redis_the_sums_of_changes_kept_back_go_with_them() {
    on_redis(|server| {
        let store = server.redis_store();
        let epoch = store.register("sums").unwrap();
        let keys = server.keys().pusher(&epoch, &["log", "lag"]);
        let mut changes = 0;
        for call in 1..=12 {
            let names: Vec<_> = (0..BATCH_LIMIT / 2).map(|i| format!("{call}-{i}")).collect();
            let updates: Vec<_> = names.iter().flat_map(|name| [(name.as_str(), 1), (name.as_str(), 0)]).collect();
            // Two batches are kept back; from then on, each call takes as many
            // changes out of the log as it adds.
            if call == 3 {
                std::thread::sleep(TIMING.hold);
            }
            let Answer::Done(synced) = store.sync(&batch(&epoch, call, &updates)).unwrap() else { panic!("not done") };
            changes += synced.changes.len();
            let sizes = [Call::keyed("ZCARD", keys[1].clone()), Call::keyed("HLEN", keys[2].clone())];
            let batches = call.min(2) as i64;
            let limit = BATCH_LIMIT as i64;
            // Each channel has two changes; one more field has the latest number.
            assert_eq!(
                [Value::Int(batches * limit), Value::Int(batches * limit / 2 + 1)],
                *server.run(sizes),
                "{call}"
            );
        }
        assert_eq!(10 * BATCH_LIMIT, changes);
    });
}

/// Names that Cabby did not write are left out, and never end a listing, or
/// keep it from ending.
#[test]
fn deviation_d250_redis_lists_past_names_that_are_not_utf8() {
    on_redis(|server| {
        let store = server.redis_store();
        let epoch = store.register("names").unwrap();
        store.sync(&batch(&epoch, 1, &[("a", 1), ("é", 2)])).unwrap();
        let keys = server.keys().pusher(&epoch, &["counts", "index"]);
        let names = (0..PAGE * 2 + 1).map(|i| [&b"b\xff\xfe"[..], format!("{i:05}").as_bytes()].concat());
        let (counts, index) = names.fold(
            (Call::keyed("HSET", keys[1].clone()), Call::keyed("ZADD", keys[2].clone())),
            |(counts, index), name| (counts.arg(&name[..]).arg("1"), index.arg("0").arg(&name[..])),
        );
        server.run([counts, index]);
        let found = store.occupied(&epoch, "", None).unwrap().unwrap();
        assert_eq!([("a".to_owned(), 1), ("é".to_owned(), 2)], *found);
    });
}

/// A listing in which a name does not come after the one before fails: its
/// next page would start with names it had.
#[test]
fn deviation_d250_a_listing_only_moves_forward() {
    let page = |names: &[&[u8]]| names.iter().map(|name| (name.to_vec(), 1)).collect::<Page>();
    let mut listing = Listing::default();
    listing.add(page(&[b"a", b"b\xff", b"b\xff\x00"])).unwrap();
    assert_eq!((b"b\xff\x00".to_vec(), 2), (listing.last.clone(), listing.unreadable));
    for names in [&[&b"b\xff\x00"[..]][..], &[b"b"], &[b"c", b"c"]] {
        let error = listing.add(page(names)).unwrap_err();
        assert!(error.message.contains("out of order"), "{error}");
    }
    assert_eq!([("a", 1), ("c", 1)].map(|(name, total)| (name.to_owned(), total)), *listing.finish());
}

/// What is left of a former epoch is deleted part by part, and never the
/// current one.
#[test]
fn deviation_d250_redis_a_former_epoch_is_deleted() {
    on_redis(|server| {
        let store = server.redis_store();
        let epoch = store.register("former").unwrap();
        let names: Vec<_> = (0..CLEAN_LIMIT).map(|i| format!("room-{i}")).collect();
        let updates: Vec<_> = names.iter().map(|name| (name.as_str(), 1)).collect();
        store.sync(&batch(&epoch, 1, &updates)).unwrap();
        assert!(!store.clean(&epoch, "a").unwrap());
        assert_eq!(names.len(), store.occupied(&epoch, "", None).unwrap().unwrap().len());

        let keys = server.epoch_keys();
        server.run(delete(&keys[..1]));
        assert_ne!(epoch, store.register("next").unwrap());
        assert!(store.clean(&epoch, "a").unwrap(), "a page, and one name");
        while store.clean(&epoch, "a").unwrap() {}
        let left = server.run([&keys[2], &keys[3], &keys[6]].map(|key| Call::keyed("EXISTS", key.clone())));
        assert_eq!([Value::Int(0), Value::Int(0), Value::Int(0)], *left);
        server.run(delete(&keys));
    });
}

/// Every join and leave of a Pusher user is handed out once, in order, also
/// when an answer is lost, and however late a former call arrives.
#[test]
fn deviation_d250_redis_members_are_handed_out_once() {
    on_redis(|server| {
        let keys = server.keys();
        let room = "presence-room";
        let eval = |lua, keys: Vec<String>, args: &[&str]| {
            let args = args.iter().map(|a| a.as_bytes().to_vec()).collect();
            let calls = vec![Call::Eval { lua, keys, args }];
            server.broker.inner.op(|| "a test".into(), calls, Mode::ONCE, |v| Ok(v[0].clone())).unwrap()
        };
        let join = |sid: &str, socket: &str| {
            eval(Lua::Join, keys.presence_members(room), &[sid, "7", "null", "5000", "60000", socket, "5000", "0", "0"])
        };
        let leave = |sid: &str| eval(Lua::Leave, keys.presence_members(room), &[sid, "5000", "5000"]);
        let ack = |node: &str, call: &str| {
            let members = eval(Lua::AckMembers, keys.ack_members(room, node), &[call, "3", "60000"]);
            signed(&members).unwrap().into_iter().map(|(added, _)| if added { '+' } else { '-' }).collect::<String>()
        };
        for _ in 0..2 {
            join("s1", "socket");
            join("s2", "socket");
            leave("s1");
            leave("s2");
        }
        // Not a Pusher user.
        join("s3", "");
        leave("s3");
        assert_eq!("+-+", ack("a", "1"));
        assert_eq!("+-+", ack("a", "1"), "the same answer");
        assert_eq!("-", ack("b", "1"));
        join("s1", "socket");
        assert_eq!("+", ack("a", "2"));
        leave("s1");
        assert_eq!("", ack("a", "1"), "a call held up");
        assert_eq!("-", ack("a", "3"));
        assert_eq!("", ack("a", "4"));
        // An answer that is none: the call takes members again.
        join("s1", "socket");
        for answer in ["{", r#"{"x":"+7"}"#, r#"["7"]"#] {
            server.run([Call::keyed("SET", keys.ack_members(room, "a").remove(10)).arg(format!("4\n{answer}"))]);
            assert_eq!(if answer == "{" { "+" } else { "" }, ack("a", "4"), "{answer}");
        }
        let mut used = keys.ack_members(room, "a");
        used.extend(keys.ack_members(room, "b"));
        server.run(delete(&used));
    });
}

#[test]
fn deviation_d250_the_keys_of_a_script_share_a_slot() {
    let keys = Keys::new("p");
    let named = |names: &[&str]| -> Vec<_> { names.iter().map(|key| format!("p:{{pusher:occ}}:{key}")).collect() };
    let shared = ["head", "e:nodes", "e:counts", "e:index", "e:log", "e:lag", "e:n:a", "e:r:a"];
    assert_eq!(named(&shared), keys.pusher_node("e", "a", None));
    assert_eq!(named(&[&shared[..], &["e:n:b", "e:r:b"]].concat()), keys.pusher_node("e", "a", Some("b")));
    let members = keys.ack_members("presence-room", "a");
    assert_eq!(keys.presence("presence-room"), members[..8]);
    assert_eq!(["pmem", "pmev", "pack:a"].map(|key| format!("p:{{s:presence-room}}:{key}")), members[8..]);
}

#[test]
fn deviation_d250_replies() {
    let bulk = |s: &str| Value::BulkString(s.as_bytes().to_vec());
    let list = |names: &[&str]| Value::Array(names.iter().map(|name| bulk(name)).collect());
    let reply =
        |changes: &[&str], wait, rest: Value| Value::Array(vec![bulk("done"), list(changes), Value::Int(wait), rest]);
    let changes = vec![("+a".to_owned(), Transition::Occupied), ("b".to_owned(), Transition::Vacated)];
    let synced = Synced { changes: changes.clone(), expired: vec!["b".into()], kept: None };
    assert_eq!(Some(Answer::Done(synced)), parse_synced(&reply(&["++a", "-b"], -1, list(&["b"]))));
    let swept = Swept { changes, kept: Some(Duration::from_millis(5)), more: true };
    assert_eq!(Some(Answer::Done(swept)), parse_swept(&reply(&["++a", "-b"], 5, Value::Int(1))));
    assert_eq!(Some(Answer::Lost), parse_synced(&list(&["lost"])));
    assert_eq!(Some(Answer::Expired), parse_swept(&list(&["expired"])));
    for bad in [list(&["other"]), list(&["done"]), reply(&["a"], 0, list(&[])), Value::Nil] {
        assert_eq!(None, parse_synced(&bad));
    }
    let counts = [Value::Nil, bulk(""), bulk("3"), bulk("-1"), bulk("x")];
    assert_eq!([Some(0), Some(0), Some(3), None, None], counts.map(|v| count(&v)));
}
