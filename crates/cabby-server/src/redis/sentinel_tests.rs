//! Sentinel configurations: which connections use TLS (D-115) and how the
//! master name is read (D-116), on the resolved configuration and against a
//! fake Sentinel and a fake master behind TLS terminators.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use super::RedisConfig;
use super::connect::{self, TlsSpec, Topology};

const SERVER_FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
const CLIENT_FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/unit/redis/fixtures");

/// A configuration with verification off unless a test turns it on: these
/// tests were written when that was the default (D-138: it is on now).
fn config(url: &str, sentinels: &str) -> RedisConfig {
    RedisConfig { url: url.to_owned(), sentinels: sentinels.to_owned(), tls_verify: false, ..RedisConfig::new() }
}

/// The TLS mode of a connection kind: `None` (plain), `Some(true)` (TLS without
/// verification) or `Some(false)` (TLS, verified).
fn mode(tls: &Option<TlsSpec>) -> Option<bool> {
    tls.as_ref().map(|t| t.insecure)
}

/// (master, Sentinel nodes) TLS modes of a configuration.
fn modes(c: &RedisConfig) -> (Option<bool>, Option<bool>) {
    let spec = c.connect_spec().expect("connect spec");
    match &spec.topology {
        Topology::Sentinel { tls, .. } => (mode(&spec.tls), mode(tls)),
        other => panic!("not a Sentinel topology: {other:?}"),
    }
}

/// Pins D-115. The master or first Sentinel URL can enable TLS for data
/// nodes. Only `sentinel_tls` enables TLS for the Sentinel nodes.
#[test]
fn deviation_d115_tls_mode_of_each_connection() {
    const PLAIN: Option<bool> = None;
    const INSECURE: Option<bool> = Some(true);
    const VERIFIED: Option<bool> = Some(false);
    // (sentinel URL, sentinel_tls, tls_verify) -> (master, Sentinel nodes)
    for (sentinels, sentinel_tls, verify, expected) in [
        ("redis://s1:26379,redis://s2:26379", false, false, (PLAIN, PLAIN)),
        ("redis://s1:26379,redis://s2:26379", false, true, (PLAIN, PLAIN)),
        ("redis://s1:26379,redis://s2:26379", true, false, (PLAIN, INSECURE)),
        ("redis://s1:26379,redis://s2:26379", true, true, (PLAIN, VERIFIED)),
        ("rediss://s1:26379,rediss://s2:26379", false, false, (INSECURE, PLAIN)),
        ("rediss://s1:26379,rediss://s2:26379", false, true, (VERIFIED, PLAIN)),
        ("rediss://s1:26379,rediss://s2:26379", true, false, (INSECURE, INSECURE)),
        ("rediss://s1:26379,rediss://s2:26379", true, true, (VERIFIED, VERIFIED)),
        // Without a scheme, as `redis://`; the first URL decides.
        ("s1:26379", false, false, (PLAIN, PLAIN)),
        ("s1:26379", true, false, (PLAIN, INSECURE)),
        ("valkeys://s1:26379,redis://s2:26379", false, false, (INSECURE, PLAIN)),
        ("redis://s1:26379,rediss://s2:26379", false, false, (PLAIN, PLAIN)),
        ("redis://s1:26379,rediss://s2:26379", true, true, (PLAIN, VERIFIED)),
    ] {
        let mut c = config("redis://mymaster", sentinels);
        c.sentinel_tls = sentinel_tls;
        c.tls_verify = verify;
        assert_eq!(expected, modes(&c), "{sentinels} sentinel_tls={sentinel_tls} tls_verify={verify}");

        // The upstream-shaped options are AnyCable's: no TLS setting for the
        // Sentinel nodes, the master's from the first Sentinel URL's scheme.
        let options = c.to_client_options().expect("options");
        assert_eq!(expected.0, options.tls.as_ref().map(|t| t.insecure_skip_verify), "{sentinels}");
    }

    for scheme in ["rediss", "valkeys"] {
        let mut c = config(&format!("{scheme}://mymaster"), "redis://s1:26379");
        assert_eq!((INSECURE, PLAIN), modes(&c));
        c.tls_verify = true;
        assert_eq!((VERIFIED, PLAIN), modes(&c));
        assert!(!c.to_client_options().unwrap().tls.unwrap().insecure_skip_verify);
        c.sentinel_tls = true;
        assert_eq!((VERIFIED, VERIFIED), modes(&c));
        c.sentinel_tls = false;
        c.url.push_str("?skip_verify=true");
        assert_eq!((INSECURE, PLAIN), modes(&c));
    }
    assert!(config("rediss://mymaster/invalid", "redis://s1:26379").connect_spec().is_err());

    // The implicit form (`master_set` in the Sentinel's URL): the same rule.
    for (url, sentinel_tls, expected) in [
        ("redis://s1:26379?master_set=mymaster", false, (None, None)),
        ("redis://s1:26379?master_set=mymaster", true, (None, Some(true))),
        ("rediss://s1:26379?master_set=mymaster", false, (Some(true), None)),
        ("rediss://s1:26379?master_set=mymaster", true, (Some(true), Some(true))),
    ] {
        let mut c = config(url, "");
        c.sentinel_tls = sentinel_tls;
        assert_eq!(expected, modes(&c), "{url} sentinel_tls={sentinel_tls}");
    }

    // Without Sentinels the setting changes nothing.
    for url in ["redis://h:6379", "rediss://h:6379", "redis://a:6379,redis://b:6379"] {
        let mut c = config(url, "");
        let before = c.connect_spec().unwrap();
        c.sentinel_tls = true;
        assert_eq!(before, c.connect_spec().unwrap(), "{url}");
    }
}

/// Pins D-115: with `sentinel_tls`, the Sentinel nodes get the master's CA and
/// client certificate; the files are read only when some connection uses TLS.
#[test]
fn deviation_d115_sentinel_tls_uses_the_tls_settings() {
    let fixture = |name: &str| format!("{CLIENT_FIXTURES}/{name}");
    let with_files = |sentinels: &str, sentinel_tls: bool| {
        let mut c = config("redis://mymaster", sentinels);
        c.sentinel_tls = sentinel_tls;
        c.tls_verify = true;
        c.tls_ca_cert_path = fixture("ca.crt");
        c.tls_client_cert_path = fixture("client.crt");
        c.tls_client_key_path = fixture("client.key");
        c
    };
    let ca = std::fs::read(fixture("ca.crt")).unwrap();
    let pair = (std::fs::read(fixture("client.crt")).unwrap(), std::fs::read(fixture("client.key")).unwrap());
    let expected = TlsSpec { insecure: false, root_pem: Some(ca), client: Some(pair) };

    let spec = with_files("rediss://s1:26379", true).connect_spec().unwrap();
    assert_eq!(Some(&expected), spec.tls.as_ref());
    assert!(matches!(&spec.topology, Topology::Sentinel { tls: Some(t), .. } if *t == expected));

    let spec = with_files("redis://s1:26379", true).connect_spec().unwrap();
    assert_eq!(None, spec.tls);
    assert!(matches!(&spec.topology, Topology::Sentinel { tls: Some(t), .. } if *t == expected));

    // The upstream-shaped options of a plain master stay without TLS.
    let options = with_files("redis://s1:26379", true).to_client_options().unwrap();
    assert_eq!(None, options.tls);

    // Missing files: an error when a connection uses TLS, nothing otherwise
    // (as upstream, which reads them only for a TLS URL).
    let missing = |sentinel_tls: bool| {
        let mut c = config("redis://mymaster", "redis://s1:26379");
        c.sentinel_tls = sentinel_tls;
        c.tls_ca_cert_path = "/nonexistent/ca.pem".to_owned();
        c.to_client_options().map(|_| ()).map_err(|e| e.0)
    };
    assert_eq!(Ok(()), missing(false));
    assert_eq!(
        Err("failed to read Redis CA certificate: open /nonexistent/ca.pem: no such file or directory".to_owned()),
        missing(true)
    );
}

/// Pins D-115 (with D-081): TLS to the Sentinel nodes without verification is
/// reported as unverified TLS; a master over TLS with plain Sentinel nodes is
/// recognized for the startup line.
#[test]
fn deviation_d115_tls_checks_follow_the_connections() {
    for (url, sentinels, sentinel_tls, skipped, master_only) in [
        ("redis://mymaster", "redis://s1:26379", false, false, false),
        ("redis://mymaster", "redis://s1:26379", true, true, false),
        ("rediss://mymaster", "redis://s1:26379", false, true, true),
        ("valkeys://mymaster", "redis://s1:26379", true, true, false),
        ("redis://mymaster", "rediss://s1:26379", false, true, true),
        ("redis://mymaster", "rediss://s1:26379", true, true, false),
        ("redis://mymaster", "s1:26379,rediss://s2:26379", false, false, false),
        ("rediss://s1:26379?master_set=mymaster", "", false, true, true),
        ("rediss://s1:26379?master_set=mymaster", "", true, true, false),
        ("redis://s1:26379?master_set=mymaster", "", false, false, false),
        ("rediss://h:6379", "", false, true, false),
        ("rediss://h:6379", "", true, true, false),
    ] {
        let mut c = config(url, sentinels);
        c.sentinel_tls = sentinel_tls;
        let what = format!("{url} {sentinels} sentinel_tls={sentinel_tls}");
        assert_eq!(skipped, c.tls_verification_skipped(), "{what}");
        assert_eq!(master_only, c.sentinel_tls_off_for_tls_master(), "{what}");
        c.tls_verify = true;
        assert!(!c.tls_verification_skipped(), "{what}");
        assert_eq!(master_only, c.sentinel_tls_off_for_tls_master(), "{what}");
    }
}

/// Pins D-116: the master name is the host of `--redis_url`; a name written
/// without a scheme is read as `redis://<name>`, and an empty name is refused.
#[test]
fn deviation_d116_sentinel_master_names() {
    let master = |url: &str| {
        let mut c = config(url, "s1:26379");
        c.to_client_options().map(|o| (o.sentinel.master_set, c.hostname())).map_err(|e| e.0)
    };
    let named = |name: &str| Ok((name.to_owned(), name.to_owned()));
    // As upstream: the URL's host, port included.
    assert_eq!(named("mymaster"), master("redis://mymaster"));
    assert_eq!(named("mymaster"), master("redis://:pw@mymaster/2"));
    assert_eq!(named("mymaster:6380"), master("redis://mymaster:6380"));
    assert_eq!(named("mymaster"), master("//mymaster"));
    assert_eq!(named("localhost:6379"), master("redis://localhost:6379"));
    // Upstream's URL parser gives these no host (upstream then does not use
    // Sentinel); Cabby reads them with `redis://` added.
    assert_eq!(named("mymaster"), master("mymaster"));
    assert_eq!(named("mymaster:6380"), master("mymaster:6380"));
    assert_eq!(named("mymaster"), master("mymaster/"));
    // No name at all.
    let refused = Err("no Redis Sentinel master name: give it as the host of --redis_url (redis://<name>)".to_owned());
    for url in ["", "redis://", "redis://:pw@/2", "redis:///0", "mymaster:abc"] {
        assert_eq!(refused, master(url), "{url:?}");
    }
    // Invalid URLs keep upstream's error.
    assert_eq!(
        Err("parse \"my_master:6380\": first path segment in URL cannot contain colon".to_owned()),
        master("my_master:6380")
    );

    // The master's credentials and database come from the same URL.
    let mut c = config("user:pw@mymaster/3", "s1:26379");
    let options = c.to_client_options().unwrap();
    assert_eq!(
        ("mymaster", "user", "pw", 3),
        (options.sentinel.master_set.as_str(), options.username.as_str(), options.password.as_str(), options.select_db)
    );
    let spec = c.connect_spec().unwrap();
    assert!(matches!(&spec.topology, Topology::Sentinel { master, .. } if master == "mymaster"));
}

// --- End to end: a fake Sentinel and a fake master, behind TLS terminators ---

/// The master set the fake Sentinel monitors.
const MASTER_SET: &str = "mymaster";

pub(crate) fn bulk(s: &str) -> String {
    format!("${}\r\n{s}\r\n", s.len())
}

/// A `CLUSTER SLOTS` reply that shares the slots out among `masters`.
pub(crate) fn cluster_slots(masters: &[SocketAddr]) -> String {
    let share = 16384 / masters.len();
    let ranges: String = masters
        .iter()
        .enumerate()
        .map(|(i, node)| {
            let (first, last) = (i * share, if i + 1 == masters.len() { 16383 } else { (i + 1) * share - 1 });
            let node = format!("*3\r\n{}:{}\r\n{}", bulk(&node.ip().to_string()), node.port(), bulk("id"));
            format!("*3\r\n:{first}\r\n:{last}\r\n{node}")
        })
        .collect();
    format!("*{}\r\n{ranges}", masters.len())
}

/// Reads one command (a RESP array of bulk strings); `None` at the end of the
/// stream or for anything else (a TLS handshake, for example).
fn read_command(r: &mut impl BufRead) -> Option<Vec<String>> {
    if r.fill_buf().ok()?.first() != Some(&b'*') {
        return None;
    }
    let mut line = String::new();
    r.read_line(&mut line).ok()?;
    let n: usize = line.trim().strip_prefix('*')?.parse().ok()?;
    (0..n)
        .map(|_| {
            let mut head = String::new();
            r.read_line(&mut head).ok()?;
            let len: usize = head.trim().strip_prefix('$')?.parse().ok()?;
            let mut arg = vec![0; len + 2];
            r.read_exact(&mut arg).ok()?;
            arg.truncate(len);
            String::from_utf8(arg).ok()
        })
        .collect()
}

/// A plain RESP server answering what the `redis` crate sends a Sentinel
/// (`master: Some(addr)`, naming `addr` as the master of [`MASTER_SET`]) or a
/// master (`None`). Counts the commands it answered.
pub(crate) struct Fake {
    pub(crate) addr: SocketAddr,
    seen: Arc<Seen>,
}

/// What a [`Fake`] has seen, over all its connections.
#[derive(Default)]
struct Seen {
    /// Commands answered.
    answered: AtomicUsize,
    /// Connections accepted.
    connections: AtomicUsize,
    /// A copy of each open connection, by its number, for
    /// [`Fake::close_all`]; dropped when the connection's thread ends.
    sockets: std::sync::Mutex<HashMap<usize, TcpStream>>,
    /// Set when a command left without an answer, or held, arrives.
    stalled: connect::Signal,
    /// Every command received, with the connection it came on (numbered
    /// from 0 in the order they were accepted).
    received: std::sync::Mutex<Vec<(usize, Vec<String>)>>,
    /// The connections that ended.
    closed: std::sync::Mutex<Vec<usize>>,
}

/// Where a [`Fake`] waits a little before it sends the rest of a reply of its
/// [`Script`].
pub(crate) const PAUSE: char = '\u{1}';

/// What a [`Fake`] answers. Commands are named by their name, or by their
/// name and first argument (`"XGROUP CREATE"`).
#[derive(Default)]
pub(crate) struct Script {
    pub(crate) master: Option<SocketAddr>,
    /// Commands left without an answer.
    pub(crate) unanswered: &'static [&'static str],
    /// Commands on which the connection is closed without an answer.
    pub(crate) closing: &'static [&'static str],
    /// Replies (RESP) to commands, in place of the usual ones.
    pub(crate) replies: Vec<(&'static str, String)>,
    /// Replies in place of those to the first such command only.
    pub(crate) first_replies: Vec<(&'static str, String)>,
    /// Replies in which each `#` is how many times the command has come (one
    /// digit).
    pub(crate) counting: Vec<(&'static str, String)>,
    /// Commands whose reply waits until their signal is set.
    pub(crate) held: Vec<(&'static str, Arc<connect::Signal>)>,
    /// A command whose reply comes after the delay, as that of a blocking
    /// read on a quiet stream.
    pub(crate) delayed: Option<(&'static str, Duration)>,
    /// While set, no command gets an answer: each waits until it is cleared.
    pub(crate) frozen: Option<Arc<AtomicBool>>,
    /// The Redis Cluster slots (`first..=last`) of another master: a keyed
    /// command ([`slot_of`]) on one of them gets `MOVED` to it, as from a
    /// node of a real cluster.
    pub(crate) moved: Option<((u16, u16), SocketAddr)>,
}

impl Fake {
    fn start(master: Option<SocketAddr>) -> Self {
        Self::start_with(master, &[])
    }

    /// [`Fake::start`], leaving the commands named in `unanswered` without
    /// an answer.
    pub(crate) fn start_with(master: Option<SocketAddr>, unanswered: &'static [&'static str]) -> Self {
        Self::scripted(Script { master, unanswered, ..Script::default() })
    }

    pub(crate) fn scripted(script: Script) -> Self {
        Self::serving(TcpListener::bind("127.0.0.1:0").unwrap(), script)
    }

    /// [`Fake::scripted`] on `listener` (whose address the script may name).
    pub(crate) fn serving(listener: TcpListener, script: Script) -> Self {
        let addr = listener.local_addr().unwrap();
        let seen = Arc::<Seen>::default();
        let (shared, script) = (seen.clone(), Arc::new(script));
        std::thread::spawn(move || {
            for conn in listener.incoming().flatten() {
                let id = shared.connections.fetch_add(1, Ordering::SeqCst);
                if let Ok(socket) = conn.try_clone() {
                    shared.sockets.lock().unwrap().insert(id, socket);
                }
                let (seen, script) = (shared.clone(), script.clone());
                std::thread::spawn(move || {
                    serve(conn, id, &script, &seen);
                    seen.sockets.lock().unwrap().remove(&id);
                    seen.closed.lock().unwrap().push(id);
                });
            }
        });
        Fake { addr, seen }
    }

    fn commands(&self) -> usize {
        self.seen.answered.load(Ordering::SeqCst)
    }

    /// Closes every open connection, as a server that goes away.
    pub(crate) fn close_all(&self) {
        for (_, socket) in self.seen.sockets.lock().unwrap().drain() {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
    }

    /// Writes `resp` to every open connection, as pushes Redis sends.
    pub(crate) fn push_all(&self, resp: &str) {
        for socket in self.seen.sockets.lock().unwrap().values_mut() {
            let _ = std::io::Write::write_all(socket, resp.as_bytes());
        }
    }

    /// The connections accepted so far.
    pub(crate) fn connections(&self) -> usize {
        self.seen.connections.load(Ordering::SeqCst)
    }

    /// Whether the command `name` ([`Script`]) has arrived.
    pub(crate) fn received(&self, name: &str) -> bool {
        self.count(name) > 0
    }

    /// How many times the command `name` ([`Script`]) has arrived.
    pub(crate) fn count(&self, name: &str) -> usize {
        self.seen.received.lock().unwrap().iter().filter(|(_, args)| names(name, args)).count()
    }

    /// The commands named in `all` ([`Script`]) that have arrived, in order.
    pub(crate) fn order(&self, all: &[&'static str]) -> Vec<&'static str> {
        let received = self.seen.received.lock().unwrap();
        received.iter().filter_map(|(_, args)| all.iter().find(|name| names(name, args)).copied()).collect()
    }

    /// The arguments after `name` ([`Script`]) of each such command, in the
    /// order they arrived.
    pub(crate) fn arguments(&self, name: &str) -> Vec<Vec<String>> {
        let received = self.seen.received.lock().unwrap();
        let named = received.iter().filter(|(_, args)| names(name, args));
        named.map(|(_, args)| args[name.split(' ').count()..].to_vec()).collect()
    }

    /// The connection on which the command `name` first arrived.
    pub(crate) fn connection_of(&self, name: &str) -> Option<usize> {
        self.seen.received.lock().unwrap().iter().find(|(_, args)| names(name, args)).map(|(id, _)| *id)
    }

    /// Waits until connection `id` ends; false if `timeout` elapses first.
    pub(crate) fn wait_closed(&self, id: usize, timeout: Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while !self.seen.closed.lock().unwrap().contains(&id) {
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        true
    }

    /// Waits until a command left without an answer, or held, arrives;
    /// false if `timeout` elapses first.
    pub(crate) fn wait_stalled(&self, timeout: Duration) -> bool {
        self.seen.stalled.wait(timeout)
    }
}

/// The Redis Cluster slot of a command on one key (its first argument) that
/// the tests send: `DEL`, `EXISTS`, `GET`, `SET`.
fn slot_of(args: &[String]) -> Option<u16> {
    use redis::cluster_routing::Slot;
    let keyed = ["DEL", "EXISTS", "GET", "SET"].iter().any(|name| names(name, args));
    let key = args.get(1).filter(|_| keyed)?;
    let slot = Slot::for_key(key);
    (0..16384).find(|n| Slot::new(*n) == Some(slot))
}

/// Uses up the running task's share of the thread: what it polls next waits for
/// its next turn, as in a task that had much to do.
pub(crate) async fn due_to_yield() {
    while tokio::task::coop::has_budget_remaining() {
        tokio::task::coop::consume_budget().await;
    }
}

/// Whether `args` is the command `name` ([`Script`]).
fn names(name: &str, args: &[String]) -> bool {
    let mut args = args.iter();
    name.split(' ').all(|word| args.next().is_some_and(|arg| word.eq_ignore_ascii_case(arg)))
}

fn serve(conn: TcpStream, id: usize, script: &Script, seen: &Seen) -> Option<()> {
    // As Redis does on every client connection. Replies are written one per
    // command: without it, the second reply to a pipeline waits for the
    // client's TCP acknowledgement of the first, which Linux delays by 40 ms.
    conn.set_nodelay(true).ok()?;
    let mut writer = conn.try_clone().ok()?;
    let mut reader = BufReader::new(conn);
    loop {
        let args = read_command(&mut reader)?;
        seen.received.lock().unwrap().push((id, args.clone()));
        let times = |name| seen.received.lock().unwrap().iter().filter(|(_, args)| names(name, args)).count();
        if script.closing.iter().any(|name| names(name, &args)) {
            return None;
        }
        if script.unanswered.iter().any(|name| names(name, &args)) {
            seen.stalled.set();
            continue;
        }
        if let Some((_, release)) = script.held.iter().find(|(name, _)| names(name, &args)) {
            seen.stalled.set();
            release.wait(Duration::from_secs(10));
        }
        if let Some((name, delay)) = &script.delayed
            && names(name, &args)
        {
            std::thread::sleep(*delay);
        }
        while script.frozen.as_ref().is_some_and(|frozen| frozen.load(Ordering::SeqCst)) {
            std::thread::sleep(Duration::from_millis(5));
        }
        if let Some(((first, last), master)) = script.moved
            && let Some(slot) = slot_of(&args).filter(|slot| (first..=last).contains(slot))
        {
            writer.write_all(format!("-MOVED {slot} {master}\r\n").as_bytes()).ok()?;
            continue;
        }
        seen.answered.fetch_add(1, Ordering::SeqCst);
        if let Some((name, reply)) = script.counting.iter().find(|(name, _)| names(name, &args)) {
            writer.write_all(reply.replace('#', &times(name).to_string()).as_bytes()).ok()?;
            continue;
        }
        let first = script.first_replies.iter().find(|(name, _)| names(name, &args) && times(name) == 1);
        if let Some((_, reply)) = first.or_else(|| script.replies.iter().find(|(name, _)| names(name, &args))) {
            for (i, part) in reply.split(PAUSE).enumerate() {
                if i > 0 {
                    std::thread::sleep(Duration::from_millis(20));
                }
                writer.write_all(part.as_bytes()).ok()?;
            }
            continue;
        }
        let reply = match (args.first()?.to_uppercase().as_str(), script.master) {
            ("ROLE", Some(_)) => format!("*2\r\n{}*1\r\n{}", bulk("sentinel"), bulk(MASTER_SET)),
            ("ROLE", None) => format!("*3\r\n{}:0\r\n*0\r\n", bulk("master")),
            ("SENTINEL", Some(m)) => {
                let (ip, port) = (m.ip().to_string(), m.port().to_string());
                let fields = ["name", MASTER_SET, "ip", &ip, "port", &port, "flags", "master"];
                format!("*1\r\n*{}\r\n{}", fields.len(), fields.map(bulk).concat())
            }
            // `PING <message>` echoes the message.
            ("PING", _) => args.get(1).map_or_else(|| "+PONG\r\n".to_owned(), |message| bulk(message)),
            _ => "+OK\r\n".to_owned(),
        };
        writer.write_all(reply.as_bytes()).ok()?;
    }
}

/// A TLS terminator in front of `backend` (with `server.crt`), counting the
/// handshakes that succeeded. With `client_ca`, clients must present a
/// certificate it signed.
struct Terminator {
    addr: SocketAddr,
    handshakes: Arc<AtomicUsize>,
}

impl Terminator {
    fn start(backend: SocketAddr, client_ca: Option<&str>) -> Self {
        let certs: Vec<CertificateDer<'static>> =
            CertificateDer::pem_file_iter(format!("{SERVER_FIXTURES}/server.crt"))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
        let key = PrivateKeyDer::from_pem_file(format!("{SERVER_FIXTURES}/server.key")).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap();
        let builder = match client_ca {
            None => builder.with_no_client_auth(),
            Some(path) => {
                let mut roots = rustls::RootCertStore::empty();
                for cert in CertificateDer::pem_file_iter(path).unwrap() {
                    roots.add(cert.unwrap()).unwrap();
                }
                let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                    .build()
                    .unwrap();
                builder.with_client_cert_verifier(verifier)
            }
        };
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(builder.with_single_cert(certs, key).unwrap()));

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let handshakes = Arc::new(AtomicUsize::new(0));
        let counter = handshakes.clone();
        connect::runtime().spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            while let Ok((tcp, _)) = listener.accept().await {
                let (acceptor, counter) = (acceptor.clone(), counter.clone());
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(tcp).await else { return };
                    counter.fetch_add(1, Ordering::SeqCst);
                    if let Ok(mut plain) = tokio::net::TcpStream::connect(backend).await {
                        let _ = tokio::io::copy_bidirectional(&mut tls, &mut plain).await;
                    }
                });
            }
        });
        Terminator { addr, handshakes }
    }

    fn handshakes(&self) -> usize {
        self.handshakes.load(Ordering::SeqCst)
    }
}

/// Opens a commands connection for `c` and sends `PING`.
fn ping(c: &RedisConfig) -> Result<String, String> {
    let spec = c.connect_spec().map_err(|e| e.0)?;
    connect::wait_on(Duration::from_secs(10), async move {
        let mut conn = spec.commands(Some(Duration::from_secs(2))).await.map_err(|e| e.to_string())?;
        redis::cmd("PING").query_async::<String>(&mut conn).await.map_err(|e| e.to_string())
    })
    .unwrap_or_else(|| Err("timed out".to_owned()))
}

fn sentinel_config(scheme: &str, sentinel: SocketAddr, sentinel_tls: bool) -> RedisConfig {
    let mut c = config(&format!("redis://{MASTER_SET}"), &format!("{scheme}://{sentinel}"));
    c.sentinel_tls = sentinel_tls;
    c
}

/// Pins D-115 end to end: AnyCable's configuration (plain Sentinels, the
/// master over TLS from `rediss://` in the Sentinel list) connects; with
/// `sentinel_tls` the Sentinel nodes are reached over TLS, verified with the CA
/// when `tls_verify` is on, and with the client certificate.
#[test]
fn deviation_d115_connections_to_sentinels_and_master() {
    let master = Fake::start(None);
    let tls_master = Terminator::start(master.addr, None);

    // Plain Sentinel, TLS master: connects without `sentinel_tls` only.
    let sentinel = Fake::start(Some(tls_master.addr));
    assert_eq!(Ok("PONG".to_owned()), ping(&sentinel_config("rediss", sentinel.addr, false)));
    assert!(sentinel.commands() > 0 && tls_master.handshakes() > 0);
    let err = ping(&sentinel_config("rediss", sentinel.addr, true)).unwrap_err();
    assert!(!err.is_empty());

    // TLS Sentinel, TLS master.
    let tls_sentinel = Terminator::start(Fake::start(Some(tls_master.addr)).addr, None);
    assert_eq!(Ok("PONG".to_owned()), ping(&sentinel_config("rediss", tls_sentinel.addr, true)));
    assert!(tls_sentinel.handshakes() > 0);
    assert!(ping(&sentinel_config("rediss", tls_sentinel.addr, false)).is_err());

    // TLS Sentinel, plain master: only the Sentinel nodes use TLS.
    let tls_sentinel = Terminator::start(Fake::start(Some(master.addr)).addr, None);
    let before = tls_master.handshakes();
    assert_eq!(Ok("PONG".to_owned()), ping(&sentinel_config("redis", tls_sentinel.addr, true)));
    assert!(tls_sentinel.handshakes() > 0);
    assert_eq!(before, tls_master.handshakes());

    // Verification of the Sentinel nodes follows `tls_verify` and the CA.
    let mut c = sentinel_config("redis", tls_sentinel.addr, true);
    c.tls_verify = true;
    assert!(ping(&c).is_err(), "server.crt is not trusted without the CA");
    c.tls_ca_cert_path = format!("{SERVER_FIXTURES}/server.crt");
    assert_eq!(Ok("PONG".to_owned()), ping(&c));

    // The client certificate is presented to the Sentinel nodes.
    let client_ca = format!("{CLIENT_FIXTURES}/client.crt");
    let mtls_sentinel = Terminator::start(Fake::start(Some(master.addr)).addr, Some(&client_ca));
    let mut c = sentinel_config("redis", mtls_sentinel.addr, true);
    assert!(ping(&c).is_err(), "a client certificate is required");
    c.tls_client_cert_path = format!("{CLIENT_FIXTURES}/client.crt");
    c.tls_client_key_path = format!("{CLIENT_FIXTURES}/client.key");
    assert_eq!(Ok("PONG".to_owned()), ping(&c));
}

/// Pins D-138: the client certificate is presented to a master reached through
/// a Sentinel with verification off, as with verification on (the master
/// requires it); without one the master refuses the connection.
#[test]
fn deviation_d138_client_certificate_to_the_master_with_verification_off() {
    let client_ca = format!("{CLIENT_FIXTURES}/client.crt");
    let mtls_master = Terminator::start(Fake::start(None).addr, Some(&client_ca));
    let sentinel = Fake::start(Some(mtls_master.addr));

    for mut c in [
        sentinel_config("rediss", sentinel.addr, false),
        config(&format!("rediss://{MASTER_SET}"), &format!("redis://{}", sentinel.addr)),
        config(&format!("valkeys://{MASTER_SET}"), &format!("redis://{}", sentinel.addr)),
    ] {
        assert!(ping(&c).is_err(), "a client certificate is required");
        c.tls_client_cert_path = format!("{CLIENT_FIXTURES}/client.crt");
        c.tls_client_key_path = format!("{CLIENT_FIXTURES}/client.key");
        assert_eq!(Ok("PONG".to_owned()), ping(&c), "verification off");

        c.tls_verify = true;
        assert!(ping(&c).is_err(), "the master certificate needs its CA");
        c.tls_ca_cert_path = format!("{SERVER_FIXTURES}/server.crt");
        assert_eq!(Ok("PONG".to_owned()), ping(&c), "verification on");
    }
}

/// Opens a commands connection for `c` with `response_timeout`: `None` while
/// it is still being made after 15 s.
fn open(c: &RedisConfig, response_timeout: Option<Duration>) -> Option<Result<(), String>> {
    let spec = c.connect_spec().unwrap();
    connect::wait_on(Duration::from_secs(15), async move {
        spec.commands(response_timeout).await.map(drop).map_err(|e| e.to_string())
    })
}

/// A master reached over TLS that never answers the commands that open a
/// connection (here `CLIENT SETINFO`) fails the connection after the dial
/// timeout, as a master reached without TLS does. The connection used to
/// wait for the answer without end.
#[test]
fn a_tls_master_that_does_not_answer_fails_the_connection_in_time() {
    let tls_master = Terminator::start(Fake::start_with(None, &["CLIENT"]).addr, None);
    let sentinel = Fake::start(Some(tls_master.addr));
    let mut c = sentinel_config("rediss", sentinel.addr, false);
    c.sentinels = format!("rediss://{}?dial_timeout=500ms", sentinel.addr);

    let started = std::time::Instant::now();
    let opened = open(&c, Some(Duration::from_secs(2)));
    assert!(matches!(opened, Some(Err(_))), "{opened:?}");
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
    assert!(tls_master.handshakes() > 0);
}

/// A master that never answers `ROLE` fails the connection after the dial
/// timeout, also on a connection that waits for replies without a time limit
/// (the Redis broker's, or the Redis Streams reader's with a block time of
/// 0). Such a connection used to wait for the answer without end.
#[test]
fn a_master_that_does_not_answer_role_fails_the_connection_in_time() {
    let master = Fake::start_with(None, &["ROLE"]);
    let sentinel = Fake::start(Some(master.addr));
    let mut c = sentinel_config("redis", sentinel.addr, false);
    c.sentinels = format!("redis://{}?dial_timeout=500ms", sentinel.addr);

    let started = std::time::Instant::now();
    let opened = open(&c, None);
    assert!(matches!(opened, Some(Err(_))), "{opened:?}");
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
}

/// Pins D-196: check `n` asks the Sentinels from the one at `n`. With the
/// first Sentinel taking connections but never answering, the checks that
/// start at it run out of their time and the others reach the master.
#[test]
fn deviation_d196_checks_take_turns_at_the_sentinels() {
    let master = Fake::start(None);
    let sentinel = Fake::start(Some(master.addr));
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let sentinels = format!("redis://{},redis://{}", silent.local_addr().unwrap(), sentinel.addr);
    let spec = config(&format!("redis://{MASTER_SET}"), &sentinels).connect_spec().unwrap();
    let answers: Vec<Option<bool>> = (0..4)
        .map(|n| {
            let spec = spec.clone();
            connect::wait_on(Duration::from_secs(5), async move {
                tokio::time::timeout(Duration::from_secs(1), spec.answers_ping(n)).await.unwrap_or(false)
            })
        })
        .collect();
    assert_eq!(vec![Some(false), Some(true), Some(false), Some(true)], answers);
}
