//! Pusher notifications (D-247): of this node's channels, or of those of every
//! node that shares the broker (D-250). Producers never wait for delivery.
//! The worker owns the receiver and HTTP connection, with no reference to the node.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use cabby_core::common::{Message, MessageData, PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE, PresenceEvent};
use cabby_core::gojson;
use cabby_core::hub::Transition;
use http::{Request, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use serde_json::Value;
use tokio::net::{TcpStream, lookup_host};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;

use super::cache::CACHE_MISS_WEBHOOK;
use super::cluster::{Cluster, Events};
use super::{Config, PusherIdentifierMatcher, Verifier};
use crate::client_tls::{self, ClientStream, TlsOptions};
use crate::debug_console::DebugTape;
use crate::metrics::{Counter, Metrics};
use crate::node::{Node, Session};

const DEFAULT_EVENTS: &str = "channel_occupied,channel_vacated,member_added,member_removed";
const MAX_BYTES: usize = 256 * 1024;
const MAX_EVENTS: usize = 100;

fn events(config: &Config) -> Result<HashSet<&str>, String> {
    let names = if config.webhook_events.is_empty() { DEFAULT_EVENTS } else { &config.webhook_events };
    names
        .split(',')
        .map(|name| match name.trim() {
            name @ ("channel_occupied" | "channel_vacated" | "member_added" | "member_removed" | "client_event"
            | CACHE_MISS_WEBHOOK) => Ok(name),
            _ => Err("--pusher_webhook_events contains an empty or unknown event name".into()),
        })
        .collect()
}

fn endpoint(url: &str) -> Result<Uri, String> {
    const ERROR: &str = "--pusher_webhook_url requires an HTTP or HTTPS URL with a host and no userinfo or fragment";
    let uri: Uri = url.parse().map_err(|_| ERROR)?;
    let authority = uri.authority().ok_or(ERROR)?.as_str();
    let host = uri.host().ok_or(ERROR)?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || host.is_empty()
        || url.contains('#')
        || authority.contains('@')
        || (authority != host && uri.port_u16().is_none())
        || uri.port_u16() == Some(0)
        || (host.starts_with('[') && host.trim_matches(['[', ']']).parse::<std::net::Ipv6Addr>().is_err())
    {
        return Err(ERROR.into());
    }
    if uri.scheme_str() == Some("https")
        && rustls::pki_types::ServerName::try_from(host.trim_matches(['[', ']']).to_owned()).is_err()
    {
        return Err(ERROR.into());
    }
    // Origin-form request targets always include a path, even for https://host?query.
    if let Some(query) = uri.path_and_query().filter(|pq| pq.as_str().starts_with('?')) {
        let path = query.to_string().parse().map_err(|_| ERROR)?;
        let mut parts = uri.into_parts();
        parts.path_and_query = Some(path);
        return Uri::from_parts(parts).map_err(|_| ERROR.into());
    }
    Ok(uri)
}

pub(crate) fn validate(c: &Config) -> Result<(), String> {
    if !c.enabled() || c.webhook_url.is_empty() {
        return Ok(());
    }
    endpoint(&c.webhook_url)?;
    events(c)?;
    for (name, value, min) in [
        ("timeout", c.webhook_timeout, 1),
        ("batch_window", c.webhook_batch_window, 0),
        ("max_queue", c.webhook_max_queue, 1),
        ("max_retries", c.webhook_max_retries, 0),
        ("max_rate", c.webhook_max_rate, 0),
        ("max_client_event_size", c.webhook_max_client_event_size, 1),
    ] {
        if value < min {
            return Err(format!("--pusher_webhook_{name} must be at least {min}"));
        }
    }
    if c.webhook_max_queue as u64 > tokio::sync::Semaphore::MAX_PERMITS as u64 {
        return Err("--pusher_webhook_max_queue exceeds the queue capacity".into());
    }
    Ok(())
}

#[derive(Serialize)]
struct Event {
    name: &'static str,
    channel: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_id: Option<String>,
    #[serde(flatten)]
    client: Option<Client>,
}

#[derive(Serialize)]
struct Client {
    event: String,
    data: String,
    socket_id: String,
}

pub(crate) struct Hooks {
    names: HashSet<String>,
    queue: mpsc::Sender<Event>,
    dropped: Arc<Counter>,
    max_data: u64,
    // A leave may come from the expiry timer long after the socket left the hub.
    members: Mutex<HashMap<String, HashSet<String>>>,
    /// Occupancy and members come from the cluster ([`Events`]) and not from
    /// this node's hub and presence announcements.
    clustered: bool,
    tape: Option<Arc<DebugTape>>,
}

/// Counts a webhook event that is not sent, and shows it in the debug console.
fn drop_event(dropped: &Counter, tape: Option<&Arc<DebugTape>>, channel: &str, name: &str, why: &str) {
    dropped.inc();
    if let Some(tape) = tape {
        tape.webhook("dropped", channel, &format!("{name} dropped: {why}"), "");
    }
}

fn occupancy_name(transition: Transition) -> &'static str {
    match transition {
        Transition::Occupied => "channel_occupied",
        Transition::Vacated => "channel_vacated",
    }
}

impl Events for Hooks {
    fn occupancy(&self, channel: &str, transition: Transition) {
        self.notify(occupancy_name(transition), channel, None);
    }

    fn member(&self, channel: &str, user: &str, added: bool) {
        self.notify(if added { "member_added" } else { "member_removed" }, channel, Some(user));
    }

    fn combined(&self, times: u64) {
        let names = [Transition::Occupied, Transition::Vacated].map(occupancy_name);
        let selected = names.iter().filter(|name| self.names.contains(**name)).count();
        self.dropped.add(times * selected as u64);
    }
}

impl Hooks {
    fn notify(&self, name: &'static str, channel: &str, user: Option<&str>) {
        if self.names.contains(name) {
            self.enqueue(Event { name, channel: channel.into(), user_id: user.map(str::to_owned), client: None });
        }
    }

    fn enqueue(&self, event: Event) {
        if let Err(e) = self.queue.try_send(event) {
            let event = e.into_inner();
            drop_event(&self.dropped, self.tape.as_ref(), &event.channel, event.name, "the queue is full or closed");
        }
    }

    fn subscription(&self, stream: &str, id: &str, transition: Transition) {
        if self.names.contains(occupancy_name(transition)) && PusherIdentifierMatcher::new(stream).matches(id) {
            self.occupancy(stream, transition);
        }
    }

    /// A subscriber of the cache channel `channel` found no last event (D-252).
    pub(super) fn cache_miss(&self, channel: &str) {
        if self.names.contains(CACHE_MISS_WEBHOOK) {
            self.enqueue(Event { name: CACHE_MISS_WEBHOOK, channel: channel.into(), user_id: None, client: None });
        }
    }

    pub(crate) fn announcement(&self, stream: &str, msg: &PresenceEvent, joining_pusher: bool) {
        if self.clustered
            || !stream.starts_with("presence-")
            || !(self.names.contains("member_added") || self.names.contains("member_removed"))
        {
            return;
        }
        // The broker only announces first joins and last leaves. Track the user
        // and enqueue while holding `members` so concurrent join/leave events
        // stay in order relative to membership state.
        let mut members = self.members.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let name = match msg.kind.as_str() {
            PRESENCE_JOIN_TYPE if joining_pusher => {
                if !members.entry(stream.into()).or_default().insert(msg.id.clone()) {
                    return;
                }
                "member_added"
            }
            PRESENCE_LEAVE_TYPE => {
                let Some(users) = members.get_mut(stream) else { return };
                if !users.remove(&msg.id) {
                    return;
                }
                if users.is_empty() {
                    members.remove(stream);
                }
                "member_removed"
            }
            _ => return,
        };
        self.notify(name, stream, Some(&msg.id));
    }

    pub(crate) fn client_event(&self, session: &Session, msg: &Message, stream: &str) {
        if !self.names.contains("client_event") || !super::requires_authorization(stream) {
            return;
        }
        let Some(MessageData::Json(value)) = &msg.data else { return };
        let Some(event) = value["event"].as_str().filter(|s| s.starts_with(super::CLIENT_TYPE_PREFIX)) else { return };
        let data = match &value["data"] {
            Value::Null => Cow::Borrowed(""),
            Value::String(s) => Cow::Borrowed(s.as_str()),
            other => Cow::Owned(gojson::to_string(other)),
        };
        if data.len() as u64 > self.max_data {
            drop_event(&self.dropped, self.tape.as_ref(), stream, "client_event", "its data is too large");
            return;
        }
        let user_id = if stream.starts_with("presence-") {
            let raw = session.channel_state_field(&msg.identifier, "channel_data");
            let Ok(user) = super::decode_user_presence(&raw) else { return };
            Some(user.id)
        } else {
            None
        };
        self.enqueue(Event {
            name: "client_event",
            channel: stream.into(),
            user_id,
            client: Some(Client { event: event.into(), data: data.into_owned(), socket_id: session.get_id() }),
        });
    }
}

pub(crate) struct Worker {
    stop: CancellationToken,
    tasks: Mutex<JoinSet<()>>,
}

impl Worker {
    pub(crate) fn start(
        c: &Config,
        node: &Node,
        cluster: Option<&Cluster>,
        metrics: &Metrics,
        runtime: &tokio::runtime::Handle,
    ) -> Result<Self, String> {
        if !c.enabled() {
            return Err("Pusher webhooks require Pusher to be enabled".into());
        }
        if c.secret.is_empty() {
            return Err("Pusher webhooks require a secret (--pusher_secret or --secret)".into());
        }
        validate(c)?;
        let url = endpoint(&c.webhook_url)?;
        let tls = if url.scheme_str() == Some("https") {
            Some(client_tls::client_config(&TlsOptions { verify: true, ..Default::default() })?)
        } else {
            None
        };
        metrics.register_pusher_webhooks();
        let counter = |name: &str| metrics.counter(name).expect("registered webhook counter");
        let dropped = counter("pusher_webhook_dropped_total");
        let (queue, rx) = mpsc::channel(c.webhook_max_queue as usize);
        let hooks = Arc::new(Hooks {
            names: events(c)?.into_iter().map(String::from).collect(),
            queue,
            dropped: dropped.clone(),
            max_data: c.webhook_max_client_event_size as u64,
            members: Mutex::default(),
            clustered: cluster.is_some(),
            tape: node.debug_tape().cloned(),
        });
        if let Some(cluster) = cluster {
            cluster.set_events(hooks.clone());
        } else if hooks.names.contains("channel_occupied") || hooks.names.contains("channel_vacated") {
            let observer = hooks.clone();
            node.hub().observe_subscriptions(move |stream, id, change| observer.subscription(stream, id, change));
        }
        node.set_webhooks(hooks);
        let stop = CancellationToken::new();
        let delivery = Delivery {
            url,
            tls,
            key: c.app_key.clone(),
            verifier: Verifier::new(&c.app_key, &c.secret),
            allow_private: c.webhook_allow_private_ips,
            window: Duration::from_millis(c.webhook_batch_window as u64),
            limit: Duration::from_secs(c.webhook_timeout as u64),
            retries: c.webhook_max_retries,
            rate: Bucket::new(c.webhook_max_rate),
            dropped,
            sent: counter("pusher_webhook_sent_total"),
            failed: counter("pusher_webhook_failed_total"),
            tape: node.debug_tape().cloned(),
        };
        let mut tasks = JoinSet::new();
        tasks.spawn_on(delivery.run(rx, stop.clone()), runtime);
        Ok(Self { stop, tasks: Mutex::new(tasks) })
    }

    pub(crate) async fn shutdown(&self, left: Duration) -> Result<(), String> {
        self.stop.cancel();
        // If the runner cancels shutdown, dropping the local JoinSet aborts the worker too.
        let mut tasks = std::mem::take(&mut *self.tasks.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        match timeout(left.min(Duration::from_secs(1)), tasks.join_next()).await {
            Err(_) => tasks.shutdown().await,
            Ok(Some(Err(_))) => return Err("Pusher webhook worker stopped unexpectedly".into()),
            _ => {}
        }
        Ok(())
    }
}

struct Bucket {
    rate: f64,
    tokens: f64,
    updated: Instant,
}

impl Bucket {
    fn new(rate: i64) -> Self {
        Self { rate: rate as f64, tokens: rate as f64, updated: Instant::now() }
    }

    async fn acquire(&mut self) {
        if self.rate == 0.0 {
            return;
        }
        loop {
            let now = Instant::now();
            self.tokens = (self.tokens + (now - self.updated).as_secs_f64() * self.rate).min(self.rate);
            self.updated = now;
            if self.tokens >= 1.0 {
                self.tokens -= 1.0;
                return;
            }
            sleep(Duration::from_secs_f64((1.0 - self.tokens) / self.rate)).await;
        }
    }
}

struct Delivery {
    url: Uri,
    tls: Option<Arc<rustls::ClientConfig>>,
    key: String,
    verifier: Verifier,
    allow_private: bool,
    window: Duration,
    limit: Duration,
    retries: i64,
    rate: Bucket,
    sent: Arc<Counter>,
    failed: Arc<Counter>,
    dropped: Arc<Counter>,
    tape: Option<Arc<DebugTape>>,
}

enum Failure {
    Retry,
    Final,
}

impl Delivery {
    async fn run(mut self, mut rx: mpsc::Receiver<Event>, stop: CancellationToken) {
        let mut pending = None;
        loop {
            let first = if let Some(event) = pending.take() {
                event
            } else {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => {
                        rx.close();
                        let Some(event) = rx.recv().await else { break };
                        event
                    }
                    event = rx.recv() => match event { Some(event) => event, None => break },
                }
            };
            let time = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
            let mut body = format!(r#"{{"time_ms":{time},"events":["#).into_bytes();
            let timer = sleep(self.window);
            tokio::pin!(timer);
            let mut next = Some(first);
            let mut count = 0;
            while let Some(event) = next.take() {
                let bytes = serde_json::to_vec(&event).expect("serializable webhook");
                if body.len() + bytes.len() + usize::from(count > 0) + 2 > MAX_BYTES {
                    if count == 0 {
                        let why = "it does not fit a request";
                        drop_event(&self.dropped, self.tape.as_ref(), &event.channel, event.name, why);
                    } else {
                        pending = Some(event);
                    }
                    break;
                }
                if count > 0 {
                    body.push(b',');
                }
                body.extend(bytes);
                count += 1;
                if count == MAX_EVENTS || self.window.is_zero() {
                    break;
                }
                next = tokio::select! {
                    biased;
                    () = stop.cancelled() => { rx.close(); rx.try_recv().ok() }
                    () = &mut timer => None,
                    event = rx.recv() => event,
                };
            }
            if count > 0 {
                body.extend_from_slice(b"]}");
                let body = Bytes::from(body);
                let attempt = self.deliver(body.clone()).await;
                if let Some(tape) = &self.tape {
                    let (outcome, attempts) = match attempt {
                        Ok(attempts) => ("sent", attempts),
                        Err(attempts) => ("failed", attempts),
                    };
                    let summary = format!("{count} webhook events {outcome} (attempts: {attempts})");
                    tape.webhook(outcome, "", &summary, &String::from_utf8_lossy(&body));
                }
            }
        }
    }

    /// Posts `body`, with retries. Returns the attempts made, in `Err` when
    /// none succeeded.
    async fn deliver(&mut self, body: Bytes) -> Result<i64, i64> {
        let signature = self.verifier.sign_bytes(&body);
        let mut attempts = 0;
        for attempt in 0..=self.retries {
            attempts += 1;
            self.rate.acquire().await;
            match timeout(self.limit, self.post(body.clone(), &signature)).await {
                Ok(Ok(())) => {
                    self.sent.inc();
                    return Ok(attempts);
                }
                Ok(Err(Failure::Final)) => break,
                _ if attempt == self.retries => break,
                _ => {
                    let cap = (200u64 << attempt.min(8)).min(30_000);
                    let mut jitter = [0; 2];
                    let _ = getrandom::fill(&mut jitter);
                    sleep(Duration::from_millis(cap / 2 + u64::from(u16::from_le_bytes(jitter)) % (cap / 2))).await;
                }
            }
        }
        self.failed.inc();
        Err(attempts)
    }

    async fn post(&self, body: Bytes, signature: &str) -> Result<(), Failure> {
        let host = self.url.host().expect("validated host").trim_matches(['[', ']']);
        let port = self.url.port_u16().unwrap_or(if self.tls.is_some() { 443 } else { 80 });
        let addresses: Vec<_> = lookup_host((host, port)).await.map_err(|_| Failure::Retry)?.collect();
        if !allowed(&addresses, self.allow_private) {
            return Err(Failure::Final);
        }
        // Connect only to the checked addresses. Keep the configured name for TLS and Host.
        let tcp = TcpStream::connect(addresses.as_slice()).await.map_err(|_| Failure::Retry)?;
        let stream = match &self.tls {
            Some(config) => {
                ClientStream::Tls(Box::new(client_tls::connect(config, host, tcp).await.map_err(|_| Failure::Retry)?))
            }
            None => ClientStream::Plain(tcp),
        };
        let request = Request::post(self.url.path_and_query().map_or("/", |pq| pq.as_str()))
            .header("host", self.url.authority().expect("validated authority").as_str())
            .header("content-type", "application/json")
            .header("user-agent", "Cabby")
            .header("x-pusher-key", &self.key)
            .header("x-pusher-signature", signature)
            .body(Full::new(body))
            .map_err(|_| Failure::Final)?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|_| Failure::Retry)?;
        // Drive HTTP in this task so a timeout also drops the socket.
        let exchange = async {
            let response = sender.send_request(request).await.map_err(|_| Failure::Retry)?;
            let status = response.status();
            if !status.is_success() {
                return Err(if status.as_u16() == 429 || status.is_server_error() {
                    Failure::Retry
                } else {
                    Failure::Final
                });
            }
            let mut body = response.into_body();
            let mut left: usize = 4096;
            while left > 0 {
                let Some(frame) = body.frame().await else { break };
                if let Ok(data) = frame.map_err(|_| Failure::Retry)?.into_data() {
                    left = left.saturating_sub(data.len());
                }
            }
            Ok(())
        };
        tokio::pin!(exchange);
        tokio::select! {
            result = &mut exchange => result,
            _ = connection => exchange.await,
        }
    }
}

fn allowed(addresses: &[SocketAddr], allow_private: bool) -> bool {
    !addresses.is_empty() && (allow_private || addresses.iter().all(|a| global(a.ip())))
}

fn global(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => global_v4(ip),
        IpAddr::V6(ip) => {
            if let Some(v4) = ip.to_ipv4_mapped() {
                return global_v4(v4);
            }
            let b = ip.octets();
            match ip.segments() {
                // RFC 6052 Well-Known Prefix (64:ff9b::/96); local-use 64:ff9b:1::/48 falls through to false.
                [0x64, 0xff9b, 0, 0, 0, 0, _, _] => global_v4(Ipv4Addr::new(b[12], b[13], b[14], b[15])),
                // Globally reachable exceptions in the IETF protocol assignments.
                [0x2001, 1, 0, 0, 0, 0, 0, 1..=3] | [0x2001, 3 | 0x20..=0x3f, ..] | [0x2001, 4, 0x112, ..] => true,
                [0x2001, 0..=0x1ff | 0xdb8, ..] | [0x2002, ..] | [0x3fff, 0..=0xfff, ..] => false,
                [0x2000..=0x3fff, ..] => true,
                _ => false,
            }
        }
    }
}

fn global_v4(ip: Ipv4Addr) -> bool {
    !matches!(
        ip.octets(),
        [0 | 10 | 127 | 224..=255, ..]
            | [100, 64..=127, ..]
            | [169, 254, ..]
            | [172, 16..=31, ..]
            | [192, 0, 0 | 2, _]
            | [192, 168, ..]
            | [192, 88, 99, _]
            | [198, 18..=19, ..]
            | [198, 51, 100, _]
            | [203, 0, 113, _]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deviation_d247_request_targets() {
        for (url, host, target) in [
            ("https://example.org?key=123", "example.org", "/?key=123"),
            ("http://[::1]:8080", "[::1]", "/"),
            ("http://example.org/a%2Fb?q=%23", "example.org", "/a%2Fb?q=%23"),
        ] {
            let uri = endpoint(url).unwrap();
            assert_eq!(uri.host(), Some(host));
            assert_eq!(uri.path_and_query().unwrap().as_str(), target);
        }
        for bad in ["http://example.org:0/hook", "https://bad..example/hook", "https://ex%20ample.org/hook"] {
            assert!(endpoint(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn deviation_d247_destination_addresses() {
        for addr in [
            "0.1.2.3",
            "10.0.1.2",
            "100.64.0.1",
            "100.127.255.255",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "172.31.255.255",
            "192.0.0.9",
            "192.0.2.1",
            "192.168.0.1",
            "198.18.1.2",
            "198.19.1.2",
            "198.51.100.1",
            "203.0.113.7",
            "224.0.0.1",
            "239.255.255.255",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "64:ff9b::127.0.0.1",
            "64:ff9b:1::127.0.0.1",
            "64:ff9b:1:7f00:0:100::",
            "64:ff9b:1:808:8:800::",
            "64:ff9b:1:808:8:800:169.254.169.254",
            "64:ff9b:1:100:0:100:127.0.0.1",
            "100::1",
            "2001:db8::1",
            "fc00::1",
            "fdaa::1",
            "fe80::1",
            "febf::1",
            "ff02::1",
        ] {
            assert!(!global(addr.parse().unwrap()), "{addr}");
        }
        for addr in [
            "8.8.8.8",
            "1.1.1.1",
            "100.128.0.1",
            "172.32.0.1",
            "2606:4700:4700::1111",
            "2001:4860:4860::8888",
            "::ffff:8.8.8.8",
            "64:ff9b::8.8.8.8",
        ] {
            assert!(global(addr.parse().unwrap()), "{addr}");
        }
        let private = "127.0.0.1:80".parse().unwrap();
        let public = "1.1.1.1:80".parse().unwrap();
        assert!(!allowed(&[], false));
        assert!(!allowed(&[public, private], false));
        assert!(allowed(&[private], true));
        assert!(allowed(&[public], false));
    }

    #[tokio::test(start_paused = true)]
    async fn deviation_d247_attempt_rate() {
        let mut bucket = Bucket::new(2);
        let start = Instant::now();
        for _ in 0..4 {
            bucket.acquire().await;
        }
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        let mut unlimited = Bucket::new(0);
        for _ in 0..1000 {
            unlimited.acquire().await;
        }
        assert_eq!(start.elapsed(), Duration::from_secs(1));
    }
}
