//! GraphQL over WebSocket (D-249). A single task owns the operations on
//! each socket. Node commands run on the command pool, including cleanup.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use cabby_core::common::{CommandResult, Message, MessageData, Status};
use cabby_core::gojson::canonical;
use cabby_core::streams::StreamsController;
use cabby_core::toml_config::toml_quote;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::cli::session_options::headers_extractor;
use crate::node::{self, AuthOption, DisconnectReason, Node, Session, SessionOption};
use crate::sse::node_call;
use crate::{server, ws};

mod transport;
use transport::{Event, Inbox};
#[cfg(test)]
mod tests;

const PONG_TIMEOUT: &str = "Pong timeout";
pub(crate) const PROTOCOL: &str = "graphql-transport-ws";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub enabled: bool,
    pub path: String,
    pub channel: String,
    pub init_timeout: u64,
    pub ping_interval: u64,
    pub max_subscriptions: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            enabled: false,
            path: "/graphql".into(),
            channel: "GraphqlChannel".into(),
            init_timeout: 10,
            ping_interval: 30,
            max_subscriptions: 100,
        }
    }
}

cabby_core::toml_section!(Config, "graphql.Config" {
    "enabled" => enabled,
    "path" => path,
    "channel" => channel,
    "init_timeout" => init_timeout,
    "ping_interval" => ping_interval,
    "max_subscriptions" => max_subscriptions,
});

impl Config {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if !self.path.starts_with('/') || self.path.contains(['*', '?', '#']) || self.path.parse::<http::Uri>().is_err()
        {
            return Err("--graphql_path must be an exact path starting with /".into());
        }
        if self.channel.trim().is_empty() || self.channel == crate::pusher::CHANNEL_NAME {
            return Err("--graphql_channel must name a backend channel".into());
        }
        if !(1..=300).contains(&self.init_timeout) {
            return Err("--graphql_init_timeout must be between 1 and 300".into());
        }
        if !(1..=10_000).contains(&self.max_subscriptions) {
            return Err("--graphql_max_subscriptions must be between 1 and 10000".into());
        }
        Ok(())
    }

    pub(crate) fn to_toml(&self) -> String {
        format!(
            "enabled = {}\npath = {}\n\
             # RPC channel class for each operation\nchannel = {}\n\
             # Wait for connection_init (seconds)\ninit_timeout = {}\n\
             # Server ping interval (seconds, 0 disables pings)\nping_interval = {}\n\
             # Maximum concurrent operations per connection\nmax_subscriptions = {}\n\n",
            self.enabled,
            toml_quote(&self.path),
            toml_quote(&self.channel),
            self.init_timeout,
            self.ping_interval,
            self.max_subscriptions
        )
    }
}

struct Endpoint {
    node: Arc<Node>,
    config: Config,
    rpc: bool,
    pong_timeout: Duration,
    write_timeout: Duration,
    rate_limited: bool,
    streams: Option<StreamsController>,
    jwt_header: Option<String>,
    shutdown: CancellationToken,
}

pub(crate) fn handler(node: Arc<Node>, shutdown: CancellationToken, c: &crate::config::Config) -> ws::WebsocketHandler {
    let metrics = node.instrumenter();
    let endpoint = Arc::new(Endpoint {
        node,
        config: c.graphql.clone(),
        rpc: c.rpc.implementation != "none",
        pong_timeout: Duration::from_secs(c.app.pong_timeout.max(0) as u64),
        write_timeout: Duration::from_secs(c.ws.write_timeout.max(1) as u64),
        rate_limited: node::Limits::from_config(&c.app).commands.is_some(),
        streams: (!c.streams.pubsub_channel.is_empty()).then(|| StreamsController::for_config(&c.streams)),
        jwt_header: c.jwt.enabled().then(|| c.jwt.header_key()),
        shutdown,
    });
    let config = ws::Config { enable_compression: false, ..c.ws.clone() };
    let settings = config.clone();
    let runtime = server::runtime_handle();
    ws::websocket_handler(
        vec![PROTOCOL.into()],
        Some(Arc::new(headers_extractor(c))),
        &config,
        metrics,
        Arc::new(move |conn, info, callback| {
            if conn.subprotocol() != PROTOCOL {
                DisconnectReason::InvalidFrame.count(endpoint.node.instrumenter().as_ref());
                ws::close_without_waiting(&conn, 4406, "Subprotocol not acceptable");
                callback();
                return Ok(());
            }
            let callback = ws::session_callback(&info.uid, &info.request_id, callback);
            let (inbox, rx) = Inbox::new(settings.max_pending_size);
            let mut opts = Vec::from(settings.session_options());
            opts.extend(info.request_id_option());
            opts.push(SessionOption::PingInterval(Duration::ZERO));
            opts.push(SessionOption::Encoder(inbox.clone()));
            let session =
                Session::new(&endpoint.node, Arc::new(conn.clone()), &info.url, info.headers, &info.uid, opts);
            conn.set_inbound_handler(inbox.clone());
            let client = Client {
                endpoint: endpoint.clone(),
                session,
                inbox,
                rx,
                operations: HashMap::new(),
                deferred: VecDeque::new(),
                finishing: VecDeque::new(),
                pong_deadline: None,
            };
            runtime.spawn(async move {
                client.serve().await;
                callback();
            });
            Ok(())
        }),
    )
}

struct Client {
    endpoint: Arc<Endpoint>,
    session: Arc<Session>,
    inbox: Arc<Inbox>,
    rx: mpsc::UnboundedReceiver<Event>,
    deferred: VecDeque<Event>,
    operations: HashMap<String, Operation>,
    finishing: VecDeque<(Operation, Option<Value>)>,
    pong_deadline: Option<Instant>,
}

struct Operation {
    identifier: String,
    direct: bool,
    generation: u64,
}

type Close = (i32, String);
fn bad_request() -> Close {
    (4400, "Bad Request".into())
}

fn duplicate_init() -> Close {
    (4429, "Too many initialisation requests".into())
}

fn send(session: &Session, value: Value) {
    session.send_frame(ws::SentFrame::text(value.to_string()));
}

/// Sends `next` for the operation `id`. `payload` is JSON text as
/// [`canonical::encode_plain`] writes it, each number as the application
/// wrote it.
fn send_next(session: &Session, id: &str, payload: &str) {
    let id = Value::from(id).to_string();
    session
        .send_frame(ws::SentFrame::text([r#"{"id":"#, &id, r#","payload":"#, payload, r#","type":"next"}"#].concat()));
}

/// The frame `data` as [`canonical::encode_plain`] writes it: what
/// `serde_json` writes for its value, each number with its text.
fn frame_text(data: &[u8]) -> Option<String> {
    canonical::encode_plain(std::str::from_utf8(data).ok()?)
}

/// The `execute` command of the `subscribe` frame `data`, its fields as the
/// client sent them.
fn execute_command(data: &[u8]) -> Option<String> {
    let frame = frame_text(data)?;
    let payload = canonical::member(&frame, "payload")?;
    let mut execute = String::from(r#"{"action":"execute""#);
    for key in ["extensions", "operationName", "query", "variables"] {
        if let Some(value) = canonical::member(payload, key) {
            execute.extend([",\"", key, "\":", value]);
        }
    }
    execute.push('}');
    Some(execute)
}

fn operation_id(frame: &Value) -> Result<&str, Close> {
    frame["id"].as_str().filter(|id| (1..=256).contains(&id.len())).ok_or_else(bad_request)
}

fn object_or_null(value: &Value) -> bool {
    value.is_null() || value.is_object()
}

fn valid_operation(p: &Value) -> bool {
    p["query"].is_string()
        && (p["operationName"].is_string() || p["operationName"].is_null())
        && object_or_null(&p["variables"])
        && object_or_null(&p["extensions"])
}

fn deadline(interval: Duration) -> Option<Instant> {
    if interval.is_zero() { None } else { Instant::now().checked_add(interval) }
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

impl Client {
    async fn serve(mut self) {
        let session = self.session.clone();
        let closed = session.close_context();
        let shutdown = self.endpoint.shutdown.clone();
        let inbox = self.inbox.clone();
        let (code, reason) = tokio::select! {
            biased;
            _ = closed.cancelled() => (1000, String::new()),
            _ = shutdown.cancelled() => (1001, "Server restart".into()),
            _ = inbox.ended.cancelled() => (1000, String::new()),
            Err(close) = self.run() => close,
        };
        if !session.is_closed() {
            let why = match code {
                4401 | 4403 => Some(DisconnectReason::AuthFailed),
                1001 if reason == PONG_TIMEOUT => Some(DisconnectReason::NoPong),
                1001 => Some(DisconnectReason::ServerRestart),
                1013 => Some(DisconnectReason::TooSlow),
                4400 | 4408 | 4409 | 4429 => Some(DisconnectReason::InvalidFrame),
                _ => inbox.failure.get().copied(),
            };
            let metrics = self.endpoint.node.instrumenter();
            let _ = node_call(move || {
                if session.is_closed() {
                    return;
                }
                if let Some(why) = why {
                    session.note_disconnect_reason(why);
                }
                if code == 1013 {
                    session.set_max_pending_size(0);
                    metrics.counter_increment(node::METRICS_DISCONNECTED_SLOW_CLIENTS);
                }
                session.disconnect(&reason, code);
            })
            .await;
        }
        // A writer waiting for the socket to become writable holds a weak
        // session reference. Keep the session alive through the close frame.
        let _ = tokio::time::timeout(self.endpoint.write_timeout, inbox.ended.cancelled()).await;
    }

    async fn run(&mut self) -> Result<(), Close> {
        let timeout = Duration::from_secs(self.endpoint.config.init_timeout);
        let init = tokio::time::timeout(timeout, self.wait_init())
            .await
            .map_err(|_| (4408, "Connection initialisation timeout".to_owned()))??;
        self.credentials(&init["payload"]);
        drop(init);
        let node = self.endpoint.node.clone();
        let session = self.session.clone();
        let auth = node_call(move || {
            matches!(node.authenticate(&session, &[AuthOption::DisconnectOnFailure(false)]),
                Ok(Some(r)) if r.status == Status::Success && session.is_connected())
        });
        // A slow Connect still accepts pings and enforces the pre-ack rules.
        tokio::select! {
            result = auth => {
                if !matches!(result, Ok(true)) {
                    return Err((4403, "Forbidden".into()));
                }
            }
            another = self.wait_init() => {
                another?;
                return Err(duplicate_init());
            }
        }
        send(&self.session, json!({"type":"connection_ack"}));

        self.process().await
    }

    /// Read until a non-keepalive message arrives. No operation exists yet.
    async fn wait_init(&mut self) -> Result<Value, Close> {
        while let Some(event) = self.rx.recv().await {
            if let Event::Input(data, _permit) = event
                && let Some(frame) = self.decode(&data)?
            {
                if frame["type"] == "connection_init" {
                    return Ok(frame);
                }
                return Err((4401, "Unauthorized".into()));
            }
        }
        Err((1000, String::new()))
    }

    fn decode(&mut self, data: &[u8]) -> Result<Option<Value>, Close> {
        let metrics = self.endpoint.node.instrumenter();
        metrics.counter_add(node::METRICS_DATA_RECEIVED, data.len() as u64);
        metrics.counter_increment(node::METRICS_RECEIVED_MSG);
        // Keep serde_json's recursion bound for every field, including extensions.
        let frame: Value = serde_json::from_slice(data).map_err(|_| bad_request())?;
        let payload = &frame["payload"];
        match frame["type"].as_str() {
            Some("connection_init") if object_or_null(payload) => Ok(Some(frame)),
            Some("subscribe" | "complete") => Ok(Some(frame)),
            Some("ping") if object_or_null(payload) => {
                let text = if payload.is_object() { frame_text(data) } else { None };
                match text.as_deref().and_then(|frame| canonical::member(frame, "payload")) {
                    Some(payload) => self
                        .session
                        .send_frame(ws::SentFrame::text([r#"{"payload":"#, payload, r#","type":"pong"}"#].concat())),
                    None => send(&self.session, json!({"type":"pong"})),
                }
                Ok(None)
            }
            Some("pong") if object_or_null(payload) => {
                self.pong_deadline = None;
                Ok(None)
            }
            _ => Err(bad_request()),
        }
    }

    async fn process(&mut self) -> Result<(), Close> {
        let interval = Duration::from_secs(self.endpoint.config.ping_interval);
        let mut ping = deadline(interval);
        loop {
            let event = if let Some(event) = self.deferred.pop_front() {
                event
            } else {
                tokio::select! {
                    biased;
                    _ = wait_until(self.pong_deadline) => return Err((1001, PONG_TIMEOUT.into())),
                    _ = wait_until(ping) => {
                        send(&self.session, json!({"type":"ping"}));
                        ping = deadline(interval);
                        if self.pong_deadline.is_none() {
                            self.pong_deadline = deadline(self.endpoint.pong_timeout);
                        }
                        continue;
                    }
                    Some(event) = self.rx.recv() => event,
                }
            };
            match event {
                Event::Input(data, _permit) => {
                    let Some(frame) = self.decode(&data)? else { continue };
                    if frame["type"] == "connection_init" {
                        return Err(duplicate_init());
                    }
                    self.operation(&frame, &data).await?;
                }
                event => self.deliver(event, None)?,
            }
            // Preserve order if another operation ended while this one
            // opened. Its cleanup can pump newer broadcasts too.
            if matches!(self.deferred.front(), Some(Event::Broadcast(..))) {
                continue;
            }
            while let Some((op, terminal)) = self.finishing.pop_front() {
                self.command(None, move |node, session| {
                    node.finish_operation(&session, &op.identifier, op.direct);
                })
                .await?;
                if let Some(frame) = terminal {
                    send(&self.session, frame);
                }
            }
        }
    }

    /// Serialize Node commands per session, but keep delivering other
    /// operations' results while the controller works. Hold an opening
    /// operation's broadcasts until after its initial transmissions.
    async fn command<T: Send + 'static>(
        &mut self,
        opening: Option<&str>,
        work: impl FnOnce(Arc<Node>, Arc<Session>) -> T + Send + 'static,
    ) -> Result<T, Close> {
        let node = self.endpoint.node.clone();
        let session = self.session.clone();
        let started = Instant::now();
        // One client subscribe covers the channel subscribe and execute.
        let prepaid = opening.is_some() && self.endpoint.rate_limited;
        let call = node_call(move || {
            if prepaid {
                session.limits().prepay();
            }
            work(node, session)
        });
        tokio::pin!(call);
        loop {
            tokio::select! {
                result = &mut call => {
                    // The read permit can hold back an incoming pong during RPC.
                    if let Some(due) = self.pong_deadline {
                        self.pong_deadline = due.checked_add(started.elapsed());
                    }
                    return result.map_err(|_| (1011, "Command failed".into()));
                },
                Some(event) = self.rx.recv() => self.deliver(event, opening)?,
            }
        }
    }

    fn credentials(&self, payload: &Value) {
        let valid = |s: &&str| !s.is_empty() && http::HeaderValue::from_str(s).is_ok();
        let auth = payload["Authorization"].as_str().or_else(|| payload["authorization"].as_str()).filter(valid);
        let token = payload["token"].as_str().filter(valid);
        self.session.update_env(&mut |env| {
            let headers = Arc::make_mut(env.headers.get_or_insert_default());
            if let Some(value) = auth {
                headers.entry("authorization".into()).or_insert_with(|| value.into());
            }
            if let Some(token) = token {
                if let Some(key) = &self.endpoint.jwt_header {
                    headers.entry(key.clone()).or_insert_with(|| token.into());
                } else if auth.is_none() {
                    headers.entry("authorization".into()).or_insert_with(|| format!("Bearer {token}"));
                }
            }
        });
    }

    /// Handles the `subscribe` or `complete` frame `data`, decoded as `frame`.
    async fn operation(&mut self, frame: &Value, data: &[u8]) -> Result<(), Close> {
        let id = operation_id(frame)?;
        if frame["type"] == "complete" {
            self.finish(id, None);
            return Ok(());
        }
        let duplicate = self.operations.contains_key(id);
        let admitted =
            !self.endpoint.rate_limited || self.command(None, |node, session| node.admit_operation(&session)).await?;
        let payload = &frame["payload"];
        if !valid_operation(payload) {
            return Err(bad_request());
        }
        if duplicate {
            return Err((4409, format!("Subscriber for {id} already exists")));
        }
        if !admitted {
            self.error(id, "Rate limited");
            return Ok(());
        }
        // Include channels retained for Disconnect after failed cleanup.
        if self.session.subscriptions().channel_count() >= self.endpoint.config.max_subscriptions {
            self.error(id, "Too many active subscriptions");
            return Ok(());
        }

        let ext = &payload["extensions"];
        let direct = ext.get("signedStream").is_some() || ext.get("stream").is_some() || !self.endpoint.rpc;
        let channel = if direct { "$graphql" } else { &self.endpoint.config.channel };
        let generation = self.inbox.start_operation();
        let identifier = json!({"channel":channel,"id":id,"g":generation}).to_string();
        // Defensive guard: each generation produces a distinct channel identifier.
        if self.session.subscriptions().has_channel(&identifier) {
            self.error(id, "Channel cleanup pending");
            return Ok(());
        }
        let op = Operation { identifier: identifier.clone(), direct, generation };
        if direct {
            let Some(stream) = self.endpoint.stream(ext) else {
                self.error(id, "Stream subscription rejected");
                return Ok(());
            };
            if self.command(Some(id), move |node, session| node.subscribe_stream(&session, &identifier, stream)).await?
            {
                self.operations.insert(id.into(), op);
            } else {
                self.error(id, "Stream subscription rejected");
            }
            return Ok(());
        }
        self.operations.insert(id.into(), op);
        let execute = execute_command(data).ok_or_else(bad_request)?;
        for data in [None, Some(MessageData::Json(Value::String(execute)))] {
            let msg = Message {
                command: if data.is_some() { "message" } else { "subscribe" }.into(),
                identifier: identifier.clone(),
                data,
                ..Default::default()
            };
            let result = self
                .command(Some(id), move |node, session| {
                    if msg.data.is_some() { node.perform(&session, &msg) } else { node.subscribe(&session, &msg) }
                })
                .await?;
            let Ok(Some(reply)) = result else {
                self.error(id, "Operation failed");
                break;
            };
            if !self.transmissions(id, &reply) {
                break;
            }
        }
        Ok(())
    }

    fn error(&mut self, id: &str, message: &str) {
        self.finish(id, Some(json!({"id":id,"type":"error","payload":[{"message":message}]})));
    }

    fn transmissions(&mut self, id: &str, reply: &CommandResult) -> bool {
        if reply.status != Status::Success {
            self.error(id, "Operation rejected");
            return false;
        }
        for raw in &reply.transmissions {
            let Some(text) = canonical::encode_plain(raw) else {
                self.error(id, "Invalid operation result");
                return false;
            };
            let mut value = text.as_str();
            if let Some(identifier) = canonical::member(value, "identifier").and_then(canonical::string_content) {
                if identifier != self.operations[id].identifier {
                    continue;
                }
                if canonical::member(value, "type") == Some(r#""reject_subscription""#) {
                    self.error(id, "Operation rejected");
                    return false;
                }
                let Some(message) = canonical::member(value, "message") else { continue };
                value = message;
            }
            if !self.result(id, value) {
                return false;
            }
        }
        true
    }

    fn deliver(&mut self, event: Event, opening: Option<&str>) -> Result<(), Close> {
        let (frame, generation) = match &event {
            Event::Input(..) => {
                self.deferred.push_back(event);
                return Ok(());
            }
            Event::Full => return Err((1013, "Slow client".into())),
            Event::Broadcast(frame, generation, _budget) => (frame, *generation),
        };
        let Some(reply) = frame_text(&frame.payload) else { return Ok(()) };
        let Some(identifier) = canonical::member(&reply, "identifier").and_then(canonical::string_content) else {
            return Ok(());
        };
        let Some(key) = canonical::encode_plain(&identifier) else { return Ok(()) };
        let Some(id) = canonical::member(&key, "id").and_then(canonical::string_content) else { return Ok(()) };
        let id = id.as_ref();
        if opening == Some(id) {
            self.deferred.push_back(event);
            return Ok(());
        }
        let Some(op) = self.operations.get(id).filter(|op| op.identifier == identifier && generation >= op.generation)
        else {
            return Ok(());
        };
        let data = canonical::member(&reply, "message").unwrap_or("null");
        if op.direct {
            send_next(&self.session, id, data);
        } else {
            self.result(id, data);
        }
        Ok(())
    }

    /// Takes an operation's result, JSON text as [`canonical::encode_plain`]
    /// writes it.
    fn result(&mut self, id: &str, value: &str) -> bool {
        let done = canonical::member(value, "more") == Some("false");
        let payload = match canonical::member(value, "result") {
            Some(result) => result.into(),
            None => canonical::without_member(value, "more"),
        };
        // graphql-anycable acknowledges registration with a null data placeholder.
        let data = canonical::member(&payload, "data");
        if data.is_some_and(|data| data != "null") || canonical::member(&payload, "errors").is_some() {
            send_next(&self.session, id, &payload);
        }
        if done {
            self.finish(id, Some(json!({"id":id,"type":"complete"})));
        }
        !done
    }

    // Stop delivery immediately. The command loop drains cleanup before
    // announcing completion or accepting another operation with this ID.
    fn finish(&mut self, id: &str, terminal: Option<Value>) {
        if let Some(op) = self.operations.remove(id) {
            self.finishing.push_back((op, terminal));
        } else if let Some(frame) = terminal {
            send(&self.session, frame);
        }
    }
}

impl Endpoint {
    fn stream(&self, ext: &Value) -> Option<String> {
        let verifier = self.streams.as_ref()?;
        let request = match (ext.get("signedStream"), ext.get("stream")) {
            (Some(Value::String(s)), None) => json!({"signed_stream_name":s}),
            (None, Some(Value::String(s))) => json!({"stream_name":s}),
            _ => return None,
        };
        let (_, stream) = verifier.verified_stream(&request.to_string()).ok()?;
        (!stream.is_empty() && !stream.starts_with('$')).then_some(stream)
    }
}
