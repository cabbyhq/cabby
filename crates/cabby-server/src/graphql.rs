//! GraphQL over WebSocket (D-249). A single task owns the operations on
//! each socket. Node commands run on the command pool, including cleanup.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use cabby_core::common::{CommandResult, Message, MessageData, Status};
use cabby_core::streams::StreamsController;
use cabby_core::toml_config::toml_quote;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::cli::session_options::headers_extractor;
use crate::node::{self, AuthOption, Connection, DisconnectReason, Node, Session, SessionOption};
use crate::sse::node_call;
use crate::{server, ws};

mod transport;
use transport::{Event, Inbox};
#[cfg(test)]
mod tests;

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
            "enabled = {}\npath = {}\nchannel = {}\ninit_timeout = {}\nping_interval = {}\nmax_subscriptions = {}\n\n",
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
                conn.close(4406, "Subprotocol not acceptable");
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
            let client = Client { endpoint: endpoint.clone(), session, operations: HashMap::new() };
            runtime.spawn(async move {
                client.serve(inbox, rx).await;
                callback();
            });
            Ok(())
        }),
    )
}

struct Client {
    endpoint: Arc<Endpoint>,
    session: Arc<Session>,
    operations: HashMap<String, Operation>,
}

struct Operation {
    identifier: String,
    direct: bool,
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

impl Client {
    async fn serve(mut self, inbox: Arc<Inbox>, mut rx: mpsc::Receiver<Event>) {
        let session = self.session.clone();
        let closed = session.close_context();
        let shutdown = self.endpoint.shutdown.clone();
        let outcome = tokio::select! {
            biased;
            _ = closed.cancelled() => return,
            _ = shutdown.cancelled() => (1001, "Server restart".into()),
            _ = inbox.ended.cancelled() => (1000, String::new()),
            _ = inbox.full.cancelled() => (1013, "Slow client".into()),
            Err(close) = self.run(&mut rx) => close,
        };
        let (code, reason) = outcome;
        let _ = node_call(move || {
            if session.is_closed() {
                return;
            }
            let why = match code {
                4403 => Some(DisconnectReason::AuthFailed),
                1001 => Some(DisconnectReason::ServerRestart),
                1013 => Some(DisconnectReason::TooSlow),
                4400 => Some(DisconnectReason::InvalidFrame),
                1000 => inbox.failure.get().copied(),
                _ => None,
            };
            if let Some(why) = why {
                session.note_disconnect_reason(why);
            }
            session.disconnect(&reason, code);
        })
        .await;
    }

    async fn run(&mut self, rx: &mut mpsc::Receiver<Event>) -> Result<(), Close> {
        let timeout = Duration::from_secs(self.endpoint.config.init_timeout);
        let init = tokio::time::timeout(timeout, self.wait_init(rx))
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
            another = self.wait_init(rx) => {
                another?;
                return Err(duplicate_init());
            }
        }
        send(&self.session, json!({"type":"connection_ack"}));

        if self.endpoint.config.ping_interval == 0 {
            return self.process(rx).await;
        }
        let interval = Duration::from_secs(self.endpoint.config.ping_interval);
        let session = self.session.clone();
        let process = self.process(rx);
        tokio::pin!(process);
        loop {
            tokio::select! {
                result = &mut process => return result,
                _ = tokio::time::sleep(interval) => send(&session, json!({"type":"ping"})),
            }
        }
    }

    /// Read until a non-keepalive message arrives. No operation exists yet.
    async fn wait_init(&self, rx: &mut mpsc::Receiver<Event>) -> Result<Value, Close> {
        while let Some(event) = rx.recv().await {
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

    fn decode(&self, data: &[u8]) -> Result<Option<Value>, Close> {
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
                let mut pong = json!({"type":"pong"});
                if payload.is_object() {
                    pong["payload"] = payload.clone();
                }
                send(&self.session, pong);
                Ok(None)
            }
            Some("pong") if object_or_null(payload) => Ok(None),
            _ => Err(bad_request()),
        }
    }

    async fn process(&mut self, rx: &mut mpsc::Receiver<Event>) -> Result<(), Close> {
        while let Some(event) = rx.recv().await {
            match event {
                Event::Broadcast(frame, _budget) => self.broadcast(&frame.payload).await,
                Event::Input(data, _permit) => {
                    let Some(frame) = self.decode(&data)? else { continue };
                    if frame["type"] == "connection_init" {
                        return Err(duplicate_init());
                    }
                    self.operation(&frame).await?;
                }
            }
        }
        Err((1000, String::new()))
    }

    fn credentials(&self, payload: &Value) {
        let valid = |s: &&str| !s.is_empty() && http::HeaderValue::from_str(s).is_ok();
        let auth = payload["Authorization"].as_str().or_else(|| payload["authorization"].as_str()).filter(valid);
        let token = payload["token"].as_str().filter(valid);
        self.session.update_env(&mut |env| {
            let headers = env.headers.get_or_insert_default();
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

    async fn operation(&mut self, frame: &Value) -> Result<(), Close> {
        let id = operation_id(frame)?;
        if frame["type"] == "complete" {
            self.finish(id).await;
            return Ok(());
        }
        let payload = &frame["payload"];
        if !valid_operation(payload) {
            return Err(bad_request());
        }
        if self.operations.contains_key(id) {
            return Err((4409, format!("Subscriber for {id} already exists")));
        }
        if self.operations.len() >= self.endpoint.config.max_subscriptions {
            self.error(id, "Too many active subscriptions");
            return Ok(());
        }

        let ext = &payload["extensions"];
        if ext.get("signedStream").is_some() || ext.get("stream").is_some() || !self.endpoint.rpc {
            let Some(stream) = self.endpoint.stream(ext) else {
                self.error(id, "Stream subscription rejected");
                return Ok(());
            };
            let identifier = json!({"channel":"$graphql","id":id}).to_string();
            let op = Operation { identifier: identifier.clone(), direct: true };
            let node = self.endpoint.node.clone();
            let session = self.session.clone();
            if node_call(move || node.subscribe_stream(&session, &identifier, stream)).await.unwrap_or(false) {
                self.operations.insert(id.into(), op);
            } else {
                self.error(id, "Stream subscription rejected");
            }
            return Ok(());
        }
        let identifier = json!({"channel":self.endpoint.config.channel,"id":id}).to_string();
        self.operations.insert(id.into(), Operation { identifier: identifier.clone(), direct: false });
        let mut execute = json!({"action":"execute","query":payload["query"]});
        for key in ["variables", "operationName", "extensions"] {
            if let Some(value) = payload.get(key) {
                execute[key] = value.clone();
            }
        }
        for data in [None, Some(MessageData::Json(Value::String(execute.to_string())))] {
            let node = self.endpoint.node.clone();
            let session = self.session.clone();
            let msg = Message {
                command: if data.is_some() { "message" } else { "subscribe" }.into(),
                identifier: identifier.clone(),
                data,
                ..Default::default()
            };
            let result = node_call(move || {
                if msg.data.is_some() { node.perform(&session, &msg) } else { node.subscribe(&session, &msg) }
            })
            .await;
            let Ok(Ok(Some(reply))) = result else {
                self.error(id, "Operation failed");
                self.finish(id).await;
                break;
            };
            if !self.transmissions(id, &reply).await {
                break;
            }
        }
        Ok(())
    }

    fn error(&self, id: &str, message: &str) {
        send(&self.session, json!({"id":id,"type":"error","payload":[{"message":message}]}));
    }

    async fn transmissions(&mut self, id: &str, reply: &CommandResult) -> bool {
        if reply.status != Status::Success {
            self.error(id, "Operation rejected");
            self.finish(id).await;
            return false;
        }
        for raw in &reply.transmissions {
            let Ok(mut value) = serde_json::from_str::<Value>(raw) else {
                self.error(id, "Invalid operation result");
                self.finish(id).await;
                return false;
            };
            if let Some(identifier) = value["identifier"].as_str() {
                if identifier != self.operations[id].identifier {
                    continue;
                }
                if value["type"] == "reject_subscription" {
                    self.error(id, "Operation rejected");
                    self.finish(id).await;
                    return false;
                }
                if value.get("message").is_none() {
                    continue;
                }
                value = value["message"].take();
            }
            if !self.result(id, value).await {
                return false;
            }
        }
        true
    }

    async fn broadcast(&mut self, raw: &[u8]) {
        let Ok(mut reply) = serde_json::from_slice::<Value>(raw) else { return };
        let Some(identifier) = reply["identifier"].as_str() else { return };
        let Ok(key) = serde_json::from_str::<Value>(identifier) else { return };
        let Some(id) = key["id"].as_str() else { return };
        let Some(op) = self.operations.get(id).filter(|op| op.identifier == identifier) else { return };
        let data = reply["message"].take();
        if op.direct {
            send(&self.session, json!({"id":id,"type":"next","payload":data}));
        } else {
            self.result(id, data).await;
        }
    }

    async fn result(&mut self, id: &str, mut value: Value) -> bool {
        let done = value["more"] == false;
        if let Some(fields) = value.as_object_mut() {
            fields.remove("more");
        }
        if value.get("result").is_some() {
            value = value["result"].take();
        } else if done && value.as_object().is_some_and(|fields| fields.is_empty()) {
            value = Value::Null;
        }
        if !value.is_null() {
            send(&self.session, json!({"id":id,"type":"next","payload":value}));
        }
        if done {
            send(&self.session, json!({"id":id,"type":"complete"}));
            self.finish(id).await;
        }
        !done
    }

    async fn finish(&mut self, id: &str) {
        let Some(op) = self.operations.remove(id) else { return };
        let node = self.endpoint.node.clone();
        let session = self.session.clone();
        let _ = node_call(move || {
            if !op.direct && session.subscriptions().has_channel(&op.identifier) {
                let msg =
                    Message { command: "unsubscribe".into(), identifier: op.identifier.clone(), ..Default::default() };
                let _ = node.unsubscribe(&session, &msg);
            }
            node.release_channel(&session, &op.identifier);
        })
        .await;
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
