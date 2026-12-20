//! Exercise negotiation, the command reader, session cache and hub over real sockets.

use std::net::{SocketAddr, TcpStream};

use cabby_core::broker::{Broker, Memory, SystemClock};
use cabby_core::common::{
    CommandResult, ConnectResult, Controller, ControllerError, DisconnectMessage, Outcome, SessionEnv, Status,
    StreamMessage, StringMap, WHISPER_STREAM_STATE, confirmation_message,
};
use cabby_core::encoders::{decode_protobuf_reply, msgpack};
use cabby_core::pubsub::LegacySubscriber;
use serde_json::{Value, json};
use tungstenite::{ClientRequestBuilder, Message, WebSocket};

use super::*;
use crate::node::NodeOption;
use crate::node::test_support::wait_until;
use crate::rpc::Context;
use crate::server::HttpServer;
use crate::server::tests::support::{connect, start};

use std::sync::Mutex;

struct App {
    urls: Mutex<Vec<String>>,
}

impl App {
    fn new() -> Self {
        Self { urls: Mutex::new(Vec::new()) }
    }
}

impl Controller for App {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }

    fn authenticate(&self, sid: &str, env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        if let Some(env) = env {
            self.urls.lock().unwrap().push(env.url.to_string());
        }
        Outcome {
            result: Some(ConnectResult {
                status: Status::Success,
                identifier: "user".into(),
                transmissions: vec![json!({"type":"welcome","sid":sid}).to_string()],
                ..Default::default()
            }),
            error: None,
        }
    }

    fn subscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, id: &str) -> Outcome<CommandResult> {
        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                streams: vec![id.into()],
                istate: Some(StringMap::from([(WHISPER_STREAM_STATE.into(), id.into())])),
                transmissions: vec![confirmation_message(id)],
                ..Default::default()
            }),
            error: None,
        }
    }

    fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, id: &str, data: &str) -> Outcome<CommandResult> {
        let message: Value = serde_json::from_str(data).unwrap();
        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                transmissions: vec![json!({"identifier":id,"message":message}).to_string()],
                ..Default::default()
            }),
            error: None,
        }
    }

    fn unsubscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: Some(CommandResult { status: Status::Success, ..Default::default() }), error: None }
    }

    fn disconnect(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &[String]) -> Result<(), ControllerError> {
        Ok(())
    }
}

struct Rig {
    app: Arc<App>,
    node: Arc<Node>,
    broker: Arc<Memory>,
    server: Arc<HttpServer>,
    addr: SocketAddr,
}

impl Rig {
    fn new() -> Self {
        Self::with_max_message_size(None)
    }

    fn with_max_message_size(max_message_size: Option<i64>) -> Self {
        let mut config = Config::new();
        // Trigger pings explicitly so they never race the expected replies.
        config.app.ping_interval = 0;
        if let Some(limit) = max_message_size {
            config.ws.max_message_size = limit;
        }
        let app = Arc::new(App::new());
        let node = Node::new(config.app.clone(), vec![NodeOption::Controller(app.clone())]);
        let subscriber = Arc::new(LegacySubscriber::new(node.weak_subscriber_handler()));
        let broker =
            Arc::new(Memory::new(Some(subscriber), Some(node.weak_presenter()), &config.broker, Arc::new(SystemClock)));
        broker.set_epoch("e");
        broker.start().unwrap();
        node.set_broker(broker.clone());
        node.start().unwrap();
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler("/cable", default_websocket_handler(node.clone(), &config));
        let addr = start(&server);
        Self { app, node, broker, server, addr }
    }

    fn client(&self, offered: &str, protocol: &'static str, query: &str) -> Client {
        let uri = format!("ws://{}/cable{query}", self.addr).parse().unwrap();
        let req = ClientRequestBuilder::new(uri).with_header("Sec-WebSocket-Protocol", offered);
        let (ws, response) = tungstenite::client(req, connect(self.addr)).unwrap();
        assert_eq!(response.headers()["Sec-WebSocket-Protocol"], protocol);
        Client { ws, protocol }
    }

    fn broadcast(&self, n: u64) {
        self.broker
            .handle_broadcast(&StreamMessage {
                stream: "room".into(),
                data: json!({"n":n}).to_string(),
                ..Default::default()
            })
            .unwrap();
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.server.shutdown();
        self.node.shutdown(&Context::default().with_timeout(Duration::from_secs(5))).unwrap();
    }
}

struct Client {
    ws: WebSocket<TcpStream>,
    protocol: &'static str,
}

impl Client {
    fn read(&mut self) -> Value {
        match (self.protocol, self.ws.read().unwrap()) {
            (ACTION_CABLE_V1_JSON | ACTION_CABLE_V1_EXT_JSON, Message::Text(text)) => {
                serde_json::from_str(&text).unwrap()
            }
            (ACTION_CABLE_V1_MSGPACK | ACTION_CABLE_V1_EXT_MSGPACK, Message::Binary(bytes)) => {
                msgpack::decode(&bytes).unwrap()
            }
            (ACTION_CABLE_V1_PROTOBUF | ACTION_CABLE_V1_EXT_PROTOBUF, Message::Binary(bytes)) => {
                let reply = decode_protobuf_reply(&bytes, self.protocol == ACTION_CABLE_V1_EXT_PROTOBUF).unwrap();
                serde_json::to_value(reply).unwrap()
            }
            (protocol, frame) => panic!("unexpected {protocol} frame: {frame:?}"),
        }
    }

    // Independent client command bytes from @anycable/protobuf-encoder.
    fn command(&mut self, value: Value, protobuf: &[u8]) {
        let frame = match self.protocol {
            ACTION_CABLE_V1_JSON | ACTION_CABLE_V1_EXT_JSON => Message::Text(value.to_string().into()),
            ACTION_CABLE_V1_MSGPACK | ACTION_CABLE_V1_EXT_MSGPACK => {
                Message::Binary(msgpack::encode(&value).unwrap().into())
            }
            _ => Message::Binary(protobuf.to_vec().into()),
        };
        self.ws.send(frame).unwrap();
    }

    fn subscribe(&mut self) -> Value {
        let welcome = self.read();
        assert_eq!(welcome["type"], "welcome");
        self.command(json!({"command":"subscribe","identifier":"room"}), b"\x10\x01\x1a\x04room");
        assert_eq!(self.read(), json!({"type":"confirm_subscription","identifier":"room"}));
        welcome
    }

    fn broadcast(&mut self, n: u64) {
        let reply = self.read();
        assert_eq!(reply["identifier"], "room");
        assert_eq!(reply["message"], json!({"n":n}));
        if self.protocol == ACTION_CABLE_V1_PROTOBUF {
            assert!(reply.get("stream_id").is_none());
        } else {
            assert_eq!(reply["stream_id"], "room");
            assert_eq!(reply["epoch"], "e");
            assert_eq!(reply["offset"], n);
        }
    }
}

#[test]
fn mixed_clients_share_a_stream_with_separate_frames() {
    let rig = Rig::new();
    let offered = action_cable_protocols().into_iter().rev().collect::<Vec<_>>().join(", ");
    let mut clients = vec![rig.client(&offered, ACTION_CABLE_V1_JSON, "")];
    for protocol in
        [ACTION_CABLE_V1_MSGPACK, ACTION_CABLE_V1_EXT_MSGPACK, ACTION_CABLE_V1_PROTOBUF, ACTION_CABLE_V1_EXT_PROTOBUF]
    {
        clients.push(rig.client(protocol, protocol, ""));
    }
    for client in &mut clients {
        client.subscribe();
        client.command(
            json!({"command":"message","identifier":"room","data":"{\"x\":1}"}),
            b"\x10\x03\x1a\x04room\x22\x07{\"x\":1}",
        );
        assert_eq!(client.read(), json!({"identifier":"room","message":{"x":1}}));
    }
    rig.broadcast(1);
    for client in &mut clients {
        client.broadcast(1);
    }
    for session in rig.node.hub().sessions() {
        session.send_ping();
    }
    for client in &mut clients {
        let ping = client.read();
        assert_eq!(ping["type"], "ping");
        assert!(ping["message"].as_u64().unwrap() > 0);
        client.command(json!({"command":"pong"}), b"\x10\x05");
    }
    for session in rig.node.hub().sessions() {
        session.disconnect_with_message(&DisconnectMessage::new("remote", true), "remote");
    }
    for client in &mut clients {
        assert_eq!(client.read(), json!({"type":"disconnect","reason":"remote","reconnect":true}));
        assert!(matches!(client.ws.read().unwrap(), Message::Close(_)));
    }
}

#[test]
fn signed_restore_history_and_whispers() {
    for protocol in [ACTION_CABLE_V1_EXT_MSGPACK, ACTION_CABLE_V1_EXT_PROTOBUF] {
        let rig = Rig::new();
        let mut first = rig.client(protocol, protocol, "");
        let welcome = first.subscribe();
        let sid = welcome["sid"].as_str().unwrap();
        let (id, token) = sid.split_once("--").expect("signed welcome");
        assert!(!id.is_empty() && !token.is_empty());
        rig.broadcast(1);
        first.broadcast(1);
        first.ws.close(None).unwrap();
        drop(first);
        wait_until("closed session detached", || rig.node.hub().sessions().is_empty());
        rig.broadcast(2);

        let mut restored = rig.client(protocol, protocol, &format!("?sid={sid}"));
        let welcome = restored.read();
        assert_eq!(welcome["type"], "welcome");
        assert_eq!(welcome["restored"], true);
        assert_eq!(welcome["restored_ids"], json!(["room"]));
        assert!(welcome["sid"].as_str().unwrap().contains("--"));
        assert_ne!(welcome["sid"], sid);
        restored.command(
            json!({"command":"history","identifier":"room","history":{"streams":{"room":{"epoch":"e","offset":1}}}}),
            b"\x10\x04\x1a\x04room\x42\x0f\x12\x0d\x0a\x04room\x12\x05\x12\x01e\x18\x01",
        );
        restored.broadcast(2);
        assert_eq!(restored.read(), json!({"type":"confirm_history","identifier":"room"}));

        let mut peer = rig.client(protocol, protocol, "");
        peer.subscribe();
        restored.command(
            json!({"command":"whisper","identifier":"room","data":{"text":"hi"}}),
            b"\x10\x06\x1a\x04room\x22\x0d{\"text\":\"hi\"}",
        );
        assert_eq!(peer.read(), json!({"identifier":"room","message":{"text":"hi"}}));
        // No echo and no history offset consumed by a whisper.
        rig.broadcast(3);
        restored.broadcast(3);
        peer.broadcast(3);
    }
}

#[test]
fn deviation_d244_binary_frames_enforce_discard_size_and_restore_redaction() {
    for (protocol, invalid) in
        [(ACTION_CABLE_V1_EXT_MSGPACK, &b"\xc1"[..]), (ACTION_CABLE_V1_EXT_PROTOBUF, &b"\x10\x80"[..])]
    {
        // 1. D-238 restore token redaction from RPC env URL on binary -ext- protocols.
        let rig = Rig::with_max_message_size(Some(64));
        let mut client = rig.client(protocol, protocol, "?sid=old--secret_tok");
        let welcome = client.read();
        assert_eq!(welcome["type"], "welcome");
        let urls = rig.app.urls.lock().unwrap().clone();
        assert!(urls.iter().all(|u| !u.contains("secret_tok")), "restore token leaked in RPC env: {urls:?}");

        // 2. D-074 discarding after an undecodable binary frame: subsequent valid subscribe is ignored.
        client.ws.send(Message::Binary(invalid.to_vec().into())).unwrap();
        client.command(json!({"command":"subscribe","identifier":"room"}), b"\x10\x01\x1a\x04room");
        client.ws.get_mut().set_read_timeout(Some(Duration::from_millis(150))).unwrap();
        assert!(client.ws.read().is_err(), "session must discard commands after an undecodable binary frame");
        client.ws.get_mut().set_read_timeout(Some(Duration::from_secs(5))).unwrap();

        // 3. --max_message_size closes oversized binary frames with 1009 (MessageTooBig).
        let mut oversized = rig.client(protocol, protocol, "");
        assert_eq!(oversized.read()["type"], "welcome");
        oversized.ws.send(Message::Binary(vec![b'x'; 128].into())).unwrap();
        let closed = loop {
            match oversized.ws.read() {
                Ok(Message::Close(frame)) => break frame.map(|f| u16::from(f.code)),
                Ok(_) => continue,
                Err(_) => break None,
            }
        };
        assert_eq!(closed, Some(1009), "oversized binary frame should close with 1009");
    }
}
