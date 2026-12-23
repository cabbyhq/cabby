//! Pusher user authentication (D-251): `pusher:signin`, events sent to a user
//! and the end of a user's connections.
//!
//! A verified sign-in gives the session the user's connection identifiers
//! ([`identifiers`]), which a remote disconnect names, and subscribes it to
//! the user's stream ([`stream`]). The stream carries what Pusher calls the
//! channel `#server-to-user-<user id>`: the name server libraries send events
//! to, and the name pusher-js subscribes to once signed in and expects on the
//! events it hands to `pusher.user`. Only [`crate::node::Node`] subscribes a
//! session to the stream, for a [`UserSubscription`], which only a verified
//! sign-in makes.

use std::sync::Arc;

use cabby_core::common::{
    DisconnectMessage, Message, MessageData, RemoteDisconnectMessage, StreamMessage, StreamMessageMetadata,
    UNAUTHORIZED_REASON,
};
use cabby_core::encoders::SentFrame;
use cabby_core::gojson;
use serde_json::{Value, json};

use super::{
    SUBSCRIPTION_SUCCEEDED_TYPE, Verifier, channel_to_identifier, frame, identifier_to_channel,
    log_authorization_failed, parse_json, take_fields,
};
use crate::node::{DisconnectReason, Executor as NodeExecutor, NodeError, Session};

pub const SIGNIN_TYPE: &str = "pusher:signin";
pub const SIGNIN_SUCCESS_TYPE: &str = "pusher:signin_success";

/// The channel of a user's events is this prefix and the user id. No client
/// subscribes to a stream of such a name ([`is_reserved_stream`]).
pub const USER_CHANNEL_PREFIX: &str = "#server-to-user-";

/// How the streams of user events start. No client subscribes to such a
/// stream by its name, whatever the protocol, and no REST event names one.
/// (NATS reserves the subjects that start with `$`.)
const USER_STREAM_PREFIX: &str = "_cabby_pusher_user:";

/// The command of a [`UserSubscription`], which the node carries out.
pub(crate) const USER_COMMAND: &str = "pusher_user";

/// The payload of `pusher:signin`. A field that is missing or not a string
/// is empty, which no sign-in may have: a malformed sign-in is refused like
/// one that does not verify.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct PusherSigninData {
    /// Whether the message names a channel that is no string. A sign-in needs
    /// none, but such a message is malformed.
    pub invalid_channel: bool,
    pub auth: String,
    pub user_data: String,
}

cabby_core::redacted_debug!(PusherSigninData, show [invalid_channel], hide [auth, user_data]);

impl PusherSigninData {
    /// The [`Message`] of a `pusher:signin` with `channel` and `data`.
    pub(super) fn message(channel: &Value, data: Value) -> Message {
        let invalid_channel = !matches!(channel, Value::Null | Value::String(_));
        let text = |value| if let Value::String(text) = value { text } else { String::new() };
        let [auth, user_data] =
            take_fields(data, "pusher.PusherSigninData", ["auth", "user_data"]).unwrap_or_default().map(text);
        Message {
            command: SIGNIN_TYPE.to_owned(),
            data: Some(MessageData::Typed(Arc::new(Self { invalid_channel, auth, user_data }))),
            ..Default::default()
        }
    }

    /// The user the application signed in on the socket `sid`.
    fn verified_user(&self, verifier: &Verifier, sid: &str) -> Result<User, &'static str> {
        if self.invalid_channel {
            return Err("channel must be a string");
        }
        if self.user_data.is_empty() {
            return Err("user_data is missing");
        }
        if !verifier.verify_user(sid, &self.user_data, &self.auth) {
            return Err("invalid signature");
        }
        User::parse(&self.user_data).ok_or("user_data must be a JSON object with a non-empty string id")
    }
}

/// What Cabby reads of a user's data.
struct User {
    /// A non-empty string, as pusher-js requires.
    id: String,
    info: Option<Value>,
}

impl User {
    fn parse(user_data: &str) -> Option<Self> {
        let Ok(Value::Object(mut user)) = parse_json(user_data.as_bytes()) else { return None };
        match user.remove("id") {
            Some(Value::String(id)) if !id.is_empty() => Some(Self { id, info: user.remove("user_info") }),
            _ => None,
        }
    }

    /// The user as the `channel_data` of a presence channel.
    fn member(self) -> String {
        gojson::to_string(&json!({ "user_id": self.id, "user_info": self.info }))
    }
}

/// What a session keeps of the user it is signed in as.
pub(crate) struct SignedIn {
    /// The member it is on the presence channels it subscribes to without
    /// `channel_data`.
    pub(crate) member: String,
    /// Whether pusher-js has yet to subscribe to the user's channel, which
    /// the sign-in did already: that costs nothing.
    pub(crate) unconfirmed: bool,
}

/// The channel of the events sent to the user `id`.
pub(super) fn channel(id: &str) -> String {
    format!("{USER_CHANNEL_PREFIX}{id}")
}

/// The stream of the events sent to the user `id`: a hash of the id, so that
/// every pub/sub carries it, whatever its characters and length.
pub(crate) fn stream(id: &str) -> String {
    format!("{USER_STREAM_PREFIX}{}", cabby_core::broker::revocation_key(id))
}

/// Whether `stream` carries user events: only a verified sign-in subscribes
/// to it.
pub(crate) fn is_user_stream(stream: &str) -> bool {
    stream.starts_with(USER_STREAM_PREFIX)
}

/// Whether no client may subscribe to `stream` by its name, whatever the
/// protocol: that of a user's events, or one named as a user's channel.
pub(crate) fn is_reserved_stream(stream: &str) -> bool {
    is_user_stream(stream) || stream.starts_with(USER_CHANNEL_PREFIX)
}

/// Whether an event may not name `channel`: a user's stream, or the channel
/// of a user without an id.
pub(crate) fn is_invalid_target(channel: &str) -> bool {
    is_user_stream(channel) || channel == USER_CHANNEL_PREFIX
}

/// Keeps `msg` out of the history if it is for a user, whoever published it.
pub(crate) fn keep_no_history(msg: &mut StreamMessage) {
    if is_reserved_stream(&msg.stream) {
        msg.meta.get_or_insert_default().transient = true;
    }
}

/// Whether a frame may show a sign-in or its answer, which no log record
/// does. An escaped event name counts, so any escaped character does.
pub(crate) fn may_show_sign_in(frame: &[u8]) -> bool {
    let contains = |text: &[u8]| frame.windows(text.len()).any(|part| part == text);
    contains(SIGNIN_TYPE.as_bytes()) || contains(br"\u")
}

/// Where an event for `channel` is published, and its metadata. A user's
/// events are kept in no history: no client may ask for it.
pub(crate) fn publication(channel: &str, exclude_socket: &str) -> (String, Option<StreamMessageMetadata>) {
    let user = channel.strip_prefix(USER_CHANNEL_PREFIX);
    let meta = (user.is_some() || !exclude_socket.is_empty()).then(|| StreamMessageMetadata {
        exclude_socket: exclude_socket.to_owned(),
        transient: user.is_some(),
        ..Default::default()
    });
    (user.map_or_else(|| channel.to_owned(), stream), meta)
}

/// The connection identifiers of the sessions signed in as the user `id`. The
/// key is no name an application gives an Action Cable identifier.
pub(super) fn identifiers(id: &str) -> String {
    gojson::to_string(&json!({ "$pusher_user": id }))
}

/// Whether connection `identifiers` are those of a signed-in user.
pub(crate) fn is_signed_in(identifiers: &str) -> bool {
    identifiers.starts_with(r#"{"$pusher_user":"#)
}

/// The remote command that ends the connections of the user `id`, as an
/// application broadcasts it.
pub(super) fn disconnect_command(id: &str) -> Vec<u8> {
    let payload = json!({ "identifier": identifiers(id), "reconnect": false });
    gojson::to_vec(&json!({ "command": "disconnect", "payload": payload }))
}

/// The payload of the remote disconnect `msg` of a user, asked for at `at`
/// (unix microseconds), for the other nodes: one that it reaches late
/// leaves the connections made since alone ([`asked_at`]).
pub(crate) fn dated(msg: &RemoteDisconnectMessage, at: i64) -> String {
    gojson::to_string(&json!({ "identifier": msg.identifier, "reconnect": msg.reconnect, "at": at }))
}

/// When a user's connections were asked to end, for a `payload` made by
/// [`dated`].
pub(crate) fn asked_at(msg: &RemoteDisconnectMessage, payload: &str) -> Option<i64> {
    if !is_signed_in(&msg.identifier) {
        return None;
    }
    parse_json(payload.as_bytes()).ok()?.get("at")?.as_i64()
}

/// A session's subscription to the events of the user it is signed in as:
/// the data of a [`USER_COMMAND`], whose identifier is that of the user's
/// channel.
pub(crate) struct UserSubscription {
    /// The user's connection identifiers.
    pub(crate) identifiers: String,
    pub(crate) stream: String,
    /// The member that a sign-in makes the session on presence channels;
    /// `None` for a subscription of a session signed in already.
    pub(crate) member: Option<String>,
    /// What the client gets once subscribed.
    pub(crate) reply: SentFrame,
}

impl UserSubscription {
    pub(crate) fn message(id: &str, member: Option<String>, reply: SentFrame) -> Message {
        let subscription = Self { identifiers: identifiers(id), stream: stream(id), member, reply };
        Message {
            command: USER_COMMAND.to_owned(),
            identifier: channel_to_identifier(&channel(id)),
            data: Some(MessageData::Typed(Arc::new(subscription))),
            ..Default::default()
        }
    }

    /// The subscription `msg` carries; none for one a client made up.
    pub(crate) fn of(msg: &Message) -> Option<&Self> {
        msg.data.as_ref()?.downcast_ref()
    }
}

/// Tells the client of `session` why it is not signed in, and closes the
/// connection with 4009. Without an answer pusher-js would wait for one for
/// good, and on 4009 it does not reconnect.
pub(crate) fn refuse(session: &Arc<Session>, why: &str) {
    log_authorization_failed(&session.get_id(), why);
    session.note_disconnect_reason(DisconnectReason::AuthFailed);
    let reason = format!("Connection is unauthorized: {why}");
    session.disconnect_with_message(&DisconnectMessage::new(&reason, false), UNAUTHORIZED_REASON);
}

/// Signs `session` in, or refuses it ([`refuse`]). A connection has one
/// user: signing in again as the same user is confirmed again, and as
/// another one is refused.
pub(super) fn sign_in(
    app: &dyn NodeExecutor,
    verifier: &Verifier,
    session: &Arc<Session>,
    data: &PusherSigninData,
) -> Result<(), NodeError> {
    let current = session.get_identifiers();
    let user = match data.verified_user(verifier, &session.get_id()) {
        Ok(user) if is_signed_in(&current) && current != identifiers(&user.id) => {
            Err("already signed in as another user")
        }
        user => user,
    };
    match user {
        Ok(user) => {
            let id = user.id.clone();
            let reply = success_frame(&data.user_data);
            app.handle_command(session, &UserSubscription::message(&id, Some(user.member()), reply))
        }
        Err(why) => {
            refuse(session, why);
            Ok(())
        }
    }
}

/// `pusher:signin_success`, with the user's data as the application signed it.
fn success_frame(user_data: &str) -> SentFrame {
    frame(SIGNIN_SUCCESS_TYPE, Some(gojson::to_string(&json!({ "user_data": user_data }))), "")
}

/// The command for a client that subscribes to the channel of the user it is
/// signed in as, which pusher-js does after each sign-in: it is confirmed.
/// `None` for any other channel; the controller refuses other users'.
pub(super) fn own_channel(session: &Session, identifier: &str) -> Option<Message> {
    let channel = identifier_to_channel(identifier).ok()?;
    let id = channel.strip_prefix(USER_CHANNEL_PREFIX)?;
    let reply = || frame(SUBSCRIPTION_SUCCEEDED_TYPE, Some("{}"), &channel);
    (session.get_identifiers() == identifiers(id)).then(|| UserSubscription::message(id, None, reply()))
}
