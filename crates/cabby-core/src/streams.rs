//! Direct stream subscriptions without channels (upstream package `streams`):
//! signed/public pub/sub streams, Turbo Streams and CableReady.

use crate::common::{
    self, CommandResult, ConnectResult, Controller, ControllerError, Outcome, SessionEnv, Status, StringMap,
};
use crate::gojson;
use crate::logger::{LogValuer, Logger};
use crate::utils::MessageVerifier;

/// Invalid TOML or a type mismatch while decoding a config.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ConfigError {
    pub message: String,
}

/// The value of `turbo_secret` or `cable_ready_secret` that turns that key
/// off (compared exactly): Cabby handles those names and rejects every one.
pub const KEY_OFF: &str = "none";

/// Streams settings (upstream `streams.Config`).
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Config {
    /// Key used to sign and verify streams.
    pub secret: String,
    /// Allow public (unsigned) streams.
    pub public: bool,
    pub whisper: bool,
    /// Turn off whispers on both public and signed pub/sub streams.
    pub no_whisper: bool,
    pub presence: bool,
    /// Channel name used for direct pub/sub.
    pub pubsub_channel: String,
    pub turbo: bool,
    pub turbo_secret: String,
    pub cable_ready: bool,
    pub cable_ready_secret: String,
    /// Prefixes of the names public (unsigned) streams refuse (Cabby; not a
    /// configuration key): the names another endpoint authorizes, such as
    /// Pusher's private and presence channels when it is mounted.
    pub refused_public_prefixes: Vec<String>,
}

crate::redacted_debug!(
    Config,
    show [
        public, whisper, no_whisper, presence, pubsub_channel, turbo, cable_ready,
        refused_public_prefixes
    ],
    hide [secret, turbo_secret, cable_ready_secret]
);

crate::toml_section!(Config, "streams.Config" {
    "secret" => secret,
    "public" => public,
    "whisper" => whisper,
    "no_whisper" => no_whisper,
    "presence" => presence,
    "pubsub_channel" => pubsub_channel,
    "turbo" => turbo,
    "turbo_secret" => turbo_secret,
    "cable_ready" => cable_ready,
    "cable_ready_secret" => cable_ready_secret,
});

impl Config {
    /// Upstream `NewConfig()`.
    pub fn new() -> Self {
        Self { pubsub_channel: "$pubsub".to_owned(), presence: true, ..Default::default() }
    }

    /// The key Turbo Streams names are verified with, when Cabby handles
    /// them: `turbo_secret`, else `secret`; `None` when neither is set. A
    /// `turbo_secret` of [`KEY_OFF`] is an empty key, which rejects every name
    /// (no fallback to `secret`).
    pub fn turbo_key(&self) -> Option<&str> {
        signed_key(&self.turbo_secret, &self.secret)
    }

    /// [`Config::turbo_key`] for CableReady names (`cable_ready_secret`).
    pub fn cable_ready_key(&self) -> Option<&str> {
        signed_key(&self.cable_ready_secret, &self.secret)
    }

    /// The startup warning, one line, when Turbo Streams or CableReady names
    /// are verified with the `$pubsub` key while signed `$pubsub` streams
    /// give presence or whispers: one of those names is then also a `$pubsub`
    /// signed name, which gives them on its stream. `None` otherwise.
    pub fn shared_key_warning(&self) -> Option<String> {
        let whispers = self.whisper && !self.no_whisper;
        if self.pubsub_channel.is_empty() || self.secret.is_empty() || !(self.presence || whispers) {
            return None;
        }
        let shared = |on: bool, key: Option<&str>| on && key == Some(self.secret.as_str());
        let (names, settings, own) =
            match (shared(self.turbo, self.turbo_key()), shared(self.cable_ready, self.cable_ready_key())) {
                (false, false) => return None,
                (true, false) => ("Turbo Streams", "--turbo_streams_secret", "a key of its own"),
                (false, true) => ("CableReady", "--cable_ready_secret", "a key of its own"),
                (true, true) => (
                    "Turbo Streams and CableReady",
                    "--turbo_streams_secret and --cable_ready_secret",
                    "keys of their own",
                ),
            };
        let gives = match (self.presence, whispers) {
            (true, true) => "presence and whispers",
            (true, false) => "presence",
            _ => "whispers",
        };
        Some(format!(
            "{names} signed names are also accepted by {} (the same key verifies them), where they give {gives} on their stream; set {settings} to {own}",
            self.pubsub_channel
        ))
    }

    pub fn to_toml(&self) -> String {
        fn flag(out: &mut String, comment: &str, key: &str, on: bool) {
            out.push_str(comment);
            out.push_str(if on { "" } else { "# " });
            out.push_str(key);
            out.push_str(" = true\n");
        }
        fn secret(out: &mut String, comment: &str, key: &str, value: &str) {
            out.push_str(comment);
            if value.is_empty() {
                out.push_str(&format!("# {key} = \"\"\n"));
            } else {
                out.push_str(&format!("{key} = {}\n", crate::toml_config::toml_quote(value)));
            }
        }

        let mut out = String::new();
        secret(&mut out, "# Secret key used to sign and verify pub/sub streams\n", "secret", &self.secret);
        flag(&mut out, "# Enable public (unsigned) streams\n", "public", self.public);
        flag(&mut out, "# Enable whispering support for pub/sub streams\n", "whisper", self.whisper);
        flag(
            &mut out,
            "# Disable whispering for all pub/sub streams (including public ones)\n",
            "no_whisper",
            self.no_whisper,
        );
        // On by default: written as set, so that `false` loads back.
        out.push_str(&format!("# Enable presence support for pub/sub streams\npresence = {}\n", self.presence));
        out.push_str("# Name of the channel used for pub/sub\n");
        out.push_str(&format!("pubsub_channel = {}\n", crate::toml_config::toml_quote(&self.pubsub_channel)));
        flag(&mut out, "# Enable Turbo Streams support\n", "turbo", self.turbo);
        secret(&mut out, "# Custom secret key used to verify Turbo Streams\n", "turbo_secret", &self.turbo_secret);
        flag(&mut out, "# Enable CableReady support\n", "cable_ready", self.cable_ready);
        secret(
            &mut out,
            "# Custom secret key used to verify CableReady streams\n",
            "cable_ready_secret",
            &self.cable_ready_secret,
        );
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`).
    pub fn merge_toml(&mut self, toml: &str) -> Result<(), ConfigError> {
        crate::toml_config::decode(self, toml).map_err(|e| ConfigError { message: e.0 })?;
        Ok(())
    }
}

/// A channel's own key, else the fallback; [`KEY_OFF`] is an empty key.
fn signed_key<'a>(own: &'a str, fallback: &'a str) -> Option<&'a str> {
    match own {
        KEY_OFF => Some(""),
        "" => (!fallback.is_empty()).then_some(fallback),
        key => Some(key),
    }
}

/// A resolved subscription request (upstream `streams.SubscribeRequest`;
/// `whisper` and `presence` are unexported upstream and set by resolvers).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SubscribeRequest {
    pub stream_name: String,
    pub signed_stream_name: String,
    pub whisper: bool,
    pub presence: bool,
}

impl SubscribeRequest {
    pub fn is_present(&self) -> bool {
        !self.stream_name.is_empty() || !self.signed_stream_name.is_empty()
    }
}

/// Turns a channel identifier into a subscription request (upstream `StreamResolver`).
pub type StreamResolver = Box<dyn Fn(&str) -> Result<SubscribeRequest, ControllerError> + Send + Sync>;

/// Controller for stream subscriptions (upstream `streams.Controller`).
pub struct StreamsController {
    /// `None`: no key, signed streams are rejected (the verifier never runs with
    /// an empty key).
    verifier: Option<MessageVerifier>,
    resolver: StreamResolver,
    /// Upstream `l.With("context", "streams")`.
    log: Logger,
}

/// Go `json.Unmarshal(identifier, &T)` for a struct of string fields.
fn decode<const N: usize>(
    identifier: &str,
    type_name: &'static str,
    fields: &'static [&'static str; N],
) -> Result<[String; N], ControllerError> {
    gojson::decode_string_fields(identifier, type_name, fields).map_err(ControllerError::new)
}

impl StreamsController {
    /// Upstream `NewController(key, resolver)`: no key means signed streams are
    /// rejected.
    pub fn new(key: &str, resolver: StreamResolver) -> Self {
        let verifier = (!key.is_empty()).then(|| MessageVerifier::new(key));
        Self { verifier, resolver, log: Logger::default().with("context", "streams") }
    }

    /// Upstream `c.log.With("identifier", common.FilteredIdentifier(identifier))`.
    fn identifier_log(&self, identifier: &str) -> Logger {
        self.log.with("identifier", common::filtered_identifier(identifier).log_value())
    }

    /// Upstream `NewStreamsController(conf)`: `{"stream_name": ...}` (public, if
    /// allowed) or `{"signed_stream_name": ...}` identifiers.
    pub fn for_config(conf: &Config) -> Self {
        let allow_public = conf.public;
        let whispers = conf.whisper;
        let no_whisper = conf.no_whisper;
        let presence = conf.presence;
        let refused = conf.refused_public_prefixes.clone();

        let resolver = move |identifier: &str| {
            let [stream_name, signed_stream_name] =
                decode(identifier, "streams.SubscribeRequest", &["stream_name", "signed_stream_name"])?;
            let public_stream = !stream_name.is_empty() && signed_stream_name.is_empty();

            if !allow_public && public_stream {
                return Err(ControllerError::new("public streams are not allowed"));
            }

            if public_stream && refused.iter().any(|p| stream_name.starts_with(p.as_str())) {
                return Err(ControllerError::new("public streams can't use the names of authorized Pusher channels"));
            }

            let whisper = !no_whisper && (whispers || public_stream);
            Ok(SubscribeRequest { stream_name, signed_stream_name, whisper, presence })
        };

        Self::new(&conf.secret, Box::new(resolver))
    }

    /// Upstream `NewTurboController(key)`: `{"signed_stream_name": ...}` identifiers.
    pub fn turbo(key: &str) -> Self {
        let resolver = |identifier: &str| {
            let [signed_stream_name] = decode(identifier, "streams.TurboMessage", &["signed_stream_name"])?;
            Ok(SubscribeRequest { signed_stream_name, ..Default::default() })
        };
        Self::new(key, Box::new(resolver))
    }

    /// Upstream `NewCableReadyController(key)`: `{"identifier": ...}` identifiers.
    pub fn cable_ready(key: &str) -> Self {
        let resolver = |identifier: &str| {
            let [signed_stream_name] = decode(identifier, "streams.CableReadyMesssage", &["identifier"])?;
            Ok(SubscribeRequest { signed_stream_name, ..Default::default() })
        };
        Self::new(key, Box::new(resolver))
    }

    /// Resolves and verifies the stream named by `identifier`.
    pub fn verified_stream(&self, identifier: &str) -> Result<(SubscribeRequest, String), ControllerError> {
        let request = (self.resolver)(identifier)
            .map_err(|e| ControllerError::new(format!("invalid identifier, cause: {}", e.message)))?;

        if !request.is_present() {
            return Err(ControllerError::new("malformed identifier: no stream name or signed stream"));
        }

        if request.signed_stream_name.is_empty() {
            let stream = request.stream_name.clone();
            if crate::logger::enabled(crate::logger::Level::Debug) {
                crate::log_debug!(self.identifier_log(identifier), "unsigned", "stream" => &stream);
            }
            return Ok((request, stream));
        }

        let Some(verifier) = &self.verifier else {
            return Err(ControllerError::new("verification failed: no secret configured"));
        };

        match verifier.verified(&request.signed_stream_name) {
            Ok(serde_json::Value::String(stream)) => Ok((request, stream)),
            Ok(_) => Err(ControllerError::new("verification failed: stream name is not a string")),
            Err(_) => Err(ControllerError::new("verification failed")),
        }
    }
}

impl Controller for StreamsController {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }

    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }

    fn authenticate(&self, _sid: &str, _env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        Outcome { result: None, error: None }
    }

    fn subscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, identifier: &str) -> Outcome<CommandResult> {
        let (request, stream) = match self.verified_stream(identifier) {
            Ok(verified) => verified,
            Err(err) => {
                if crate::logger::enabled(crate::logger::Level::Debug) {
                    crate::log_debug!(self.identifier_log(identifier), "subscription failed", "error" => &err.message);
                }
                return Outcome {
                    result: Some(CommandResult {
                        status: Status::Failure,
                        transmissions: vec![common::rejection_message(identifier)],
                        ..Default::default()
                    }),
                    error: Some(err),
                };
            }
        };

        if crate::logger::enabled(crate::logger::Level::Debug) {
            let msg = if request.signed_stream_name.is_empty() { "" } else { "subscribed verified" };
            crate::log_debug!(self.identifier_log(identifier), msg, "stream" => &stream);
        }

        let mut state: Option<StringMap> = None;
        if request.whisper {
            state.get_or_insert_with(StringMap::new).insert(common::WHISPER_STREAM_STATE.to_owned(), stream.clone());
        }
        if request.presence {
            state.get_or_insert_with(StringMap::new).insert(common::PRESENCE_STREAM_STATE.to_owned(), stream.clone());
        }

        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                transmissions: vec![common::confirmation_message(identifier)],
                streams: vec![stream],
                disconnect_interest: -1,
                istate: state,
                ..Default::default()
            }),
            error: None,
        }
    }

    fn unsubscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, _channel: &str) -> Outcome<CommandResult> {
        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                transmissions: Vec::new(),
                streams: Vec::new(),
                stop_all_streams: true,
                ..Default::default()
            }),
            error: None,
        }
    }

    fn perform(
        &self,
        _sid: &str,
        _env: Option<&SessionEnv>,
        _ids: &str,
        _channel: &str,
        _data: &str,
    ) -> Outcome<CommandResult> {
        Outcome { result: None, error: None }
    }

    fn disconnect(
        &self,
        _sid: &str,
        _env: Option<&SessionEnv>,
        _ids: &str,
        _subscriptions: &[String],
    ) -> Result<(), ControllerError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A channel's own key wins, else the streams secret; `none` is an empty
    /// key (every name rejected) whether or not a streams secret is set.
    #[test]
    fn turbo_and_cable_ready_keys_fall_back_unless_turned_off() {
        let conf = |secret: &str, own: &str| Config {
            secret: secret.to_owned(),
            turbo_secret: own.to_owned(),
            cable_ready_secret: own.to_owned(),
            ..Config::new()
        };
        for (secret, own, want) in [
            ("s", "", Some("s")),
            ("s", "t", Some("t")),
            ("", "t", Some("t")),
            ("", "", None),
            ("s", "none", Some("")),
            ("", "none", Some("")),
            ("s", "None", Some("None")),
        ] {
            let c = conf(secret, own);
            assert_eq!((want, want), (c.turbo_key(), c.cable_ready_key()), "secret {secret:?}, own {own:?}");
        }
    }

    /// One warning line when the Turbo Streams or CableReady key, after its
    /// fallback, is the `$pubsub` key and signed `$pubsub` streams give
    /// presence or whispers; none with keys of their own, with those channels
    /// off, without a `$pubsub` key, or without presence and whispers.
    #[test]
    fn a_turbo_streams_or_cable_ready_key_shared_with_pubsub_is_warned_about() {
        let conf = |turbo: Option<&str>, cable_ready: Option<&str>| Config {
            secret: "s".to_owned(),
            turbo: turbo.is_some(),
            turbo_secret: turbo.unwrap_or_default().to_owned(),
            cable_ready: cable_ready.is_some(),
            cable_ready_secret: cable_ready.unwrap_or_default().to_owned(),
            ..Config::new()
        };
        assert_eq!(
            Some(
                "Turbo Streams signed names are also accepted by $pubsub (the same key verifies them), where they give presence on their stream; set --turbo_streams_secret to a key of its own"
                    .to_owned()
            ),
            conf(Some(""), None).shared_key_warning()
        );
        assert_eq!(
            Some(
                "Turbo Streams and CableReady signed names are also accepted by $pubsub (the same key verifies them), where they give presence and whispers on their stream; set --turbo_streams_secret and --cable_ready_secret to keys of their own"
                    .to_owned()
            ),
            Config { whisper: true, ..conf(Some(""), Some("s")) }.shared_key_warning(),
            "a key of its own that is the same counts too"
        );
        let cable_ready_whispers = Config { presence: false, whisper: true, ..conf(Some("t"), Some("")) };
        assert_eq!(
            Some(
                "CableReady signed names are also accepted by $pubsub (the same key verifies them), where they give whispers on their stream; set --cable_ready_secret to a key of its own"
                    .to_owned()
            ),
            cable_ready_whispers.shared_key_warning()
        );
        for (quiet, why) in [
            (conf(Some("t"), Some("u")), "keys of their own"),
            (conf(Some(KEY_OFF), None), "the Turbo Streams key turned off"),
            (conf(None, None), "Turbo Streams and CableReady off"),
            (Config { presence: false, ..conf(Some(""), None) }, "no presence and no whispers"),
            (Config { secret: String::new(), ..conf(Some("s"), None) }, "no $pubsub key"),
            (Config { pubsub_channel: String::new(), ..conf(Some(""), None) }, "no $pubsub channel"),
        ] {
            assert_eq!(None, quiet.shared_key_warning(), "{why}");
        }
    }

    #[test]
    fn no_whisper_applies_to_public_and_signed_subscriptions() {
        let signed = MessageVerifier::new("key").generate(&serde_json::json!("room")).unwrap();
        let public = serde_json::json!({"channel":"$pubsub", "stream_name":"room"});
        let signed = serde_json::json!({"channel":"$pubsub", "signed_stream_name":signed});
        for no_whisper in [false, true] {
            for whisper in [false, true] {
                let conf = Config { secret: "key".into(), public: true, whisper, no_whisper, ..Config::new() };
                let controller = StreamsController::for_config(&conf);
                for (id, enabled) in [(&public, !no_whisper), (&signed, whisper && !no_whisper)] {
                    let res = controller.subscribe("sid", None, "", &id.to_string()).result.unwrap();
                    assert_eq!(Status::Success, res.status);
                    assert_eq!(["room"], res.streams.as_slice());
                    let state = res.istate.unwrap();
                    assert_eq!("room", state[common::PRESENCE_STREAM_STATE]);
                    assert_eq!(enabled.then_some("room"), state.get(common::WHISPER_STREAM_STATE).map(String::as_str));
                }
            }
        }
    }

    /// Pins D-219: a public stream has presence unless `presence` is off
    /// (`--streams_presence=false`), as a signed one. Whispers are on by default.
    #[test]
    fn deviation_d219_public_streams_follow_the_presence_setting() {
        let public = serde_json::json!({"channel": "$pubsub", "stream_name": "room"}).to_string();
        for presence in [true, false] {
            let conf = Config { public: true, presence, whisper: false, ..Config::new() };
            let (request, _) = StreamsController::for_config(&conf).verified_stream(&public).unwrap();
            assert_eq!(presence, request.presence, "presence {presence}");
            assert!(request.whisper, "presence {presence}");
        }
    }

    /// Public names with a refused prefix are rejected; signed names of that
    /// form, and public names without it, are not.
    #[test]
    fn public_streams_refuse_the_configured_prefixes() {
        let conf = Config {
            secret: "s".to_owned(),
            public: true,
            refused_public_prefixes: vec!["private-".to_owned(), "presence-".to_owned()],
            ..Config::new()
        };
        let controller = StreamsController::for_config(&conf);
        let public = |name: &str| serde_json::json!({"channel": "$pubsub", "stream_name": name}).to_string();
        assert_eq!(
            Err(ControllerError::new(
                "invalid identifier, cause: public streams can't use the names of authorized Pusher channels"
            )),
            controller.verified_stream(&public("private-orders"))
        );
        assert!(controller.verified_stream(&public("presence-room")).is_err());
        assert!(controller.verified_stream(&public("orders")).is_ok());
        let signed = MessageVerifier::new("s").generate(&serde_json::json!("private-orders")).unwrap();
        let identifier = serde_json::json!({"channel": "$pubsub", "signed_stream_name": signed}).to_string();
        assert_eq!("private-orders", controller.verified_stream(&identifier).unwrap().1);
    }

    /// An empty key rejects every signed name.
    #[test]
    fn an_empty_key_rejects_every_signed_name() {
        let name = MessageVerifier::new("none").generate(&serde_json::json!("s")).unwrap();
        let identifier =
            serde_json::json!({"channel": "Turbo::StreamsChannel", "signed_stream_name": name}).to_string();
        assert_eq!(
            Err(ControllerError::new("verification failed: no secret configured")),
            StreamsController::turbo("").verified_stream(&identifier)
        );
    }
}
