//! Sessions, subscription state, the command flow and deferred disconnects
//! (upstream package `node`).
//!
//! Time is an explicit dependency ([`Clock`]): session timers (pings, cache and
//! presence keepalives) and the disconnect queue throttle read it, so tests drive
//! them with a controlled clock instead of sleeping (`docs/translating-tests.md`, "Hard rules").
//!
//! # Concurrency
//!
//! The node is shared (`Arc<Node>`) by transports, the hub, brokers and the
//! disconnect queue. Its collaborators (broker, controller, disconnector) sit
//! behind atomic swaps (`ArcSwap`) that are loaded without locking; no node lock
//! is ever held while a controller, broker or session is called. Per-session
//! ordering comes from the session itself (see [`Session`]): the registration
//! lock serializes hub registration against disconnects, and commands of one
//! session are executed in order by its reader.
//!
//! # Threads
//!
//! No thread is tied to a connection. Transports push client messages to a
//! [`SessionReader`], which executes them in order on the command pool
//! ([`execute`]); a command blocked in an RPC call or waiting for the broker
//! gives its pool seat up ([`blocking`]), so it never delays other sessions'
//! commands; session writes drain on a shared task pool; timers share one
//! timer thread, and session cache touches are sent by a background thread.

mod activation;
mod app;
pub mod call_context;
mod clock;
mod config;
mod deps;
#[cfg(test)]
mod disconnect_metrics_tests;
mod disconnect_queue;
mod disconnect_reason;
#[cfg(test)]
mod drain_tests;
#[cfg(test)]
mod history_metrics_tests;
mod limits;
mod live_hold;
mod ping;
#[cfg(test)]
mod presence_tests;
mod revocations;
mod session;
#[cfg(test)]
pub(crate) mod session_cache_tests;
mod session_env;
#[cfg(test)]
mod slow_client_tests;
#[cfg(test)]
mod stream_refs_tests;
mod subscription_state;
mod tasks;
#[cfg(test)]
pub(crate) mod test_support;
mod touches;
#[cfg(test)]
mod weak_expiry_tests;
#[cfg(test)]
mod whisper_tests;

/// The canonical `node.Controller` (defined in `cabby_core::common` because
/// identity and streams, which live in `cabby-core`, implement or wrap it).
pub use cabby_core::common::Controller;
pub use config::{
    Config, DISCONNECT_MODE_ALWAYS, DISCONNECT_MODE_AUTO, DISCONNECT_MODE_NEVER, DISCONNECT_MODES,
    DisconnectQueueConfig, MAX_DISCONNECT_RATE,
};
pub use deps::{Hub, LegacySubscriber};
pub use disconnect_queue::{DisconnectPayload, DisconnectQueue, Disconnector, InlineDisconnector, NoopDisconnectQueue};
pub use disconnect_reason::DisconnectReason;
pub(crate) use limits::{Bucket, Charge, SessionLimits};
pub use limits::{Limits, OVERRUN_WINDOW, OVERRUNS_PER_BURST, Rate};
pub(crate) use live_hold::Latest;
pub use ping::PingPrecision;
pub use session::{
    Connection, ConnectionError, Executor, MAX_PING_INTERVAL, ReadPermit, Session, SessionOption, SessionReader,
    ping_interval_from_seconds,
};
pub(crate) use session::{deadline_after, go_value_text};
pub use subscription_state::SubscriptionState;
pub use tasks::{
    DEFAULT_COMMAND_CONCURRENCY, MAX_BLOCKED, blocking, command_concurrency, execute, set_command_concurrency,
};

pub use activation::ACTIVATION_TIMEOUT;
pub use app::{AuthOption, Clock, Drained, Node, NodeOption, NullController, SystemClock, Ticker, Timer};
pub(crate) use app::{JoiningPusherSocket, Refusal, joining_pusher_socket};

/// A node operation failed (Go `error`), compared by message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct NodeError(pub String);

// --- Metric names (upstream unexported constants) ----------------------------

pub const METRICS_CLIENTS_NUM: &str = "clients_num";
pub const METRICS_UNIQ_CLIENTS_NUM: &str = "clients_uniq_num";
pub const METRICS_STREAMS_NUM: &str = "broadcast_streams_num";
pub const METRICS_DISCONNECT_QUEUE: &str = "disconnect_queue_size";
pub const METRICS_FAILED_AUTHS: &str = "failed_auths_total";
pub const METRICS_RECEIVED_MSG: &str = "client_msg_total";
pub const METRICS_FAILED_COMMAND_RECEIVED: &str = "failed_client_msg_total";
pub const METRICS_DISCONNECTED_SLOW_CLIENTS: &str = "disconnected_slow_clients_total";
pub const METRICS_DISCONNECT_DISCARDED: &str = "disconnect_queue_discarded_total";
pub const METRICS_PUBLICATIONS: &str = "publications_total";
pub const METRICS_BROADCAST_MSG: &str = "broadcast_msg_total";
pub const METRICS_REMOTE_COMMANDS: &str = "remote_commands_total";
pub const METRICS_UNKNOWN_BROADCAST: &str = "failed_broadcast_msg_total";
pub const METRICS_REJECTED_CLIENTS: &str = "rejected_clients_total";
pub const METRICS_SENT_MSG: &str = "server_msg_total";
pub const METRICS_FAILED_SENT: &str = "failed_server_msg_total";
pub const METRICS_WRITE_TIMEOUT: &str = "timeout_server_msg_total";
pub const METRICS_DATA_SENT: &str = "data_sent_total";
pub const METRICS_DATA_RECEIVED: &str = "data_rcvd_total";

// Recovery counters, a Cabby addition (D-145).

/// Client requests for stream history: a WebSocket or SSE subscription with a
/// history request, the `history` command, a Durable Streams read from an
/// offset other than `now`.
pub const METRICS_HISTORY_REQUESTS: &str = "history_requests_total";
/// History requests answered with `reject_history` (or `410 Gone`).
pub const METRICS_HISTORY_REJECTED: &str = "rejected_history_requests_total";
/// Messages sent to clients from history in answer to their requests.
pub const METRICS_HISTORY_MSG: &str = "history_msg_total";
/// Sessions restored from the session cache.
pub const METRICS_RESTORED_SESSIONS: &str = "restored_sessions_total";
/// Restores asked for (a previous session ID) that did not happen.
pub const METRICS_FAILED_RESTORES: &str = "failed_session_restores_total";
/// Of those, the restores refused because the broker's revocations could not
/// be read (D-084): the reason `revocation_store`.
pub const METRICS_FAILED_RESTORES_REVOCATION_STORE: &str = "failed_session_restores_revocation_store_total";
/// Writes of a remote disconnect to the broker that failed, each after one
/// more attempt (D-084, D-215): the HTTP broadcast endpoint's or the API's,
/// or the server's own, as it handles the command and again after a cache
/// write that raced with it; one disconnect counts once per write path that
/// fails.
pub const METRICS_FAILED_REVOCATION_WRITES: &str = "failed_revocation_writes_total";

/// Client connections the server refused or closed, by [`DisconnectReason`]
/// (D-199).
pub const METRICS_DISCONNECTS: &str = "disconnects_total";

// WebSocket close codes the node uses (upstream `ws.Close*`).
pub const CLOSE_NORMAL_CLOSURE: i32 = 1000;
pub const CLOSE_GOING_AWAY: i32 = 1001;
pub const CLOSE_ABNORMAL_CLOSURE: i32 = 1006;
pub const CLOSE_INTERNAL_SERVER_ERR: i32 = 1011;
