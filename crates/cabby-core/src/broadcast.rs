//! Broadcast ingestion interfaces (upstream package `broadcast`). HTTP, Redis
//! Streams and legacy Redis/NATS broadcasters live in `cabby_server::broadcast`.
//!
//! Status: interfaces only.

use std::sync::mpsc::Sender;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct BroadcastError(pub String);

/// Why an endpoint does not answer a broadcast with success
/// ([`Handler::handle_acknowledged`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Undelivered {
    /// Handling it failed.
    #[error("{0}")]
    Failed(String),
    /// A remote disconnect it carries was delivered (its sessions are
    /// disconnected), but the broker could not keep it: it is not kept
    /// across restarts.
    #[error("{0}")]
    NotKept(String),
}

impl Undelivered {
    /// The endpoint's answer: 501 for a failure, 503 for a remote
    /// disconnect that was delivered but not kept.
    pub fn status(&self) -> u16 {
        match self {
            Undelivered::Failed(_) => 501,
            Undelivered::NotKept(_) => 503,
        }
    }
}

/// Receives broadcast payloads (upstream `broadcast.Handler`, implemented by the node).
pub trait Handler: Send + Sync {
    /// A broadcast delivered only to this node (single-node broadcasters).
    fn handle_broadcast(&self, json: &[u8]) -> Result<(), BroadcastError>;
    /// [`Handler::handle_broadcast`] of the JSON of `msg` (`gojson::to_vec`),
    /// for a caller that holds the message already: a handler may take it as
    /// it is, with the same outcome.
    fn handle_stream_message(&self, msg: crate::common::StreamMessage) -> Result<(), BroadcastError> {
        self.handle_broadcast(&crate::gojson::to_vec(&msg))
    }
    /// A broadcast delivered to all nodes (fan-out broadcasters).
    fn handle_pubsub(&self, json: &[u8]);
    /// [`Handler::handle_broadcast`] for an endpoint that answers its caller
    /// (the HTTP broadcast endpoint): the node keeps a remote disconnect
    /// across restarts before it delivers it, and says when it could not
    /// ([`Undelivered::NotKept`]; delivered all the same). The default
    /// handles it as a broadcast.
    fn handle_acknowledged(&self, json: &[u8]) -> Result<(), Undelivered> {
        self.handle_broadcast(json).map_err(|e| Undelivered::Failed(e.0))
    }
}

/// Consumes broadcasts from the outside world (upstream `broadcast.Broadcaster`).
pub trait Broadcaster: Send + Sync {
    fn start(&self, done: Sender<BroadcastError>) -> Result<(), BroadcastError>;
    fn shutdown(&self) -> Result<(), BroadcastError>;
    /// Stops with the time left before the runner's shutdown deadline.
    fn shutdown_within(&self, _remaining: std::time::Duration) -> Result<(), BroadcastError> {
        self.shutdown()
    }
    /// Whether every node receives the same event (such broadcasters must not be
    /// combined with a real pub/sub engine).
    fn is_fanout(&self) -> bool;
}
