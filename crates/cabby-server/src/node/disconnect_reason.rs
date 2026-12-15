//! Why the server refuses or closes a client connection: the `reason` label of
//! `disconnects_total` (D-199). The list is fixed, so the counter has the same
//! series from start-up on.

use cabby_core::common::{REMOTE_DISCONNECT_REASON, SERVER_RESTART_REASON, SLOW_CLIENT_REASON};

use super::{METRICS_DISCONNECTS, METRICS_REJECTED_CLIENTS};
use crate::metrics::Instrumenter;

/// Why the server refuses or closes a client connection. Connections the
/// client closes, or that are lost, have no reason and are not counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DisconnectReason {
    /// The WebSocket handshake came from an origin `allowed_origins` does not allow.
    Origin,
    /// The server was at capacity when the connection arrived.
    MaxConn,
    /// Authentication did not succeed: the application refused it or answered
    /// with an error, the RPC call failed, or a Durable Streams request was
    /// not allowed its stream.
    AuthFailed,
    /// The client fell `max_pending_size` behind, or did not take a frame
    /// within the write timeout.
    TooSlow,
    /// The client stopped answering pings.
    NoPong,
    /// The client sent a frame the WebSocket protocol does not allow (a
    /// protocol error, a message over `max_message_size`, invalid UTF-8 text).
    InvalidFrame,
    /// The client went over its rate limit.
    RateLimited,
    /// The server shut down.
    ServerRestart,
    /// A remote disconnect named the session's identifiers.
    Remote,
    /// The session was restored on another connection.
    SessionMoved,
}

impl DisconnectReason {
    /// Every reason, in the order of [`DisconnectReason::LABELS`].
    pub const ALL: [Self; 10] = [
        Self::Origin,
        Self::MaxConn,
        Self::AuthFailed,
        Self::TooSlow,
        Self::NoPong,
        Self::InvalidFrame,
        Self::RateLimited,
        Self::ServerRestart,
        Self::Remote,
        Self::SessionMoved,
    ];

    /// The label values, in the order of [`DisconnectReason::ALL`].
    pub const LABELS: &'static [&'static str] = &{
        let mut labels = [""; Self::ALL.len()];
        let mut i = 0;
        while i < labels.len() {
            labels[i] = Self::ALL[i].label();
            i += 1;
        }
        labels
    };

    /// The label value.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Origin => "origin",
            Self::MaxConn => "max_conn",
            Self::AuthFailed => "auth_failed",
            Self::TooSlow => "too_slow",
            Self::NoPong => "no_pong",
            Self::InvalidFrame => "invalid_frame",
            Self::RateLimited => "rate_limited",
            Self::ServerRestart => "server_restart",
            Self::Remote => "remote",
            Self::SessionMoved => "session_moved",
        }
    }

    /// Whether the connection is refused before a session starts (counted in
    /// `rejected_clients_total` too).
    pub const fn is_rejection(self) -> bool {
        matches!(self, Self::Origin | Self::MaxConn)
    }

    /// The reason of a disconnect message's reason, when it has one.
    pub fn of_message(reason: &str) -> Option<Self> {
        match reason {
            SERVER_RESTART_REASON => Some(Self::ServerRestart),
            REMOTE_DISCONNECT_REASON => Some(Self::Remote),
            "session_moved" => Some(Self::SessionMoved),
            SLOW_CLIENT_REASON => Some(Self::TooSlow),
            _ if reason == Self::RateLimited.label() => Some(Self::RateLimited),
            _ => None,
        }
    }

    /// Counts one connection refused or closed for this reason.
    pub fn count(self, metrics: &dyn Instrumenter) {
        metrics.labeled_counter_increment(METRICS_DISCONNECTS, self.label());
        if self.is_rejection() {
            metrics.counter_increment(METRICS_REJECTED_CLIENTS);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every variant once, in order, and every label distinct.
    #[test]
    fn labels_follow_the_variants() {
        for (i, reason) in DisconnectReason::ALL.into_iter().enumerate() {
            assert_eq!(i, reason as usize, "{reason:?}");
            assert_eq!(DisconnectReason::LABELS[i], reason.label());
        }
        let distinct: std::collections::HashSet<_> = DisconnectReason::LABELS.iter().collect();
        assert_eq!(DisconnectReason::LABELS.len(), distinct.len());
    }
}
