//! Cabby server: transports, RPC, adapters, configuration.
//!
//! This unpublished crate’s Rust API remains unstable until a public facade is available.

pub mod api;
pub mod broadcast;
pub mod broker;
pub mod cli;
mod client_tls;
pub mod config;
pub mod debug_console;
pub mod ds;
pub mod enats;
#[cfg(unix)]
mod file_access;
#[cfg(any(test, feature = "fuzzing"))]
#[doc(hidden)]
pub mod fuzzing;
pub mod graphql;
pub mod healthcheck;
mod http_client;
mod inbox;
pub mod metrics;
pub mod mrb;
pub mod nats;
pub mod node;
pub mod poll;
pub mod postgres;
pub mod pubsub;
pub mod pusher;
mod reconnect;
pub mod redis;
pub mod rpc;
pub mod server;
pub mod sse;
mod tcp_keepalive;
pub mod version;
pub mod ws;

#[cfg(test)]
mod url_redaction_tests;

#[cfg(test)]
mod hot_paths;
