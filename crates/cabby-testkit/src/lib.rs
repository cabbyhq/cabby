//! Test support for Cabby's translated upstream tests.
//!
//! * [`backend`]: which implementation a test exercises (`CABBY_BACKEND=rust|go`).
//! * [`bridge`]: client for the test-only Go reference bridge (JSON lines).
//! * [`benchi_bridge`]: client for the Benchi Go bridge (handles, concurrent calls).
//! * [`http_stub`]: HTTP stub server, POST client and a stalled WebSocket endpoint.
//! * [`mruby_bridge`]: client for the go-mruby reference bridge (cgo, callbacks).
//! * [`cable_client`]: synchronous Action Cable WebSocket client (AnyT semantics).
//! * [`reference`]: per-upstream-package facades that dispatch to Rust or Go. Each
//!   translated test calls these, so one test body verifies both implementations.
//! * [`go_build`]: Go test binaries built once, safely for parallel test processes.
//! * [`process`]: supervised external processes (SUT binaries, fake services).
//! * [`ports`]: isolated local ports.
//! * [`services`]: required external Redis/NATS services with per-test scopes.
//! * [`sut`]: the server under test as an external process.
//! * [`latest_message`]: a stream's last message, the same cases on every broker nodes share (Cabby only, D-252).
//! * [`session_take`]: a session restored once, the same cases on every broker that keeps sessions (Cabby only).
//! * [`session_touch`]: a batch of session cache touches, the same case on every broker that shares sessions (Cabby only).
//! * [`sqlite_broker`]: the SQLite broker through the binary (Cabby only, D-065).
//! * [`redis_broker`]: the Redis broker, in-process and through the binary (Cabby only, D-069).
//! * [`delivery_order`]: concurrent broadcasts to one stream and the order subscribers get them in (D-144).
//! * [`tls_redis`]: Redis (and a Sentinel) over TLS with certificates made per test (D-138).
//! * [`fake_rpc`]: scriptable fake AnyCable RPC application (gRPC and HTTP RPC).
//! * [`fake_http`], [`udp`]: recording HTTP/UDP endpoints (telemetry, StatsD).
//! * [`rpc_doubles`]: client/service/helper doubles for the Rust RPC controller.
//! * [`runtime`], [`sync`]: shared Tokio runtime, observable state and gates.

pub mod backend;
pub mod benchi_bridge;
pub mod bridge;
pub mod cable_client;
pub mod delivery_order;
pub mod fake_http;
pub mod fake_redis_cluster;
pub mod fake_rpc;
pub mod fake_sentinel;
pub mod fault_proxy;
pub mod go_build;
pub mod http_stub;
pub mod mruby_bridge;
pub mod ports;
pub mod postgres;
pub mod process;
pub mod redis_broker;
pub mod redis_topology;
pub mod reference;
pub mod revocations;
pub mod rpc_doubles;
pub mod runtime;
pub mod services;
pub mod session_take;
pub mod session_touch;
pub mod sqlite_broker;
pub mod sut;
pub mod sync;
pub mod timers;
pub mod tls_redis;
pub mod udp;

pub use backend::{Backend, backend};

/// Workspace root (two levels above this crate).
pub fn workspace_root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().expect("workspace root")
}

/// `<pid>-<n>`, a different `n` on every call: for scratch file and
/// directory names that no other test, in this process or another, uses.
pub fn unique_suffix() -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    format!("{}-{}", std::process::id(), SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}
pub mod clock;
pub mod jwt;
pub mod latest_message;
mod loopback_server;
pub mod nats;

// added for pusher/sse
pub mod pusher_auth;
pub mod raw_http;
pub mod text_ws;

// added for the AnyT / feature scenario ports
pub mod anyt_app;
pub mod publish;
pub mod wsdirector;

// added for ds (durable streams)
pub mod ds_client;
