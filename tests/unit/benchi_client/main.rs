//! Translated tests for upstream Benchi `etc/benchi/client` (package `anycable`, the forked WebSocket client).
//!
//! Translated from AnyCable (https://github.com/anycable/anycable) at commit
//! e93f02aa6fea82a6576e317f81be2eaff4a011d4.
//! Copyright 2016-2026 Vladimir Dementyev. Licensed under the MIT License;
//! see compat/licenses/anycable-MIT-LICENSE.
//!
//! Each test names its upstream case with `/// upstream: <file>#<go test path>`
//! (Go's runtime subtest names). The Rust backend drives the Benchi port
//! (`cabby-bench`) against the server under test as an external process;
//! `CABBY_BACKEND=go` runs upstream Benchi through
//! `compat/reference-adapters/benchi-bridge` (see `cabby_testkit::reference::benchi`).

mod client_test;
