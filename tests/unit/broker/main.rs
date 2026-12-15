//! Translated tests for upstream Go package `broker`.
//!
//! Translated from AnyCable (https://github.com/anycable/anycable) at commit
//! e93f02aa6fea82a6576e317f81be2eaff4a011d4.
//! Copyright 2016-2026 Vladimir Dementyev. Licensed under the MIT License;
//! see compat/licenses/anycable-MIT-LICENSE.
//!
//! Each test names its upstream case with `/// upstream: <file>#<go test path>`
//! (Go's runtime subtest names). Run against Go with `CABBY_BACKEND=go`.

mod broker_test;
mod config_test;
mod delivery_order_test;
mod memory_test;
mod nats_test;
mod postgres_test;
mod redis_presence_model;
mod redis_test;
mod stream_positions_test;
