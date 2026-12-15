//! Translated tests for upstream Go package `metrics`.
//!
//! Translated from AnyCable (https://github.com/anycable/anycable) at commit
//! e93f02aa6fea82a6576e317f81be2eaff4a011d4.
//! Copyright 2016-2026 Vladimir Dementyev. Licensed under the MIT License;
//! see compat/licenses/anycable-MIT-LICENSE.
//!
//! Each test names its upstream case with `/// upstream: <file>#<go test path>`
//! (Go's runtime subtest names). Run against Go with `CABBY_BACKEND=go`.

mod config_test;
mod counter_test;
mod gauge_test;
mod metrics_test;
mod prometheus_test;
mod statsd_writer_test;
