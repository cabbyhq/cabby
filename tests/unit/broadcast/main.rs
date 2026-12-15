//! Translated tests for upstream Go package `broadcast`.
//!
//! Translated from AnyCable (https://github.com/anycable/anycable) at commit
//! e93f02aa6fea82a6576e317f81be2eaff4a011d4.
//! Copyright 2016-2026 Vladimir Dementyev. Licensed under the MIT License;
//! see compat/licenses/anycable-MIT-LICENSE.
//!
//! Each test names its upstream case with `/// upstream: <file>#<go test path>`
//! (Go's runtime subtest names). Run against Go with `CABBY_BACKEND=go`.

mod http_test;
mod legacy_nats_test;
mod legacy_redis_test;
mod postgres_test;
mod redis_test;
