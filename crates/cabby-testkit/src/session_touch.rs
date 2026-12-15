//! A batch of session cache touches ([`Broker::touch_sessions`], Cabby only:
//! a server sends its sessions' keepalive touches in batches). The same case
//! runs against every broker whose sessions expire in a store shared by every
//! server.

use std::time::{Duration, Instant};

use cabby_core::broker::{Broker, TouchFailures};

use crate::reference::broker::TestCacheable;

/// How long an entry may outlive its TTL before the store removes it: some
/// stores expire entries on a timer, which can run late on a busy machine.
const EXPIRY_LAG: Duration = Duration::from_secs(10);

/// `broker`'s sessions expire `ttl` after their last commit or touch (at least
/// 2 s, so that the waits below stay well apart). Three sessions and a
/// control are committed; halfway through the TTL one batch touches a
/// session that has no entry, then the three. Once the control has expired,
/// the three are still there, and the missing session was not created.
/// Returns what the batch answered.
pub fn a_batch_touches_every_entry(broker: &dyn Broker, ttl: Duration, prefix: &str) -> Result<(), TouchFailures> {
    let sid = |name: &str| format!("{prefix}-{name}");
    let touched = ["a", "b", "c"].map(sid);
    let (control, missing) = (sid("control"), sid("missing"));
    for s in touched.iter().chain([&control]) {
        broker.commit_session(s, &TestCacheable(format!("state of {s}"))).expect("commit");
    }

    std::thread::sleep(ttl / 2);
    let batch: Vec<String> = std::iter::once(missing.clone()).chain(touched.iter().cloned()).collect();
    let answer = broker.touch_sessions(&batch);

    let deadline = Instant::now() + ttl / 2 + EXPIRY_LAG;
    while broker.restore_session(&control).expect("restore").is_some() {
        assert!(Instant::now() < deadline, "the control did not expire");
        std::thread::sleep(Duration::from_millis(100));
    }
    for s in &touched {
        let restored = broker.restore_session(s).expect("restore");
        assert_eq!(Some(format!("state of {s}").into_bytes()), restored, "{s} was touched by the batch");
    }
    assert_eq!(None, broker.restore_session(&missing).expect("restore"), "the missing session is not created");
    answer.map(|moved| assert!(moved.is_empty()))
}
