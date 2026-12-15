//! The session cache's take (Cabby only): a restore removes the state it
//! restores, so a session is restored once. The same cases run against every
//! broker that keeps sessions; `a` and `b` are two brokers on one store (or
//! the same broker twice).

use std::sync::Barrier;

use cabby_core::broker::Broker;

use crate::reference::broker::TestCacheable;

/// Takes whatever is cached for `sid` on `broker`, recording what it was shown.
fn take_with(broker: &dyn Broker, sid: &str, answer: bool) -> (Option<Vec<u8>>, Vec<Vec<u8>>) {
    let mut shown = Vec::new();
    let taken = broker
        .take_session(sid, &mut |data| {
            shown.push(data.to_vec());
            answer
        })
        .expect("take");
    (taken, shown)
}

/// A state `a` commits is taken by `b` once: the take returns it and removes
/// it, so neither broker restores or takes it again. A state the caller does
/// not take stays, unchanged. Nothing cached: nothing is shown or taken.
pub fn taken_once(a: &dyn Broker, b: &dyn Broker, prefix: &str) {
    let (s1, s2) = (format!("{prefix}-1"), format!("{prefix}-2"));
    a.commit_session(&s1, &TestCacheable("state-1".into())).expect("commit");
    assert_eq!((Some(b"state-1".to_vec()), vec![b"state-1".to_vec()]), take_with(b, &s1, true));
    assert_eq!(None, a.restore_session(&s1).expect("restore"), "taken: gone from the cache");
    assert_eq!((None, Vec::<Vec<u8>>::new()), take_with(b, &s1, true), "taken once");
    assert_eq!((None, Vec::<Vec<u8>>::new()), take_with(a, &s1, true), "taken once, on every broker");

    assert!(!b.move_session(&s1).unwrap());
    assert_eq!("session moved", a.commit_session(&s1, &TestCacheable("again".into())).unwrap_err().message);
    assert_eq!("session moved", b.touch_session(&s1).unwrap_err().message);
    a.commit_session(&s2, &TestCacheable("state-2".into())).expect("commit");
    assert_eq!((None, vec![b"state-2".to_vec()]), take_with(b, &s2, false));
    assert_eq!(Some(b"state-2".to_vec()), a.restore_session(&s2).expect("restore"), "refused: kept");
    assert_eq!(vec![s1.clone()], b.touch_sessions(&[s2.clone(), s1]).unwrap());
    assert_eq!(Some(b"state-2".to_vec()), take_with(a, &s2, true).0, "taken later");
}

/// Takes of one state at the same moment, `threads` of them spread over `a`
/// and `b`: exactly one gets it.
pub fn taken_once_at_the_same_moment(a: &dyn Broker, b: &dyn Broker, prefix: &str, threads: usize) {
    let sid = format!("{prefix}-race");
    a.commit_session(&sid, &TestCacheable("contested".into())).expect("commit");
    let barrier = Barrier::new(threads);
    let taken: Vec<Option<Vec<u8>>> = std::thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|i| {
                let (broker, barrier, sid) = (if i % 2 == 0 { a } else { b }, &barrier, &sid);
                s.spawn(move || {
                    barrier.wait();
                    take_with(broker, sid, true).0
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().expect("a taker")).collect()
    });
    let winners: Vec<_> = taken.into_iter().flatten().collect();
    assert_eq!(vec![b"contested".to_vec()], winners, "one take of {threads} gets the state");
    assert_eq!(None, a.restore_session(&sid).expect("restore"));
}
