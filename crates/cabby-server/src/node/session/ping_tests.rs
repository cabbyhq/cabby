//! Pings and pongs: the frames sessions share, and the thread a ping's timer
//! runs on.

use std::sync::mpsc::{Receiver, Sender, channel};

use cabby_core::encoders::MsgpackEncoder;

use super::*;
use crate::node::clock::TestWheel;
use crate::node::{Ticker, Timer};

const TIMER_THREAD: &str = "cabby-timers";

/// What a connection was given, and the name of the thread that gave it.
type Written = (Arc<SentFrame>, Option<String>);

/// Records frames and closes (as `close:<code>`); `nonblocking` makes it a
/// transport that queues writes.
struct Recorder {
    tx: Mutex<Sender<Written>>,
    nonblocking: bool,
    /// Native pings fail.
    broken_ping: bool,
}

impl Recorder {
    fn record(&self, frame: Arc<SentFrame>) {
        let _ = lock(&self.tx).send((frame, std::thread::current().name().map(str::to_owned)));
    }
}

impl Connection for Recorder {
    fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        self.record(Arc::new(SentFrame::text(msg.to_vec())));
        Ok(())
    }
    fn write_binary(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        self.record(Arc::new(SentFrame::binary(msg.to_vec())));
        Ok(())
    }
    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        if self.broken_ping { Err(ConnectionError("write: broken pipe".into())) } else { Ok(()) }
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, code: i32, _reason: &str) {
        self.record(Arc::new(SentFrame::text(format!("close:{code}").into_bytes())));
    }
    fn nonblocking(&self) -> bool {
        self.nonblocking
    }
    fn try_write_frame(&self, frame: &Arc<SentFrame>, _timeout: Duration) -> Result<bool, ConnectionError> {
        self.record(frame.clone());
        Ok(true)
    }
}

fn session_over(conn: Recorder, clock: Arc<dyn Clock>, opts: Vec<SessionOption>) -> Arc<Session> {
    let s = Session::build(Arc::new(conn), SessionEnv::new("/cable", None));
    s.edit(|_, settings| settings.clock = clock);
    s.apply(opts);
    s.send_messages();
    s
}

fn session(nonblocking: bool, clock: Arc<dyn Clock>, opts: Vec<SessionOption>) -> (Arc<Session>, Receiver<Written>) {
    let (tx, rx) = channel();
    (session_over(Recorder { tx: Mutex::new(tx), nonblocking, broken_ping: false }, clock, opts), rx)
}

fn next(rx: &Receiver<Written>) -> Written {
    rx.recv_timeout(Duration::from_secs(60)).expect("a frame")
}

fn text(frame: &SentFrame) -> String {
    String::from_utf8_lossy(&frame.payload).into_owned()
}

type Callback = Box<dyn FnOnce() + Send>;
/// Elapsed time, the last timer's ID, and that timer (its deadline and
/// callback) while it is pending.
type ManualState = (Duration, u64, Option<(Duration, Callback)>);

/// A clock that keeps the last timer armed, fires it when told, and records
/// how each timer was armed: for the clock's own thread (`true`) or not.
struct ManualClock {
    base: Instant,
    state: Mutex<ManualState>,
    inline: Mutex<Vec<bool>>,
}

struct ManualTimer(Arc<ManualClock>, u64);

impl Timer for ManualTimer {
    fn stop(&self) -> bool {
        let mut state = lock(&self.0.state);
        state.1 == self.1 && state.2.take().is_some()
    }
}

impl ManualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self { base: Instant::now(), state: Mutex::default(), inline: Mutex::default() })
    }

    fn arm(self: &Arc<Self>, delay: Duration, f: Callback, inline: bool) -> Box<dyn Timer> {
        lock(&self.inline).push(inline);
        let mut state = lock(&self.state);
        state.1 += 1;
        state.2 = Some((state.0 + delay, f));
        Box::new(ManualTimer(self.clone(), state.1))
    }

    /// Moves to the pending timer's deadline and runs its callback.
    fn fire(&self) {
        let callback = {
            let mut state = lock(&self.state);
            let (due, callback) = state.2.take().expect("a pending timer");
            state.0 = due;
            callback
        };
        callback();
    }

    fn armed(&self) -> Vec<bool> {
        lock(&self.inline).clone()
    }
}

/// The clock sessions get: [`ManualClock`] behind the `Arc` its timers keep.
struct Manual(Arc<ManualClock>);

impl Clock for Manual {
    fn now(&self) -> Instant {
        self.0.base + lock(&self.0.state).0
    }
    fn after(&self, delay: Duration, f: Callback) -> Box<dyn Timer> {
        self.0.arm(delay, f, false)
    }
    fn after_inline(&self, delay: Duration, f: Callback) -> Box<dyn Timer> {
        self.0.arm(delay, f, true)
    }
    fn ticker(&self, _period: Duration) -> Arc<dyn Ticker> {
        unimplemented!("not used by sessions")
    }
}

fn ping_options(interval: Duration, pong_timeout: Duration) -> Vec<SessionOption> {
    vec![SessionOption::PingInterval(interval), SessionOption::PongTimeout(pong_timeout)]
}

/// Over a non-blocking transport, the timer of a ping is armed for the
/// clock's own thread: the ping queues a frame and arms the next timer. The
/// timer of another deadline (the pong the ping asks for), and every timer of
/// a session whose transport may block, is armed for the pool.
#[test]
fn only_the_ping_of_a_nonblocking_session_is_armed_for_the_clocks_thread() {
    for nonblocking in [true, false] {
        let clock = ManualClock::new();
        let opts = ping_options(Duration::from_secs(3), Duration::from_secs(1));
        let (s, rx) = session(nonblocking, Arc::new(Manual(clock.clone())), opts);
        s.set_connected(true);

        // The first ping, then the pong it asks for, due before the next ping.
        s.start_timers();
        clock.fire();
        assert!(text(&next(&rx).0).starts_with(r#"{"type":"ping","message":"#));
        assert_eq!(vec![nonblocking, false], clock.armed(), "non-blocking: {nonblocking}");

        // The client is alive (D-242): the next ping is the earliest deadline.
        s.keepalive();
        assert_eq!(vec![nonblocking, false, nonblocking], clock.armed(), "non-blocking: {nonblocking}");
        clock.fire();
        assert!(text(&next(&rx).0).starts_with(r#"{"type":"ping","message":"#));

        // No pong in time: the session is disconnected, from the pong's timer.
        clock.fire();
        assert_eq!(r#"{"type":"disconnect","reason":"no_pong","reconnect":true}"#, text(&next(&rx).0));
        assert_eq!("close:1000", text(&next(&rx).0));
        assert!(s.is_closed());
        assert_eq!(vec![nonblocking, false, nonblocking, false], clock.armed(), "non-blocking: {nonblocking}");
    }
}

/// With the system's wheel, a non-blocking session's pings are written by
/// the wheel's thread, one after the other; a session whose transport may
/// block is pinged from the pool.
#[test]
fn a_nonblocking_sessions_pings_are_written_by_the_timer_thread() {
    for nonblocking in [true, false] {
        let wheel = TestWheel::new();
        let opts = ping_options(Duration::from_millis(20), Duration::ZERO);
        let (s, rx) = session(nonblocking, Arc::new(wheel.clone()), opts);
        s.set_connected(true);
        s.start_timers();
        for _ in 0..3 {
            let (frame, thread) = next(&rx);
            assert!(text(&frame).starts_with(r#"{"type":"ping","message":"#));
            assert_eq!(nonblocking, thread.as_deref() == Some(TIMER_THREAD), "{thread:?}");
        }
        // The recorder receives the frame before `send_ping` re-arms the next timer.
        crate::node::test_support::wait_until("one timer, for the next ping", || wheel.entries() == 1);
        s.disconnect_now("Read closed", CLOSE_NORMAL_CLOSURE);
        assert_eq!(0, wheel.entries());
    }
}

/// A ping that fails on the wheel's thread (the transport refuses the native
/// ping) disconnects the session from the pool: what detaching a session
/// calls may block.
#[test]
fn a_ping_that_fails_on_the_timer_thread_disconnects_from_the_pool() {
    let (tx, rx) = channel();
    let conn = Recorder { tx: Mutex::new(tx), nonblocking: true, broken_ping: true };
    let wheel = TestWheel::new();
    let s = session_over(conn, Arc::new(wheel.clone()), ping_options(Duration::from_millis(20), Duration::ZERO));
    s.edit(|_, settings| settings.native_ping = true);
    s.set_connected(true);
    s.start_timers();

    let (ping, thread) = next(&rx);
    assert!(text(&ping).starts_with(r#"{"type":"ping","message":"#));
    assert_eq!(Some(TIMER_THREAD), thread.as_deref());
    let (close, thread) = next(&rx);
    assert_eq!(format!("close:{CLOSE_ABNORMAL_CLOSURE}"), text(&close));
    assert_ne!(Some(TIMER_THREAD), thread.as_deref());
    crate::node::test_support::wait_until("the session closes", || s.is_closed());
    assert_eq!(0, wheel.entries());
}

/// A ping carries the time in the unit of the session's precision.
#[test]
fn pings_carry_the_time_in_the_sessions_precision() {
    let seconds = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    for (precision, unit) in
        [(PingPrecision::Sec, 1), (PingPrecision::Milli, 1000), (PingPrecision::Nano, 1_000_000_000)]
    {
        for nonblocking in [true, false] {
            let opts =
                vec![SessionOption::PingInterval(Duration::from_secs(3)), SessionOption::PingPrecision(precision)];
            let (s, rx) = session(nonblocking, ManualClock::new_clock(), opts);
            s.send_ping();
            let ping: serde_json::Value = serde_json::from_slice(&next(&rx).0.payload).unwrap();
            assert_eq!("ping", ping["type"]);
            let sent = ping["message"].as_u64().expect("a timestamp") / unit;
            assert!((seconds..=seconds + 60).contains(&sent), "{precision:?}: {ping}");
        }
    }
}

impl ManualClock {
    fn new_clock() -> Arc<dyn Clock> {
        Arc::new(Manual(Self::new()))
    }
}

/// Sessions of the JSON encoder pinged within a second get one frame, and
/// one frame answers each client's ping. Other encoders encode theirs.
#[test]
fn json_sessions_share_ping_and_pong_frames() {
    let opts = || vec![SessionOption::PingInterval(Duration::from_secs(3))];
    let (a, a_rx) = session(true, ManualClock::new_clock(), opts());
    let (b, b_rx) = session(true, ManualClock::new_clock(), opts());

    // Within one second, unless the clock moves to the next between the two,
    // or another session's ping (another test's) is the second's first at
    // the same moment: each of the two then has a frame of its own.
    let shared = (0..20).any(|_| {
        a.send_ping();
        b.send_ping();
        let (first, second) = (next(&a_rx).0, next(&b_rx).0);
        assert!(first.payload == second.payload || !Arc::ptr_eq(&first, &second));
        Arc::ptr_eq(&first, &second)
    });
    assert!(shared, "no two pings shared a frame");

    a.handle_client_ping();
    b.handle_client_ping();
    let (first, second) = (next(&a_rx).0, next(&b_rx).0);
    assert_eq!(r#"{"type":"pong"}"#, text(&first));
    assert_eq!(FrameType::Text, first.frame_type);
    assert!(Arc::ptr_eq(&first, &second));

    let mut opts = opts();
    opts.push(SessionOption::Encoder(Arc::new(MsgpackEncoder)));
    let (packed, rx) = session(true, ManualClock::new_clock(), opts);
    packed.send_ping();
    let ping = next(&rx).0;
    assert_eq!(FrameType::Binary, ping.frame_type);
    let decoded = cabby_core::encoders::msgpack::decode(&ping.payload).unwrap();
    assert_eq!("ping", decoded["type"]);
    assert!(decoded["message"].is_u64());
    packed.handle_client_ping();
    assert_eq!(MsgpackEncoder.encode(&Reply::pong()).unwrap(), *next(&rx).0);
}
