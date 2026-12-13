//! A bounded queue between a connection that receives pub/sub messages and
//! the task that hands them to the node (D-229).
//!
//! Pushing never blocks the connection. A message that finds the queue full
//! ([`Limits`]) is dropped, and the receiver hears of the drops in order:
//! one [`Received::Dropped`] while one is queued and not taken, after the
//! messages queued before its first drop, naming the channels of every drop
//! until it is taken (a drop folded into it may come after messages queued
//! behind it: the catch-up allows for that). A subscriber whose broker
//! keeps a shared history then reads the dropped messages back from it
//! (`CatchUp::dropped`). Items that are not messages (a connection's
//! notices) are kept whatever the queue holds and are not counted.
//!
//! A message counts against the message limit from the moment it is queued
//! until the receiver has handed it over ([`Outbox::handed`]), so messages
//! the receiver keeps back count too, and against the bytes limit until the
//! receiver takes it. A subscriber's queues (one per connection) share how
//! many messages it received and handed over ([`Receiving`]), which its
//! catch-up waits on ([`Backlog`]); both counts only grow (a message queued
//! once the receiver is gone counts as handed over at once).
//!
//! Each push costs three atomic loads and two additions on top of the
//! channel's own work, and each message taken and handed over an atomic
//! subtraction and an addition; drops take a lock.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::log_warn;
use cabby_core::logger::Logger;
use cabby_core::pubsub::Backlog;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, error::TryRecvError, unbounded_channel};

/// The most messages waiting for the node, when dropped ones are read back.
pub(crate) const CAPACITY: usize = 8192;
/// The most bytes of messages waiting for the node (as D-227).
pub(crate) const BYTES: usize = 64 << 20;
/// The most channels a notice names; drops on more count as on every one.
pub(crate) const CHANNELS_NAMED: usize = 1024;
/// Drops are logged at most this often per queue (the counts add up).
const WARN_EVERY: Duration = Duration::from_secs(1);

/// What a queue holds at most.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limits {
    messages: usize,
    bytes: usize,
}

impl Limits {
    /// [`CAPACITY`] messages and [`BYTES`] when the dropped messages are
    /// read back (`reading_back`), so that a burst is read from the history
    /// rather than held here; otherwise [`BYTES`] only, so that a burst of
    /// small messages is delivered late rather than lost.
    pub(crate) fn new(reading_back: bool) -> Self {
        Self { messages: if reading_back { CAPACITY } else { usize::MAX }, bytes: BYTES }
    }

    #[cfg(test)]
    pub(crate) fn of(messages: usize, bytes: usize) -> Self {
        Self { messages, bytes }
    }

    /// Whether a message of `size` bytes finds no room behind `queued`
    /// messages of `bytes` bytes. One message, however large, always fits in
    /// an empty queue.
    fn full(self, queued: usize, bytes: usize, size: usize) -> bool {
        queued >= self.messages || (bytes > 0 && bytes.saturating_add(size) > self.bytes)
    }
}

/// A queued message.
pub(crate) trait Item {
    /// Its size in bytes, counted against [`Limits`].
    fn size(&self) -> usize;
    /// The channel it came on, which a drop notice names; `None`: unknown
    /// (counts as every channel).
    fn channel(&self) -> Option<&str>;
}

/// The channels drops came on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Channels {
    /// These (at most [`CHANNELS_NAMED`]).
    Named(HashSet<Box<str>>),
    /// Any of them.
    All,
}

impl Default for Channels {
    fn default() -> Self {
        Self::Named(HashSet::new())
    }
}

impl Channels {
    fn add(&mut self, channel: Option<&str>) {
        if let (Self::Named(names), Some(channel)) = (&mut *self, channel) {
            if names.contains(channel) {
                return;
            }
            if names.len() < CHANNELS_NAMED {
                names.insert(channel.into());
                return;
            }
        }
        *self = Self::All;
    }

    /// What each channel maps to with `of`; `None` when that is every one
    /// (any channel, or one `of` maps to nothing).
    pub(crate) fn map<'a, U>(&'a self, of: impl Fn(&'a str) -> Option<U>) -> Option<Vec<U>> {
        match self {
            Self::Named(names) => names.iter().map(|c| of(c)).collect(),
            Self::All => None,
        }
    }
}

/// Messages dropped since the last notice.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Lost {
    pub(crate) count: u64,
    pub(crate) channels: Channels,
}

enum Slot<T> {
    /// A message and its size, counted against the limits.
    Message(T, usize),
    /// An item that is never dropped.
    Kept(T),
    /// Messages were dropped from here on.
    Dropped,
}

/// What the receiver takes.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Received<T> {
    Item(T),
    /// Messages were dropped here (logged already, at most once a second).
    Dropped(Lost),
}

/// How many messages a subscriber received and handed over, across its
/// connections' queues.
/// Each on a cache line of its own: the producer adds to one, the receiver
/// to the other.
#[derive(Debug, Default)]
struct Counts {
    received: Padded<AtomicU64>,
    handed: Padded<AtomicU64>,
}

#[derive(Debug, Default)]
#[repr(align(128))]
struct Padded<T>(T);

impl Backlog for Counts {
    fn received(&self) -> u64 {
        self.received.0.load(Ordering::Acquire)
    }

    fn handed(&self) -> u64 {
        self.handed.0.load(Ordering::Acquire)
    }
}

/// A subscriber's received messages: what its queues share.
#[derive(Clone)]
pub(crate) struct Receiving {
    counts: Arc<Counts>,
    log: Logger,
    /// What the drop warnings name as the source.
    source: &'static str,
}

impl Receiving {
    pub(crate) fn new(log: Logger, source: &'static str) -> Self {
        Self { counts: Arc::default(), log, source }
    }

    /// How far the subscriber is, for its catch-up.
    pub(crate) fn backlog(&self) -> Arc<dyn Backlog> {
        self.counts.clone()
    }

    /// A queue holding at most `limits`.
    pub(crate) fn queue<T: Item>(&self, limits: Limits) -> (Inbox<T>, Outbox<T>) {
        let (tx, rx) = unbounded_channel();
        let state = Arc::new(State {
            limits,
            counts: self.counts.clone(),
            bytes: AtomicUsize::new(0),
            drops: Mutex::default(),
        });
        let warned = Warned { log: self.log.clone(), source: self.source, at: None, unlogged: 0 };
        (Inbox { tx, state: state.clone() }, Outbox { rx, state, taken: 0, warned })
    }
}

struct State {
    limits: Limits,
    counts: Arc<Counts>,
    /// Bytes of the messages queued and not taken yet.
    bytes: AtomicUsize,
    drops: Mutex<Drops>,
}

#[derive(Default)]
struct Drops {
    lost: Lost,
    /// A notice is queued and not taken yet.
    noticed: bool,
}

/// The sending side. Its producer is one task at a time (a connection's
/// reader): a message it pushes after a drop is behind the drop's notice.
pub(crate) struct Inbox<T> {
    tx: UnboundedSender<Slot<T>>,
    state: Arc<State>,
}

/// The receiving side.
pub(crate) struct Outbox<T> {
    rx: UnboundedReceiver<Slot<T>>,
    state: Arc<State>,
    /// Messages taken and not handed over yet.
    taken: u64,
    warned: Warned,
}

impl<T: Item> Inbox<T> {
    /// Queues a message; false when the queue was full and it was dropped.
    /// A message queued once the receiver is gone is let go of.
    #[must_use]
    pub(crate) fn push(&self, item: T) -> bool {
        let state = &*self.state;
        let counts = &*state.counts;
        let size = item.size();
        let received = counts.received.0.load(Ordering::Acquire);
        let queued =
            usize::try_from(received.saturating_sub(counts.handed.0.load(Ordering::Acquire))).unwrap_or(usize::MAX);
        if state.limits.full(queued, state.bytes.load(Ordering::Relaxed), size) {
            self.lose(item.channel());
            return false;
        }
        counts.received.0.fetch_add(1, Ordering::AcqRel);
        state.bytes.fetch_add(size, Ordering::Relaxed);
        if self.tx.send(Slot::Message(item, size)).is_err() {
            // Nobody to take it: handed over at once, so that the counts
            // only grow.
            counts.handed.0.fetch_add(1, Ordering::AcqRel);
            state.bytes.fetch_sub(size, Ordering::Relaxed);
        }
        true
    }

    /// Notes a drop on `channel`; the first one since the last notice was
    /// taken queues a notice. One notice at a time, so that a queue that
    /// stays full takes and drops in turn without a notice per message.
    fn lose(&self, channel: Option<&str>) {
        let mut drops = self.state.drops.lock().unwrap_or_else(PoisonError::into_inner);
        drops.lost.count += 1;
        drops.lost.channels.add(channel);
        if !drops.noticed {
            drops.noticed = true;
            let _ = self.tx.send(Slot::Dropped);
        }
    }
}

impl<T> Inbox<T> {
    /// Queues an item that is never dropped.
    pub(crate) fn keep(&self, item: T) {
        let _ = self.tx.send(Slot::Kept(item));
    }
}

impl<T> Outbox<T> {
    /// The next item; `None` once the sender is gone and nothing is left.
    pub(crate) async fn recv(&mut self) -> Option<Received<T>> {
        let slot = self.rx.recv().await?;
        Some(self.take(slot))
    }

    /// The next item, if one is queued.
    pub(crate) fn try_recv(&mut self) -> Result<Received<T>, TryRecvError> {
        self.rx.try_recv().map(|slot| self.take(slot))
    }

    /// Items queued.
    pub(crate) fn len(&self) -> usize {
        self.rx.len()
    }

    /// `n` messages taken were handed over (or let go of): they no longer
    /// count against the message limit (their bytes stopped counting when
    /// they were taken).
    pub(crate) fn handed(&mut self, n: u64) {
        let n = n.min(self.taken);
        if n == 0 {
            return;
        }
        self.taken -= n;
        self.state.counts.handed.0.fetch_add(n, Ordering::AcqRel);
        self.warned.flush(false);
    }

    fn take(&mut self, slot: Slot<T>) -> Received<T> {
        match slot {
            Slot::Message(item, size) => {
                self.state.bytes.fetch_sub(size, Ordering::Relaxed);
                self.taken += 1;
                Received::Item(item)
            }
            Slot::Kept(item) => Received::Item(item),
            Slot::Dropped => {
                let lost = {
                    let mut drops = self.state.drops.lock().unwrap_or_else(PoisonError::into_inner);
                    drops.noticed = false;
                    std::mem::take(&mut drops.lost)
                };
                self.warned.note(lost.count);
                Received::Dropped(lost)
            }
        }
    }
}

impl<T> Drop for Outbox<T> {
    /// What it still holds is let go of.
    fn drop(&mut self) {
        self.rx.close();
        while let Ok(slot) = self.rx.try_recv() {
            if let Slot::Message(_, size) = slot {
                self.state.bytes.fetch_sub(size, Ordering::Relaxed);
                self.taken += 1;
            }
        }
        self.handed(self.taken);
        self.warned.flush(true);
    }
}

/// Logs drops at most once every [`WARN_EVERY`], with how many there were
/// since the last line.
struct Warned {
    log: Logger,
    source: &'static str,
    at: Option<Instant>,
    unlogged: u64,
}

impl Warned {
    fn note(&mut self, dropped: u64) {
        self.unlogged += dropped;
        self.flush(false);
    }

    /// Logs the drops not logged yet, when a line is due (or `now`): those
    /// within a second of the last line are logged with the next message
    /// handed over after it, or when the queue goes away.
    fn flush(&mut self, now: bool) {
        if self.unlogged == 0 || (!now && self.at.is_some_and(|at| at.elapsed() < WARN_EVERY)) {
            return;
        }
        let source = self.source;
        log_warn!(self.log, &format!("the node is not keeping up with {source}; dropped messages"), "dropped" => self.unlogged);
        (self.at, self.unlogged) = (Some(Instant::now()), 0);
    }
}

#[cfg(test)]
mod tests {
    use cabby_core::common::StreamMessage;
    use cabby_core::pubsub::{Dropped, Handler};

    use super::*;
    use crate::pubsub::delivery_support::Missed;

    /// A message on channel `.0` (`None`: unknown), of `.1` bytes.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Msg(Option<&'static str>, usize);

    impl Item for Msg {
        fn size(&self) -> usize {
            self.1
        }

        fn channel(&self) -> Option<&str> {
            self.0
        }
    }

    fn msg(n: usize) -> Msg {
        Msg(Some("a"), n)
    }

    fn queue<T: Item>(limits: Limits) -> (Receiving, Inbox<T>, Outbox<T>) {
        let receiving = Receiving::new(Logger::default(), "tests");
        let (inbox, outbox) = receiving.queue(limits);
        (receiving, inbox, outbox)
    }

    fn taken(outbox: &mut Outbox<Msg>) -> Vec<Received<Msg>> {
        std::iter::from_fn(|| outbox.try_recv().ok()).collect()
    }

    fn lost(count: u64, channels: &[&str]) -> Received<Msg> {
        Received::Dropped(Lost { count, channels: Channels::Named(channels.iter().map(|&c| c.into()).collect()) })
    }

    /// A full queue drops messages, never kept items; the receiver hears of
    /// the drops once per run, after the messages queued before it and
    /// before those queued after it, with their count and channels. A run
    /// that starts once the notice was taken gets a notice of its own.
    #[test]
    fn drops_are_noticed_in_order() {
        let (_, inbox, mut outbox) = queue(Limits::of(2, BYTES));
        assert!(inbox.push(msg(1)));
        assert!(inbox.push(msg(2)));
        assert!(!inbox.push(msg(3)));
        inbox.keep(msg(4));
        assert!(!inbox.push(Msg(Some("b"), 5)));
        assert_eq!(
            vec![Received::Item(msg(1)), Received::Item(msg(2)), lost(2, &["a", "b"]), Received::Item(msg(4))],
            taken(&mut outbox)
        );

        outbox.handed(1);
        assert!(inbox.push(msg(6)));
        assert!(!inbox.push(msg(7)));
        assert_eq!(vec![Received::Item(msg(6)), lost(1, &["a"])], taken(&mut outbox));
        outbox.handed(1);
        assert!(inbox.push(msg(8)), "room for one");
        assert_eq!(vec![Received::Item(msg(8))], taken(&mut outbox));
        assert_eq!(0, outbox.len());
    }

    /// A stream message, queued on the channel named after its stream.
    struct Live(StreamMessage);

    impl Item for Live {
        fn size(&self) -> usize {
            self.0.data.len()
        }

        fn channel(&self) -> Option<&str> {
            Some(&self.0.stream)
        }
    }

    /// A message of a stream nobody follows.
    fn elsewhere() -> Live {
        Live(StreamMessage { stream: "elsewhere".into(), data: "x".into(), offset: 1, ..Default::default() })
    }

    /// Hands at most `n` items of `outbox` to `missed`'s catch-up, as a
    /// subscriber does (the messages of [`Missed::STREAM`] only); how many
    /// drop notices there were.
    fn hand(outbox: &mut Outbox<Live>, missed: &Missed, n: usize) -> usize {
        let mut notices = 0;
        for _ in 0..n {
            match outbox.try_recv() {
                Ok(Received::Item(Live(msg))) => {
                    if &*msg.stream == Missed::STREAM {
                        Handler::broadcast(missed.catch_up.as_ref(), &msg);
                    }
                    outbox.handed(1);
                }
                Ok(Received::Dropped(lost)) => {
                    notices += 1;
                    match lost.channels.map(Some) {
                        Some(streams) => missed.catch_up.dropped(Dropped::Streams(&streams)),
                        None => missed.catch_up.dropped(Dropped::All),
                    }
                }
                Err(_) => break,
            }
        }
        notices
    }

    /// A drop folded into a notice queued before a stream's first message
    /// (here the queue holds one message) reaches the catch-up before that
    /// message: the stream has no position then, and once the message gives
    /// it one, it is read from there, so it still gets every message once,
    /// in order.
    #[test]
    fn a_drop_noticed_before_a_streams_first_message_is_read_back() {
        let missed = Missed::unseen(3, 3);
        let (_, inbox, mut outbox) = queue(Limits::of(1, BYTES));
        assert!(inbox.push(elsewhere()));
        assert!(!inbox.push(elsewhere()), "noticed");
        assert_eq!(0, hand(&mut outbox, &missed, 1));
        assert!(inbox.push(Live(missed.live(1))), "behind the notice");
        assert!(!inbox.push(Live(missed.live(2))), "folded into the notice, ahead of 1");
        assert_eq!(1, hand(&mut outbox, &missed, usize::MAX));
        assert!(inbox.push(Live(missed.live(3))));
        hand(&mut outbox, &missed, usize::MAX);
        // 1 handed over, 2 (and 3, held meanwhile) read back.
        missed.assert_every_message_once(2);
    }

    /// A hot stream whose messages come twice as fast as they are handed
    /// over: once the queue is full, it takes and drops in turn. Every
    /// message reaches the node once, in order (the history keeps them all),
    /// with one notice for each time the receiver gets through the queue,
    /// not one per message taken.
    #[test]
    fn a_queue_that_stays_full_delivers_every_message_with_few_notices() {
        const COUNT: u64 = 8000;
        const QUEUED: usize = 100;
        let missed = Missed::new(COUNT);
        let (_, inbox, mut outbox) = queue(Limits::of(QUEUED, BYTES));
        let mut notices = 0;
        for offset in 2..=COUNT {
            let _ = inbox.push(Live(missed.live(offset)));
            if offset % 2 == 0 {
                notices += hand(&mut outbox, &missed, 1);
            }
        }
        notices += hand(&mut outbox, &missed, usize::MAX);
        missed.assert_every_message_once(COUNT as usize);
        let most = COUNT as usize / QUEUED;
        assert!(notices <= most, "{notices} notices, at most {most} expected");
    }

    /// A message pushed once the receiver is gone counts as received and
    /// handed over at once: the counts only grow, so a mark taken from
    /// `received` at any moment is reached.
    #[test]
    fn a_mark_taken_while_messages_are_let_go_of_is_reached() {
        const PUSHES: u64 = 200_000;
        let (receiving, inbox, outbox) = queue(Limits::of(CAPACITY, BYTES));
        drop(outbox);
        let backlog = receiving.backlog();
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let marks = {
            let (backlog, done) = (receiving.backlog(), done.clone());
            std::thread::spawn(move || {
                let mut highest = 0;
                while !done.load(Ordering::Acquire) {
                    highest = highest.max(backlog.received());
                }
                highest
            })
        };
        for _ in 0..PUSHES {
            assert!(inbox.push(msg(1)));
        }
        done.store(true, Ordering::Release);
        let highest = marks.join().unwrap();
        assert!(backlog.handed() >= highest, "mark {highest} never reached: {} handed over", backlog.handed());
        assert_eq!((PUSHES, PUSHES), (backlog.received(), backlog.handed()));
    }

    /// A message counts until it is handed over, not until it is taken; a
    /// queue that goes away lets go of what it held.
    #[test]
    fn messages_count_until_handed_over() {
        let (receiving, inbox, mut outbox) = queue(Limits::of(1, BYTES));
        assert!(inbox.push(msg(1)));
        assert_eq!(1, taken(&mut outbox).len());
        assert!(!inbox.push(msg(2)), "taken, not handed over");
        outbox.handed(1);
        assert!(inbox.push(msg(3)));
        let backlog = receiving.backlog();
        assert_eq!((2, 1), (backlog.received(), backlog.handed()));
        drop(outbox);
        assert_eq!((2, 2), (backlog.received(), backlog.handed()));

        let (receiving, inbox, outbox) = queue(Limits::of(1, BYTES));
        drop(outbox);
        assert!(inbox.push(msg(1)), "nobody to receive it: let go of");
        let backlog = receiving.backlog();
        assert_eq!((1, 1), (backlog.received(), backlog.handed()));
    }

    /// Drops within a second of the last warning are not lost to the log:
    /// they are logged with a message handed over once a line is due (or
    /// when the queue goes away).
    #[test]
    fn drops_within_a_second_are_logged_later() {
        let (_, inbox, mut outbox) = queue(Limits::of(1, BYTES));
        for _ in 0..2 {
            assert!(inbox.push(msg(1)));
            assert!(!inbox.push(msg(2)));
            taken(&mut outbox);
            outbox.handed(1);
        }
        assert_eq!(1, outbox.warned.unlogged, "the second drop waits for its line");
        assert!(inbox.push(msg(3)));
        taken(&mut outbox);
        outbox.warned.at = outbox.warned.at.map(|at| at - WARN_EVERY);
        outbox.handed(1);
        assert_eq!(0, outbox.warned.unlogged, "logged with the next message");
    }

    /// The bytes queued are bounded too; a message larger than the bound
    /// fits only in an empty queue. Without a message limit, only bytes
    /// count.
    #[test]
    fn bytes_are_bounded() {
        let (_, inbox, mut outbox) = queue(Limits::of(usize::MAX, 10));
        assert!(inbox.push(msg(25)), "alone");
        assert!(!inbox.push(msg(1)));
        taken(&mut outbox);
        for n in 0..10 {
            assert!(inbox.push(msg(1)), "{n}");
        }
        assert!(!inbox.push(msg(1)));
        assert_eq!(Limits::of(usize::MAX, BYTES), Limits::new(false));
        assert_eq!(Limits::of(CAPACITY, BYTES), Limits::new(true));
    }

    /// A notice names at most [`CHANNELS_NAMED`] channels; past that, or for
    /// a message of no known channel, it names them all.
    #[test]
    fn a_notice_names_a_bounded_set_of_channels() {
        let mut channels = Channels::default();
        let names: Vec<String> = (0..CHANNELS_NAMED).map(|n| n.to_string()).collect();
        for name in &names {
            channels.add(Some(name));
            channels.add(Some(name));
        }
        assert_eq!(Some(CHANNELS_NAMED), channels.map(Some).map(|c| c.len()));
        channels.add(Some("one more"));
        assert_eq!(Channels::All, channels);
        let mut unknown = Channels::default();
        unknown.add(None);
        assert_eq!(None, unknown.map(Some));
        let named = Channels::Named(["a".into(), "b".into()].into());
        assert_eq!(None, named.map(|c| (c == "a").then_some(c)), "b maps to nothing");
    }
}
