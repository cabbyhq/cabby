//! A bounded queue between a connection that receives pub/sub messages and
//! the task that hands them to the node (D-229).
//!
//! Pushing never blocks the connection. At most [`CAPACITY`] messages wait; a
//! message that finds the queue full is dropped, and the receiver hears of
//! the drops in order: one [`Received::Dropped`] per run of drops, after the
//! messages queued before its first drop and before any queued after it. A
//! subscriber whose broker keeps a shared history then reads the dropped
//! messages back from it (`CatchUp::dropped`). Items that are not messages
//! (a connection's notices) are kept whatever the queue holds and are not
//! counted.
//!
//! Each push costs one atomic increment on top of the channel's own work,
//! and each message taken one decrement.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use cabby_core::log_warn;
use cabby_core::logger::Logger;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, error::TryRecvError, unbounded_channel};

/// Received messages waiting for the node, per connection.
pub(crate) const CAPACITY: usize = 8192;

enum Slot<T> {
    /// A message, counted in [`State::queued`].
    Message(T),
    /// An item that is never dropped.
    Kept(T),
    /// Messages were dropped from here on.
    Dropped,
}

/// What the receiver takes.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Received<T> {
    Item(T),
    /// This many messages were dropped since the last such notice (0 when
    /// an earlier notice counted them already).
    Dropped(u64),
}

struct State {
    capacity: usize,
    /// Messages queued and not taken yet.
    queued: AtomicUsize,
    /// Messages dropped since the last notice was taken.
    dropped: AtomicU64,
    /// A drop notice is queued and not taken yet.
    noticed: AtomicBool,
}

/// The sending side, for one producer (a connection's reader).
pub(crate) struct Inbox<T> {
    tx: UnboundedSender<Slot<T>>,
    state: Arc<State>,
}

/// The receiving side.
pub(crate) struct Outbox<T> {
    rx: UnboundedReceiver<Slot<T>>,
    state: Arc<State>,
}

/// A queue holding at most `capacity` messages.
pub(crate) fn bounded<T>(capacity: usize) -> (Inbox<T>, Outbox<T>) {
    let (tx, rx) = unbounded_channel();
    let state = Arc::new(State {
        capacity,
        queued: AtomicUsize::new(0),
        dropped: AtomicU64::new(0),
        noticed: AtomicBool::new(false),
    });
    (Inbox { tx, state: state.clone() }, Outbox { rx, state })
}

impl<T> Inbox<T> {
    /// Queues a message; false when the queue is full and it was dropped.
    #[must_use]
    pub(crate) fn push(&self, item: T) -> bool {
        let state = &*self.state;
        if state.queued.fetch_add(1, Ordering::Relaxed) >= state.capacity {
            state.queued.fetch_sub(1, Ordering::Relaxed);
            state.dropped.fetch_add(1, Ordering::Relaxed);
            if !state.noticed.swap(true, Ordering::AcqRel) {
                let _ = self.tx.send(Slot::Dropped);
            }
            return false;
        }
        let _ = self.tx.send(Slot::Message(item));
        true
    }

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

    fn take(&self, slot: Slot<T>) -> Received<T> {
        let state = &*self.state;
        match slot {
            Slot::Message(item) => {
                state.queued.fetch_sub(1, Ordering::Relaxed);
                Received::Item(item)
            }
            Slot::Kept(item) => Received::Item(item),
            Slot::Dropped => {
                // Cleared first: a drop after this queues a notice of its
                // own, or is counted in this one.
                state.noticed.store(false, Ordering::Release);
                Received::Dropped(state.dropped.swap(0, Ordering::AcqRel))
            }
        }
    }
}

/// Logs a [`Received::Dropped`] notice: `dropped` messages from `source`
/// that the node did not keep up with.
pub(crate) fn warn_dropped(log: &Logger, source: &str, dropped: u64) {
    log_warn!(log, &format!("the node is not keeping up with {source}; dropped messages"), "dropped" => dropped);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn taken(outbox: &mut Outbox<i32>) -> Vec<Received<i32>> {
        std::iter::from_fn(|| outbox.try_recv().ok()).collect()
    }

    /// A full queue drops messages, never kept items; the receiver hears of
    /// the drops once per run, after the messages queued before it and
    /// before those queued after it, with their count. A run that starts
    /// once the notice was taken gets a notice of its own.
    #[test]
    fn drops_are_noticed_in_order() {
        let (inbox, mut outbox) = bounded(2);
        assert!(inbox.push(1));
        assert!(inbox.push(2));
        assert!(!inbox.push(3));
        inbox.keep(4);
        assert!(!inbox.push(5));
        assert_eq!(
            vec![Received::Item(1), Received::Item(2), Received::Dropped(2), Received::Item(4)],
            taken(&mut outbox)
        );

        assert!(inbox.push(6));
        assert!(inbox.push(7));
        assert!(!inbox.push(8));
        assert_eq!(Ok(Received::Item(6)), outbox.try_recv());
        assert!(inbox.push(9), "room for one");
        assert_eq!(vec![Received::Item(7), Received::Dropped(1), Received::Item(9)], taken(&mut outbox));
        assert_eq!(0, outbox.len());
    }
}
