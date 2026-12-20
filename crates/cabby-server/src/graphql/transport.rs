//! Keep socket reads and hub deliveries in one ordered, bounded inbox.
//! A read permit holds back the next client message while a command runs.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use cabby_core::common::{Message, REMOTE_DISCONNECT_REASON, SLOW_CLIENT_REASON};
use cabby_core::encoders::{
    CachedEncodedMessage, EncodeError, EncodedMessageJson, Encoder, SentFrame, SharedFrame, no_frame,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use crate::{node, ws};

pub(super) enum Event {
    Input(Bytes, ws::ReadPermit),
    Broadcast(Arc<SentFrame>, u64, Option<OwnedSemaphorePermit>),
    Full,
}

pub(super) struct Inbox {
    tx: mpsc::UnboundedSender<Event>,
    budget: Option<Arc<Semaphore>>,
    pub failure: OnceLock<node::DisconnectReason>,
    pub ended: CancellationToken,
    full: AtomicBool,
    generation: AtomicU64,
}

impl Inbox {
    pub fn new(limit: u64) -> (Arc<Self>, mpsc::UnboundedReceiver<Event>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let budget = (limit != 0).then(|| Arc::new(Semaphore::new(limit.min(Semaphore::MAX_PERMITS as u64) as usize)));
        (
            Arc::new(Self {
                tx,
                budget,
                failure: OnceLock::new(),
                ended: CancellationToken::new(),
                full: AtomicBool::new(false),
                generation: AtomicU64::new(0),
            }),
            rx,
        )
    }

    // A client may reuse an operation ID. Each operation gets a distinct
    // generation and channel identifier so late frames from an earlier one are ignored.
    pub fn start_operation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::AcqRel) + 1
    }
}

fn disconnect(message: &dyn EncodedMessageJson) -> Option<SentFrame> {
    let msg = message.as_disconnect()?;
    match msg.reason.as_str() {
        // graphql-ws retries a 4403 but treats 4401 as final.
        REMOTE_DISCONNECT_REASON if !msg.reconnect => Some(SentFrame::close(4401, "Unauthorized")),
        SLOW_CLIENT_REASON => Some(SentFrame::close(1013, "Slow client")),
        _ => None,
    }
}

impl ws::InboundHandler for Inbox {
    fn on_message(self: Arc<Self>, msg: Bytes, permit: ws::ReadPermit) {
        let _ = self.tx.send(Event::Input(msg, permit));
    }
    fn on_end(self: Arc<Self>, err: node::ConnectionError) {
        if let Some(reason) = err.disconnect_reason() {
            let _ = self.failure.set(reason);
        }
        self.ended.cancel();
    }
}

impl Encoder for Inbox {
    fn id(&self) -> String {
        super::PROTOCOL.into()
    }

    fn encode_cached(&self, message: &CachedEncodedMessage) -> SharedFrame {
        if let Some(close) = disconnect(message.target()) {
            return Ok(Arc::new(close));
        }
        let generation = self.generation.load(Ordering::Acquire);
        // Share the hub's JSON until the owning task can check the operation
        // and decide whether this result ends it.
        if !self.full.load(Ordering::Relaxed)
            && message.target().as_reply().is_some_and(|r| r.message.is_some() || r.broadcast.is_some())
        {
            let frame = message.json_frame()?;
            let mut permit = None;
            if let Some(budget) = &self.budget {
                // Account for the queue entry and shared frame as well as its payload.
                const OVERHEAD: usize = 128;
                permit = u32::try_from(frame.payload.len().saturating_add(OVERHEAD))
                    .ok()
                    .and_then(|n| budget.clone().try_acquire_many_owned(n).ok());
                if permit.is_none() {
                    if !self.full.swap(true, Ordering::Relaxed) {
                        // Flush earlier deliveries before the close.
                        let _ = self.tx.send(Event::Full);
                    }
                    return Err(no_frame());
                }
            }
            let _ = self.tx.send(Event::Broadcast(frame, generation, permit));
        }
        Err(no_frame())
    }

    // The operation reads transmissions from the command result. Action
    // Cable confirmations, welcomes and disconnect messages stay off the wire.
    fn encode_transmission_optional(&self, _: &str) -> Result<Option<SentFrame>, EncodeError> {
        Ok(None)
    }
    fn encode_optional(&self, msg: &dyn EncodedMessageJson) -> Result<Option<SentFrame>, EncodeError> {
        Ok(disconnect(msg))
    }
    fn encode(&self, _: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        Err(no_frame())
    }
    fn encode_transmission(&self, _: &str) -> Result<SentFrame, EncodeError> {
        Err(no_frame())
    }
    fn decode(&self, _: &[u8]) -> Result<Message, EncodeError> {
        Err(no_frame())
    }
}
