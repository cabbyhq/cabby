//! Keep socket reads and hub deliveries in one ordered, bounded inbox.
//! A read permit holds back the next client message while a command runs.

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use cabby_core::common::Message;
use cabby_core::encoders::{
    CachedEncodedMessage, EncodeError, EncodedMessageJson, Encoder, SentFrame, SharedFrame, no_frame,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use crate::{node, ws};

pub(super) enum Event {
    Input(Bytes, ws::ReadPermit),
    Broadcast(Arc<SentFrame>, Option<OwnedSemaphorePermit>),
}

pub(super) struct Inbox {
    tx: mpsc::Sender<Event>,
    budget: Option<Arc<Semaphore>>,
    pub failure: OnceLock<node::DisconnectReason>,
    pub ended: CancellationToken,
    pub full: CancellationToken,
}

impl Inbox {
    pub fn new(limit: u64) -> (Arc<Self>, mpsc::Receiver<Event>) {
        let (tx, rx) = mpsc::channel(256);
        let budget = (limit != 0).then(|| Arc::new(Semaphore::new(limit.min(Semaphore::MAX_PERMITS as u64) as usize)));
        (
            Arc::new(Self {
                tx,
                budget,
                failure: OnceLock::new(),
                ended: CancellationToken::new(),
                full: CancellationToken::new(),
            }),
            rx,
        )
    }

    fn queue(&self, event: Event) {
        if self.tx.try_send(event).is_err() {
            self.full.cancel();
        }
    }
}

impl ws::InboundHandler for Inbox {
    fn on_message(&self, msg: Bytes, permit: ws::ReadPermit) {
        self.queue(Event::Input(msg, permit));
    }
    fn on_end(&self, err: node::ConnectionError) {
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
        // Share the hub's JSON until the owning task can check the operation
        // and decide whether this result ends it.
        if message.target().as_reply().is_some_and(|r| r.message.is_some()) {
            let frame = message.json_frame()?;
            let mut permit = None;
            if let Some(budget) = &self.budget {
                permit =
                    u32::try_from(frame.payload.len()).ok().and_then(|n| budget.clone().try_acquire_many_owned(n).ok());
                if permit.is_none() {
                    self.full.cancel();
                    return Err(no_frame());
                }
            }
            self.queue(Event::Broadcast(frame, permit));
        }
        Err(no_frame())
    }

    // The operation reads transmissions from the command result. Action
    // Cable confirmations, welcomes and disconnect messages stay off the wire.
    fn encode_transmission_optional(&self, _: &str) -> Result<Option<SentFrame>, EncodeError> {
        Ok(None)
    }
    fn encode_optional(&self, _: &dyn EncodedMessageJson) -> Result<Option<SentFrame>, EncodeError> {
        Ok(None)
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
