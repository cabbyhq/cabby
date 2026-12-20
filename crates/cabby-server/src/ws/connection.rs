//! A WebSocket connection as a node transport (upstream `ws.Connection`).
//!
//! # Design
//!
//! One Tokio task per connection (the *io loop*, [`run`]) owns the socket: it
//! writes queued frames, reads messages and answers control frames. Nothing else
//! touches the socket, so there is no lock around it and no second task.
//!
//! The node's [`Connection`] interface is synchronous (`write` with a deadline,
//! blocking `read`), so the connection hands work to the io loop through a small
//! shared state: a mutex-protected queue of at most [`MAX_QUEUED`] outgoing
//! frames and a single inbound slot, a condition variable for the synchronous
//! callers, and a [`Notify`] waking the io loop.
//!
//! * **Push-model reads.** A server does not block a thread on [`Connection::read`]:
//!   it registers an [`InboundHandler`] ([`WsConnection::set_inbound_handler`]),
//!   and the io loop hands each message to it together with a [`ReadPermit`]. The
//!   io loop reads the next message only once the permit is dropped (the message
//!   has been executed), so messages are processed one at a time, in order, and
//!   the client is pushed back through TCP while its commands run. The end of the
//!   connection is reported once, after the last message. A message executed before
//!   the handler returns (a client ping) costs no wake-up: the io loop, which called
//!   the handler, looks at the state again before it waits.
//!
//! * **Back-pressure both ways.** A writer blocks (until its deadline) while the
//!   outgoing queue is full, so slow clients push back on the session's own
//!   pending-size accounting as with Go's synchronous writes. Sessions use the
//!   non-blocking variant ([`Connection::try_write_frame`]): a full queue refuses
//!   the frame, and the connection calls the session's writable handler once the
//!   io loop has taken the queued frames. Ping control frames are queued even
//!   when the queue is full (one per ping interval), so they never wait. The io loop stops
//!   reading from the socket while the inbound slot is full, so a slow reader
//!   pushes back on the client through TCP, as with Go's `ReadMessage`.
//! * **Reading between batches.** The io loop does not read while it writes a batch.
//!   With nothing to write it waits for a message. When frames are queued again
//!   whenever a batch is written, it looks at its reader once before each next batch:
//!   at most one message (text, binary, ping, pong or close) is handled per batch
//!   written. So a client that is behind with reading is still heard, and one that
//!   sends without pause cannot hold its own frames back. A look that finds nothing
//!   makes no system call (tokio knows that the socket is not readable), and there is
//!   none when the loop waited for a message since the last batch. Nothing is read
//!   once the loop sees that a close frame is requested; a close frame or the end of the
//!   stream read between batches ends the connection, before the next batch, without
//!   writing the frames still queued, as in Go.
//! * **Batching.** The io loop takes every queued frame at once and writes them with
//!   one write and one flush: a fan-out burst becomes one system call (with TLS, one
//!   write of records).
//! * **Pre-framed writes.** Server frames are not masked and permessage-deflate is
//!   never negotiated, so a frame is a header of 2 to 10 bytes and the payload as it
//!   is. A queued frame carries its header and shares the hub's `Bytes` payload
//!   (`SentFrame::payload`; the `&[u8]` methods of the node interface must copy once
//!   into a `Bytes`). A batch of up to [`SMALL_BATCH`] bytes is put together on the
//!   stack and written as one buffer, which costs less than the list of a vectored
//!   write (rustls even allocates one); a larger one is written with a vectored write,
//!   its payloads copied only by the kernel (or encrypted).
//! * **Deadlines.** Each frame carries how long its write may take, and a batch
//!   has one deadline, the earliest of its frames', across its write and flush: the
//!   connection fails when they take longer, whether or not the client takes some
//!   bytes. Frames queued by [`Connection::try_write_frame`] carry a timeout that
//!   starts when the io loop starts writing their batch, as Go sets the deadline when
//!   it writes: producers do not read the clock, and a batch reads it only if the socket
//!   does not take it at once (nearly every batch is). A frame
//!   that waits in the queue does so behind the batch being written (or a pong),
//!   whose own deadline bounds that wait. Blocking writers, which wait for space in
//!   the queue, and pings bring a deadline that covers the wait as well. So a ping
//!   never gives the data around it more than its write timeout, and the connection
//!   fails when a ping is not written by its deadline, as in Go (`WriteControl` waits
//!   for the writer until then). A ping that is overdue when its batch starts costs
//!   the connection only if the socket does not take the batch at once.
//! * **Close.** [`WsConnection::close`] queues the close frame behind the frames
//!   already queued, then waits (at most 1s, upstream `CloseWithReason`) until it
//!   is written and the socket is closed, so a shutdown flushes close frames before
//!   the process exits. A close requested without waiting is written even when the
//!   last handle is dropped before the io loop gets to it; without a close
//!   requested, dropping the last handle drops the socket.
//!
//! # One writer
//!
//! Everything written to the socket is written by the io loop, one write after the
//! other: a batch, the pong of a ping it has just read, a close frame. Each write
//! returns successfully only after its last byte is written and flushed, and one that
//! fails or takes too long, perhaps in the middle of a frame, ends the connection
//! (gorilla's ping handler also fails the read then), so no frame ever lands inside
//! another one.
//!
//! # Memory
//!
//! An idle connection is the task of its io loop (the socket, the [`FrameReader`] with
//! its buffer, see `reader.rs`) and the shared state, with room for at most
//! [`KEPT_FRAMES`] queued frames. What is needed now and then only (the timer of a write
//! that waits, a pong, a close frame) is boxed when it comes to that: in the task it would
//! take room in every connection.
//!
//! Error texts follow gorilla/websocket (e.g. `websocket: close 1000 (normal)`),
//! so [`is_close_error`] can tell expected closures apart, like upstream
//! `ws.IsCloseError`.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;

use super::reader::{FIN, FrameReader, Incoming, OP_BINARY, OP_CLOSE, OP_PING, OP_PONG, OP_TEXT, ReadEnd};
use super::{FrameType, SentFrame};
use crate::node::{Connection, ConnectionError, SessionReader, deadline_after};

/// Upstream `CloseNormalClosure`.
pub const CLOSE_NORMAL_CLOSURE: i32 = 1000;
/// Upstream `CloseGoingAway`.
pub const CLOSE_GOING_AWAY: i32 = 1001;
/// gorilla `CloseProtocolError`.
pub const CLOSE_PROTOCOL_ERROR: i32 = 1002;
/// gorilla `CloseNoStatusReceived`.
pub const CLOSE_NO_STATUS_RECEIVED: i32 = 1005;
/// Upstream `CloseAbnormalClosure`.
pub const CLOSE_ABNORMAL_CLOSURE: i32 = 1006;
/// gorilla `CloseInvalidFramePayloadData`.
pub const CLOSE_INVALID_FRAME_PAYLOAD_DATA: i32 = 1007;
/// gorilla `CloseMessageTooBig`.
pub const CLOSE_MESSAGE_TOO_BIG: i32 = 1009;
/// Upstream `CloseInternalServerErr`.
pub const CLOSE_INTERNAL_SERVER_ERR: i32 = 1011;
/// gorilla `CloseTryAgainLater`.
pub const CLOSE_TRY_AGAIN_LATER: i32 = 1013;

/// Outgoing frames queued before writers block.
pub const MAX_QUEUED: usize = 8;

/// Outgoing frames an idle connection keeps room for: none until the first one, then
/// what its usual batch takes, up to this many.
const KEPT_FRAMES: usize = 4;

/// The largest batch (in bytes) copied into one buffer to be written.
const SMALL_BATCH: usize = 4096;

/// How long writing a close frame may take (upstream `CloseWithReason`).
const CLOSE_DEADLINE: Duration = Duration::from_secs(1);

/// How long writing a pong may take (gorilla `writeWait`).
const PONG_DEADLINE: Duration = Duration::from_secs(1);

/// A write missed its deadline (Go network errors).
const ERR_TIMEOUT: &str = "i/o timeout";

/// gorilla `ErrCloseSent`.
const ERR_CLOSE_SENT: &str = "websocket: close sent";

/// Whether a read error is a closure clients cause routinely: normal closure,
/// going away (page closed) or no status (upstream `ws.IsCloseError`).
pub fn is_close_error(err: &ConnectionError) -> bool {
    [CLOSE_NORMAL_CLOSURE, CLOSE_GOING_AWAY, CLOSE_NO_STATUS_RECEIVED]
        .iter()
        .any(|code| err.0.strip_prefix("websocket: close ").is_some_and(|rest| rest.starts_with(&format!("{code} "))))
}

/// gorilla `CloseError.Error()`.
fn close_error_text(code: u16, reason: &str) -> String {
    let name = match code {
        1000 => " (normal)",
        1001 => " (going away)",
        1002 => " (protocol error)",
        1003 => " (unsupported data)",
        1005 => " (no status)",
        1006 => " (abnormal closure)",
        1007 => " (invalid payload data)",
        1008 => " (policy violation)",
        1009 => " (message too big)",
        1010 => " (mandatory extension missing)",
        1011 => " (internal server error)",
        1015 => " (TLS handshake error)",
        _ => "",
    };
    if reason.is_empty() {
        format!("websocket: close {code}{name}")
    } else {
        format!("websocket: close {code}{name}: {reason}")
    }
}

/// Receives a connection's messages in push mode (see the module docs).
pub trait InboundHandler: Send + Sync {
    /// A text or binary message. The io loop reads the next one after `permit`
    /// is dropped. Called on the io loop: hand the work over, do not block.
    fn on_message(self: Arc<Self>, msg: Bytes, permit: ReadPermit);
    /// The connection ended (the read error, e.g. a close); called once, after
    /// the last message.
    fn on_end(self: Arc<Self>, err: ConnectionError);
}

/// A session's push-model reader takes the connection's messages directly: the
/// Action Cable and Pusher endpoints serve sessions without a reader thread.
impl InboundHandler for SessionReader {
    fn on_message(self: Arc<Self>, msg: Bytes, permit: ReadPermit) {
        self.message(msg, permit);
    }

    fn on_end(self: Arc<Self>, err: ConnectionError) {
        self.end(err);
    }
}

/// Permission for the io loop to read the next message (push mode): dropping
/// it resumes reading.
pub struct ReadPermit(Weak<Shared>);

impl Drop for ReadPermit {
    fn drop(&mut self) {
        if let Some(shared) = self.0.upgrade() {
            let delivering = {
                let mut state = shared.lock();
                state.inflight = false;
                state.delivering
            };
            if !delivering {
                shared.wake.notify_one();
            }
        }
    }
}

/// The header of a server frame (RFC 6455 section 5.2): FIN set, no extension
/// bits (permessage-deflate is never negotiated) and no mask, so 2, 4 or 10 bytes.
struct FrameHeader([u8; 10]);

impl FrameHeader {
    /// The header of a frame with `len` payload bytes.
    fn new(opcode: u8, len: usize) -> Self {
        let mut header = [0; 10];
        header[0] = FIN | opcode;
        match len {
            0..=125 => header[1] = len as u8,
            126..=0xffff => {
                header[1] = 126;
                header[2..4].copy_from_slice(&(len as u16).to_be_bytes());
            }
            _ => {
                header[1] = 127;
                header[2..].copy_from_slice(&(len as u64).to_be_bytes());
            }
        }
        Self(header)
    }

    fn bytes(&self) -> &[u8] {
        let len = match self.0[1] {
            126 => 4,
            127 => 10,
            _ => 2,
        };
        &self.0[..len]
    }
}

/// How long writing a frame may take.
#[derive(Clone, Copy)]
enum WriteLimit {
    /// Until then (the deadline of a blocking writer, which started with its wait for
    /// space, or of a ping).
    Until(Instant),
    /// This many nanoseconds (up to about 584 years) from the start of its batch's
    /// write. A bare `u64` fits beside `Instant`'s niche, unlike a `Duration`: a
    /// queued frame stays at 64 bytes.
    Within(u64),
}

impl WriteLimit {
    fn within(timeout: Duration) -> Self {
        WriteLimit::Within(u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX))
    }
}

/// The deadline of a batch whose write starts now: the earliest of its frames'
/// limits. Reads the clock at most once.
fn batch_deadline(batch: &[Outbound]) -> Option<Instant> {
    let (mut until, mut within) = (None, None);
    for frame in batch {
        match frame.limit {
            WriteLimit::Until(at) => until = Some(until.map_or(at, |u: Instant| u.min(at))),
            WriteLimit::Within(nanos) => within = Some(within.map_or(nanos, |w: u64| w.min(nanos))),
        }
    }
    [until, within.map(|nanos| deadline_after(Duration::from_nanos(nanos)))].into_iter().flatten().min()
}

/// A queued frame: its header and the shared payload, ready to be written.
struct Outbound {
    header: FrameHeader,
    payload: Bytes,
    limit: WriteLimit,
}

impl Outbound {
    fn new(opcode: u8, payload: Bytes, limit: WriteLimit) -> Self {
        Self { header: FrameHeader::new(opcode, payload.len()), payload, limit }
    }

    fn data(text: bool, payload: Bytes, limit: WriteLimit) -> Self {
        Self::new(if text { OP_TEXT } else { OP_BINARY }, payload, limit)
    }

    /// A ping without a payload.
    fn ping(limit: WriteLimit) -> Self {
        Self::new(OP_PING, Bytes::new(), limit)
    }

    /// How many bytes it has on the wire.
    fn len(&self) -> usize {
        self.header.bytes().len() + self.payload.len()
    }

    /// The bytes on the wire.
    fn parts(&self) -> impl Iterator<Item = &[u8]> {
        [self.header.bytes(), &self.payload].into_iter().filter(|part| !part.is_empty())
    }
}

#[derive(Default)]
struct State {
    out: VecDeque<Outbound>,
    inbound: Option<Bytes>,
    /// A close frame to send after the queued frames.
    close: Option<(i32, String)>,
    /// Close requested: later writes fail.
    closing: bool,
    /// Every handle is gone: drop the socket.
    abandoned: bool,
    /// The io loop is handing a message to the inbound handler, and will look at this
    /// state again before it waits: a permit dropped meanwhile need not wake it.
    delivering: bool,
    /// The io loop has ended; the error reads return.
    done: Option<String>,
    /// Synchronous callers parked on `Shared::cond` (avoids waking on every
    /// write batch when no blocking caller is waiting).
    cond_waiters: usize,
    /// Released when the connection ends: it usually holds the session, which
    /// holds this connection.
    pong_handler: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Push mode: receives messages instead of the inbound slot. Released (after
    /// `on_end`) when the connection ends, like the pong handler.
    inbound_handler: Option<Arc<dyn InboundHandler>>,
    /// Push mode: a message is being processed (its permit is alive).
    inflight: bool,
    /// Called when a refused non-blocking write may succeed (or the connection
    /// ended). Released when the connection ends.
    writable_handler: Option<Arc<dyn Fn() + Send + Sync>>,
    /// A non-blocking write was refused since the last call of the handler.
    want_writable: bool,
}

impl State {
    /// Why nothing more can be written, if so.
    fn refusal(&self) -> Option<ConnectionError> {
        match &self.done {
            Some(err) => Some(ConnectionError(err.clone())),
            None => self.closing.then(|| ConnectionError(ERR_CLOSE_SENT.to_owned())),
        }
    }

    /// Queues a frame: whether it is the only one, so that the io loop must be woken.
    fn enqueue(&mut self, frame: Outbound) -> bool {
        if self.out.capacity() == 0 {
            // Most connections never have two frames queued.
            self.out.reserve_exact(1);
        }
        self.out.push_back(frame);
        self.out.len() == 1
    }
}

struct Shared {
    state: Mutex<State>,
    /// Synchronous callers: space in the queue, an inbound message, the end.
    cond: Condvar,
    /// Wakes the io loop: a frame queued, the inbound slot freed, close requested.
    wake: Notify,
    /// The io loop's task, so a close requested from it does not wait for itself.
    io_task: OnceLock<tokio::task::Id>,
    /// Shared with the endpoint's list; `None`: none was negotiated.
    subprotocol: Option<Arc<str>>,
    /// How many [`WsConnection`]s there are: the io loop, which holds this state too,
    /// is none.
    handles: AtomicUsize,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes what the io loop does next, in one lock: the queued frames go to `batch`,
    /// which is empty, and writers waiting for room are told. `None`: the connection was
    /// abandoned.
    fn take_work(&self, batch: &mut VecDeque<Outbound>) -> Option<Work> {
        let mut state = self.lock();
        state.delivering = false;
        let close = state.close.is_some();
        // A close requested before the last handle was dropped is still sent, after the
        // frames queued before it (the handle that asked for it, as a session that
        // refuses a client does, may be gone by now).
        if state.abandoned && !close {
            return None;
        }
        take_frames(&mut state.out, batch);
        let work = Work { close, can_read: state.inbound.is_none() && !state.inflight };
        if batch.is_empty() {
            return Some(work);
        }
        let waiters = state.cond_waiters > 0;
        let refused = std::mem::take(&mut state.want_writable);
        let writable = state.writable_handler.as_ref().filter(|_| refused).cloned();
        drop(state);
        if waiters {
            self.cond.notify_all();
        }
        if let Some(handler) = writable {
            handler();
        }
        Some(work)
    }

    fn finish(&self, reason: String) {
        // Released first (and outside the lock: it may drop the session), so
        // whoever sees the connection ended also sees it released.
        let pong_handler = self.lock().pong_handler.take();
        drop(pong_handler);

        let mut state = self.lock();
        let reason = state.done.get_or_insert(reason).clone();
        state.closing = true;
        state.out = VecDeque::new();
        let late = state.pong_handler.take();
        let inbound = state.inbound_handler.take();
        let writable = state.writable_handler.take();
        let refused = std::mem::take(&mut state.want_writable);
        drop(state);
        self.cond.notify_all();
        drop(late);
        // A writer waiting for space finds out that the connection failed.
        if let Some(handler) = writable.filter(|_| refused) {
            handler();
        }
        if let Some(handler) = inbound {
            handler.on_end(ConnectionError(reason));
        }
    }
}

/// A WebSocket connection (upstream `ws.Connection`); cheap to clone. The socket is
/// dropped with the last clone (a session that never closed its connection must not
/// leave the io loop running).
pub struct WsConnection {
    shared: Arc<Shared>,
}

impl Clone for WsConnection {
    fn clone(&self) -> Self {
        self.shared.handles.fetch_add(1, Ordering::Relaxed);
        Self { shared: Arc::clone(&self.shared) }
    }
}

impl Drop for WsConnection {
    fn drop(&mut self) {
        if self.shared.handles.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.lock().abandoned = true;
            self.shared.wake.notify_one();
        }
    }
}

impl std::fmt::Debug for WsConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsConnection").field("subprotocol", &self.subprotocol()).finish_non_exhaustive()
    }
}

impl WsConnection {
    /// A connection and the shared state its io loop ([`run`]) needs.
    fn new(subprotocol: Option<Arc<str>>) -> (WsConnection, Arc<Shared>) {
        let shared = Arc::new(Shared {
            state: Mutex::default(),
            cond: Condvar::new(),
            wake: Notify::new(),
            io_task: OnceLock::new(),
            subprotocol,
            handles: AtomicUsize::new(1),
        });
        (WsConnection { shared: Arc::clone(&shared) }, shared)
    }

    /// The negotiated subprotocol (`""`: none; upstream `Conn.Subprotocol`).
    pub fn subprotocol(&self) -> &str {
        self.shared.subprotocol.as_deref().unwrap_or_default()
    }

    /// Runs `handler` for every pong received (upstream `SetPongHandler`),
    /// replacing any previous one. It runs on the io loop: keep it short and
    /// non-blocking. It is released when the connection ends, so it may hold the
    /// session.
    pub fn set_pong_handler(&self, handler: impl Fn() + Send + Sync + 'static) {
        let mut state = self.shared.lock();
        if state.done.is_none() {
            state.pong_handler = Some(Arc::new(handler));
        }
    }

    /// Switches the connection to push mode: messages (including one already
    /// received) go to `handler` instead of [`Connection::read`]. If the
    /// connection has already ended, `handler` gets the pending message, if any,
    /// and the end right away.
    pub fn set_inbound_handler(&self, handler: Arc<dyn InboundHandler>) {
        let shared = &self.shared;
        loop {
            let mut state = shared.lock();
            // A message already received goes first. The handler is set only
            // once no message waits, so the end (which the io loop reports to
            // a handler it finds set) comes after it.
            if let Some(msg) = state.inbound.take() {
                state.inflight = true;
                drop(state);
                Arc::clone(&handler).on_message(msg, ReadPermit(Arc::downgrade(shared)));
                continue;
            }
            match state.done.clone() {
                Some(reason) => {
                    drop(state);
                    handler.on_end(ConnectionError(reason));
                }
                None => state.inbound_handler = Some(handler),
            }
            return;
        }
    }

    /// Whether the connection has ended (closed by either side or failed).
    pub fn is_closed(&self) -> bool {
        self.shared.lock().done.is_some()
    }

    /// Queues a data frame that must be written by `deadline`, waiting until then
    /// for space.
    fn push(&self, text: bool, payload: Bytes, deadline: Instant) -> Result<(), ConnectionError> {
        let shared = &self.shared;
        let mut state = shared.lock();
        let wake;
        loop {
            if let Some(refusal) = state.refusal() {
                return Err(refusal);
            }
            if state.out.len() < MAX_QUEUED {
                wake = state.enqueue(Outbound::data(text, payload, WriteLimit::Until(deadline)));
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(ConnectionError(ERR_TIMEOUT.to_owned()));
            }
            state.cond_waiters += 1;
            state = shared.cond.wait_timeout(state, deadline - now).unwrap_or_else(|e| e.into_inner()).0;
            state.cond_waiters -= 1;
        }
        drop(state);
        if wake {
            shared.wake.notify_one();
        }
        Ok(())
    }

    /// Requests the close frame and returns without waiting for it to be written.
    fn request_close(&self, code: i32, reason: &str) -> bool {
        let shared = &self.shared;
        let mut state = shared.lock();
        if state.done.is_some() || state.closing {
            return false;
        }
        state.closing = true;
        state.close = Some((code, reason.to_owned()));
        drop(state);
        shared.wake.notify_one();
        true
    }
}

impl Connection for WsConnection {
    /// Queues a text frame (upstream `Write`).
    fn write(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
        self.push(true, Bytes::copy_from_slice(msg), deadline)
    }

    /// Queues a binary frame (upstream `WriteBinary`).
    fn write_binary(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
        self.push(false, Bytes::copy_from_slice(msg), deadline)
    }

    /// Queues a ping control frame (upstream `WritePing`), even when the queue is
    /// full: pings are periodic, and writers must not wait for them.
    fn write_ping(&self, deadline: Instant) -> Result<(), ConnectionError> {
        let shared = &self.shared;
        let mut state = shared.lock();
        if let Some(refusal) = state.refusal() {
            return Err(refusal);
        }
        let wake = state.enqueue(Outbound::ping(WriteLimit::Until(deadline)));
        drop(state);
        if wake {
            shared.wake.notify_one();
        }
        Ok(())
    }

    fn nonblocking(&self) -> bool {
        true
    }

    /// Queues a shared text or binary frame (`Ok(false)` when the queue is full;
    /// see the module docs), or requests the close frame without waiting.
    /// `timeout` starts when the io loop starts writing the frame.
    fn try_write_frame(&self, frame: &Arc<SentFrame>, timeout: Duration) -> Result<bool, ConnectionError> {
        if frame.frame_type == FrameType::Close {
            self.request_close(frame.close_code, &frame.close_reason);
            return Ok(true);
        }
        let shared = &self.shared;
        let mut state = shared.lock();
        if let Some(refusal) = state.refusal() {
            return Err(refusal);
        }
        if state.out.len() >= MAX_QUEUED {
            state.want_writable = true;
            return Ok(false);
        }
        let text = frame.frame_type == FrameType::Text;
        let wake = state.enqueue(Outbound::data(text, frame.payload.clone(), WriteLimit::within(timeout)));
        drop(state);
        if wake {
            shared.wake.notify_one();
        }
        Ok(true)
    }

    fn set_writable_handler(&self, handler: Box<dyn Fn() + Send + Sync>) {
        let mut state = self.shared.lock();
        if state.done.is_none() {
            state.writable_handler = Some(Arc::from(handler));
        }
    }

    /// The next text or binary message (upstream `Read`); blocks until one arrives
    /// or the connection ends.
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        let shared = &self.shared;
        let mut state = shared.lock();
        loop {
            if let Some(msg) = state.inbound.take() {
                drop(state);
                shared.wake.notify_one();
                return Ok(Vec::from(msg));
            }
            if let Some(err) = &state.done {
                return Err(ConnectionError(err.clone()));
            }
            state.cond_waiters += 1;
            state = shared.cond.wait(state).unwrap_or_else(|e| e.into_inner());
            state.cond_waiters -= 1;
        }
    }

    /// Writes the hub's shared frame without copying its payload: text, binary,
    /// or close (with its code and reason).
    fn write_frame(&self, frame: &Arc<SentFrame>, deadline: Instant) -> Result<(), ConnectionError> {
        match frame.frame_type {
            FrameType::Close => {
                self.close(frame.close_code, &frame.close_reason);
                Ok(())
            }
            FrameType::Text | FrameType::Binary => {
                self.push(frame.frame_type == FrameType::Text, frame.payload.clone(), deadline)
            }
        }
    }

    /// Sends a close frame after the queued frames, then closes the socket
    /// (upstream `Close` / `CloseWithReason`). Waits up to 1s for that.
    fn close(&self, code: i32, reason: &str) {
        if !self.request_close(code, reason) {
            return;
        }
        let shared = &self.shared;
        if tokio::task::try_id().is_some_and(|id| shared.io_task.get() == Some(&id)) {
            return;
        }
        let deadline = Instant::now() + CLOSE_DEADLINE;
        let mut state = shared.lock();
        while state.done.is_none() {
            let now = Instant::now();
            if now >= deadline {
                return;
            }
            state.cond_waiters += 1;
            state = shared.cond.wait_timeout(state, deadline - now).unwrap_or_else(|e| e.into_inner()).0;
            state.cond_waiters -= 1;
        }
    }
}

/// What the io loop does besides writing the frames it took.
struct Work {
    /// A close frame is to be sent after them.
    close: bool,
    can_read: bool,
}

/// A connection over a socket whose handshake is done: the handle, and the io
/// loop to run (on the current task) until the connection ends.
pub(crate) fn connect<S>(
    io: S,
    reader: FrameReader,
    subprotocol: Option<Arc<str>>,
) -> (WsConnection, impl Future<Output = ()> + Send)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (conn, shared) = WsConnection::new(subprotocol);
    (conn, run(shared, io, reader))
}

/// Closes a connection whose session could not be set up: the close frame is
/// sent by the io loop, which then ends.
pub(crate) fn close_without_waiting(conn: &WsConnection, code: i32, reason: &str) {
    conn.request_close(code, reason);
}

/// Finalizes [`Shared`] exactly once, including when the io future is cancelled
/// or dropped before its first poll.
struct FinishGuard(Option<Arc<Shared>>);

impl FinishGuard {
    fn shared(&self) -> &Arc<Shared> {
        self.0.as_ref().expect("finish guard active until loop exits")
    }

    fn finish(mut self, reason: String) {
        if let Some(shared) = self.0.take() {
            shared.finish(reason);
        }
    }
}

impl Drop for FinishGuard {
    fn drop(&mut self) {
        if let Some(shared) = self.0.take() {
            shared.finish("connection cancelled".to_owned());
        }
    }
}

/// The io loop. It is most of what an idle connection holds besides its read buffer, so
/// what is rarely awaited is boxed, and it is a block: an `async fn` would hold its
/// arguments twice, as passed and as used.
fn run<S>(shared: Arc<Shared>, mut io: S, mut reader: FrameReader) -> impl Future<Output = ()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let guard = FinishGuard(Some(shared));
    async move {
        let shared = guard.shared();
        if let Some(id) = tokio::task::try_id() {
            let _ = shared.io_task.set(id);
        }
        let mut batch: VecDeque<Outbound> = VecDeque::new();
        // A batch was written since the reader was last polled.
        let mut behind = false;
        let reason = loop {
            let Some(Work { close, can_read }) = shared.take_work(&mut batch) else {
                break "connection abandoned".to_owned();
            };
            let writes = !batch.is_empty();
            if writes {
                // Frames were queued again before the loop got to wait for a message: one
                // look at the reader between the batches (see the module docs).
                if behind
                    && can_read
                    && !close
                    && let Poll::Ready(read) = poll_fn(|cx| Poll::Ready(reader.poll_next(&mut io, cx))).await
                    && let Some(answer) = handle_inbound(shared, read)
                    && let Err(err) = Box::pin(write_answer(&mut io, answer)).await
                {
                    break err;
                }
                if let Err(err) = write_frames(&mut io, batch.make_contiguous()).await {
                    break err;
                }
                batch.clear();
                behind = true;
            }
            if close {
                Box::pin(write_requested_close(shared, &mut io)).await;
                break ERR_CLOSE_SENT.to_owned();
            }
            if writes {
                continue;
            }
            tokio::select! {
                biased;
                () = shared.wake.notified() => {}
                read = poll_fn(|cx| {
                    behind = false;
                    reader.poll_next(&mut io, cx)
                }), if can_read => {
                    if let Some(answer) = handle_inbound(shared, read)
                        && let Err(err) = Box::pin(write_answer(&mut io, answer)).await
                    {
                        break err;
                    }
                }
            }
        };
        guard.finish(reason);
        // Dropping the socket closes it.
    }
}

/// Moves the queued frames to `batch`, which is empty. The room of the last batch goes
/// back to the queue, so a connection whose queue is empty whenever its frames are
/// written has room for frames once, not twice.
fn take_frames(out: &mut VecDeque<Outbound>, batch: &mut VecDeque<Outbound>) {
    if batch.capacity() > KEPT_FRAMES {
        *batch = VecDeque::new();
    }
    if !out.is_empty() || out.capacity() == 0 {
        std::mem::swap(out, batch);
    } else {
        *batch = VecDeque::new();
    }
}

/// Writes and flushes `frames`. One deadline covers both, the earliest of the frames'
/// limits. A socket that takes everything at once (nearly always) costs neither a look
/// at the clock nor a timer; only then are they made, for all frames together.
async fn write_frames<W>(io: &mut W, frames: &[Outbound]) -> Result<(), String>
where
    W: AsyncWrite + Unpin,
{
    let mut written = 0;
    let at_once = poll_fn(|cx| Poll::Ready(poll_write_frames(Pin::new(&mut *io), cx, frames, &mut written))).await;
    let res = match at_once {
        Poll::Ready(res) => Ok(res),
        // Boxed: the timer would be a part of every idle connection's task.
        Poll::Pending => {
            let Some(deadline) = batch_deadline(frames) else { return Ok(()) };
            let rest = poll_fn(|cx| poll_write_frames(Pin::new(&mut *io), cx, frames, &mut written));
            Box::pin(tokio::time::timeout_at(deadline.into(), rest)).await
        }
    };
    match res {
        Ok(res) => res.map_err(|e| io_error(&e)),
        Err(_) => Err(ERR_TIMEOUT.to_owned()),
    }
}

/// A read or write error of the socket.
fn io_error(e: &io::Error) -> String {
    format!("IO error: {e}")
}

/// Frames written by one write: a full queue and a few pings.
const MAX_WRITE_FRAMES: usize = MAX_QUEUED + 2;

/// Writes what follows the first `written` bytes of `frames`, counting in `written`,
/// then flushes the socket.
fn poll_write_frames<W>(
    mut io: Pin<&mut W>,
    cx: &mut Context<'_>,
    frames: &[Outbound],
    written: &mut usize,
) -> Poll<io::Result<()>>
where
    W: AsyncWrite,
{
    let len = frames.iter().map(Outbound::len).sum();
    while *written < len {
        let n = ready!(poll_write_some(io.as_mut(), cx, frames, *written))?;
        if n == 0 {
            let e = io::Error::new(io::ErrorKind::ConnectionReset, "Connection reset while sending");
            return Poll::Ready(Err(e));
        }
        *written += n;
    }
    io.poll_flush(cx)
}

/// One write of what follows the first `skip` bytes of `frames`.
fn poll_write_some<W>(
    io: Pin<&mut W>,
    cx: &mut Context<'_>,
    frames: &[Outbound],
    mut skip: usize,
) -> Poll<io::Result<usize>>
where
    W: AsyncWrite,
{
    // Gathered on every poll: kept across polls the slices would be part of every idle
    // connection's task.
    let mut slices = [IoSlice::new(&[]); 2 * MAX_WRITE_FRAMES];
    let (mut count, mut len) = (0, 0);
    let mut room = MAX_WRITE_FRAMES;
    for frame in frames {
        if skip >= frame.len() {
            skip -= frame.len();
            continue;
        }
        if room == 0 {
            break;
        }
        room -= 1;
        for part in frame.parts() {
            let (written, rest) = part.split_at(skip.min(part.len()));
            skip -= written.len();
            if !rest.is_empty() {
                slices[count] = IoSlice::new(rest);
                count += 1;
                len += rest.len();
            }
        }
    }
    let slices = &slices[..count];

    if let [slice] = slices {
        return io.poll_write(cx, slice);
    }
    if len <= SMALL_BATCH {
        // `ReadBuf` fills memory that is not initialized first.
        let mut space = [const { MaybeUninit::uninit() }; SMALL_BATCH];
        let mut bytes = ReadBuf::uninit(&mut space);
        slices.iter().for_each(|slice| bytes.put_slice(slice));
        return io.poll_write(cx, bytes.filled());
    }
    if io.is_write_vectored() {
        return io.poll_write_vectored(cx, slices);
    }
    // Such a writer takes one slice at a time: one buffer instead of a write (or a TLS
    // record) per slice.
    let mut bytes = Vec::with_capacity(len);
    slices.iter().for_each(|slice| bytes.extend_from_slice(slice));
    io.poll_write(cx, &bytes)
}

/// What the client is sent in answer to what was read.
enum Answer {
    Pong(Bytes),
    End(ReadEnd),
}

/// Hands on what was read; returns what has to be answered, if anything.
fn handle_inbound(shared: &Arc<Shared>, read: Result<Incoming, ReadEnd>) -> Option<Answer> {
    match read {
        Ok(Incoming::Text(msg) | Incoming::Binary(msg)) => deliver(shared, msg),
        Ok(Incoming::Ping(payload)) => return Some(Answer::Pong(payload)),
        Ok(Incoming::Pong(_)) => {
            let handler = shared.lock().pong_handler.clone();
            if let Some(handler) = handler {
                handler();
            }
        }
        Err(end) => return Some(Answer::End(end)),
    }
    None
}

/// Writes the answer; an error ends the connection.
async fn write_answer<W>(io: &mut W, answer: Answer) -> Result<(), String>
where
    W: AsyncWrite + Unpin,
{
    match answer {
        Answer::Pong(payload) => {
            // One that is not written within gorilla's `writeWait` ends the connection.
            // (gorilla only skips a pong that cannot have the writer within `writeWait`;
            // the io loop never has a ping in hand while it writes a batch.)
            let pong = Outbound::new(OP_PONG, payload, WriteLimit::within(PONG_DEADLINE));
            write_frames(io, std::slice::from_ref(&pong)).await
        }
        Answer::End(end) => Err(answer_end(io, end).await),
    }
}

/// Hands a message to the inbound handler, or keeps it for [`Connection::read`].
fn deliver(shared: &Arc<Shared>, msg: Bytes) {
    let mut state = shared.lock();
    if let Some(handler) = state.inbound_handler.clone() {
        state.inflight = true;
        state.delivering = true;
        drop(state);
        handler.on_message(msg, ReadPermit(Arc::downgrade(shared)));
        return;
    }
    state.inbound = Some(msg);
    drop(state);
    shared.cond.notify_all();
}

/// Writes the close frame the end of the reading calls for, if any; returns the error
/// the connection ends with.
async fn answer_end<W>(io: &mut W, end: ReadEnd) -> String
where
    W: AsyncWrite + Unpin,
{
    let (code, text, error) = match end {
        // gorilla's default close handler echoes the code without the reason.
        ReadEnd::Closed { code, reason } => (i32::from(code), String::new(), close_error_text(code, &reason)),
        // gorilla `handleProtocolError`: 1002 with the error text.
        ReadEnd::Protocol(e) => {
            let error = format!("websocket: {e}");
            (CLOSE_PROTOCOL_ERROR, e, error)
        }
        // gorilla answers an oversized message with 1009 and no reason.
        ReadEnd::TooLong => (CLOSE_MESSAGE_TOO_BIG, String::new(), "websocket: read limit exceeded".to_owned()),
        ReadEnd::InvalidText(e) => {
            (CLOSE_INVALID_FRAME_PAYLOAD_DATA, String::new(), format!("websocket: invalid UTF-8 in text frame: {e}"))
        }
        ReadEnd::Eof => return close_error_text(1006, "unexpected EOF"),
        ReadEnd::Io(e) => return io_error(&e),
    };
    write_close(io, code, &text).await;
    error
}

/// Writes the close frame the session asked for.
async fn write_requested_close<W>(shared: &Shared, io: &mut W)
where
    W: AsyncWrite + Unpin,
{
    let requested = shared.lock().close.take();
    if let Some((code, reason)) = requested {
        write_close(io, code, &reason).await;
    }
}

/// Writes a close frame; the connection ends whether or not that succeeds.
async fn write_close<W>(io: &mut W, code: i32, reason: &str)
where
    W: AsyncWrite + Unpin,
{
    let close = Outbound::new(OP_CLOSE, close_payload(code, reason), WriteLimit::within(CLOSE_DEADLINE));
    let _ = write_frames(io, std::slice::from_ref(&close)).await;
}

/// The payload of a close frame with `code` (gorilla `FormatCloseMessage`: none for
/// 1005, which cannot be sent); the reason is cut to fit a control frame.
fn close_payload(code: i32, reason: &str) -> Bytes {
    if code == CLOSE_NO_STATUS_RECEIVED {
        return Bytes::new();
    }
    let code = u16::try_from(code).unwrap_or(1011);
    let reason = &reason[..reason.floor_char_boundary(123)];
    [&code.to_be_bytes(), reason.as_bytes()].concat().into()
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use tungstenite::protocol::frame::coding::CloseCode;
    use tungstenite::protocol::{CloseFrame, Role};
    use tungstenite::{Message, Utf8Bytes};

    use super::super::reader::ReadLimits;
    use super::*;

    #[test]
    fn formats_close_errors_like_gorilla() {
        assert_eq!("websocket: close 1000 (normal)", close_error_text(1000, ""));
        assert_eq!("websocket: close 1001 (going away): bye", close_error_text(1001, "bye"));
        assert_eq!("websocket: close 4000: custom", close_error_text(4000, "custom"));
    }

    #[test]
    fn recognizes_expected_closures() {
        assert!(is_close_error(&ConnectionError(close_error_text(1000, ""))));
        assert!(is_close_error(&ConnectionError(close_error_text(1005, ""))));
        assert!(!is_close_error(&ConnectionError(close_error_text(1006, "unexpected EOF"))));
        assert!(!is_close_error(&ConnectionError("websocket: close 10001 (x)".to_owned())));
    }

    #[test]
    fn cuts_close_reasons_to_fit() {
        let long = "é".repeat(100);
        let payload = close_payload(1000, &long);
        assert_eq!([&[3, 232], &long.as_bytes()[..122]].concat(), payload, "whole characters, at most 123 bytes");
        assert!(close_payload(1005, "x").is_empty());
    }

    fn reader() -> FrameReader {
        FrameReader::new(&[], ReadLimits { buffer_size: 1024, max_message_size: 65536 })
    }

    /// A socket under the test's control: what the client sends and how many bytes
    /// the server may write.
    #[derive(Clone, Default)]
    struct Gate(Arc<Mutex<Wire>>);

    #[derive(Default)]
    struct Wire {
        input: VecDeque<u8>,
        out: Vec<u8>,
        allowed: usize,
        broken: bool,
        waker: Option<Waker>,
        /// Writes attempted.
        writes: usize,
        /// Reads attempted.
        reads: usize,
    }

    impl Gate {
        fn wire(&self) -> MutexGuard<'_, Wire> {
            self.0.lock().unwrap()
        }

        fn update(&self, f: impl FnOnce(&mut Wire)) {
            let mut wire = self.wire();
            f(&mut wire);
            if let Some(waker) = wire.waker.take() {
                waker.wake();
            }
        }

        /// A client frame (masked with zeros).
        fn client_sends(&self, opcode: u8, payload: &[u8]) {
            self.update(|w| {
                w.input.extend([0x80 | opcode, 0x80 | u8::try_from(payload.len()).unwrap(), 0, 0, 0, 0]);
                w.input.extend(payload);
            });
        }

        /// Lets the server write `n` more bytes.
        fn allow(&self, n: usize) {
            self.update(|w| w.allowed = w.allowed.saturating_add(n));
        }

        fn out(&self) -> Vec<u8> {
            self.wire().out.clone()
        }

        /// A connection over this socket and its io loop, not running yet.
        fn connect(&self) -> (WsConnection, impl Future<Output = ()> + Send + use<>) {
            connect(self.clone(), reader(), None)
        }

        async fn connection(&self) -> WsConnection {
            let (conn, io_loop) = self.connect();
            tokio::spawn(io_loop);
            conn
        }
    }

    impl AsyncRead for Gate {
        fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            let mut wire = self.wire();
            wire.reads += 1;
            if wire.input.is_empty() {
                wire.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            let n = buf.remaining().min(wire.input.len());
            let bytes: Vec<u8> = wire.input.drain(..n).collect();
            buf.put_slice(&bytes);
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for Gate {
        fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            let mut wire = self.wire();
            wire.writes += 1;
            if wire.broken {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            let n = wire.allowed.min(buf.len());
            if n == 0 {
                wire.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            wire.allowed -= n;
            wire.out.extend_from_slice(&buf[..n]);
            Poll::Ready(Ok(n))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    async fn until(what: &str, cond: impl Fn() -> bool) {
        let started = Instant::now();
        while !cond() {
            assert!(started.elapsed() < Duration::from_secs(10), "not reached: {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The error the connection ended with.
    async fn ended(conn: &WsConnection) -> String {
        until("the end of the connection", || conn.is_closed()).await;
        conn.read().unwrap_err().0
    }

    /// Writes a batch as the io loop does.
    async fn write_batch<W>(io: &mut W, batch: &mut VecDeque<Outbound>) -> Result<(), String>
    where
        W: AsyncWrite + Unpin,
    {
        write_frames(io, batch.make_contiguous()).await?;
        batch.clear();
        Ok(())
    }

    fn text(payload: &'static str) -> Arc<SentFrame> {
        Arc::new(SentFrame::text(payload.as_bytes().to_vec()))
    }

    fn queue(conn: &WsConnection, payload: &'static str) {
        assert_eq!(Ok(true), conn.try_write_frame(&text(payload), Duration::from_secs(10)));
    }

    /// Long enough.
    const LIMIT: WriteLimit = WriteLimit::Within(Duration::from_secs(10).as_nanos() as u64);

    /// The frames tungstenite writes for `messages`.
    fn tungstenite_bytes(messages: impl IntoIterator<Item = Message>) -> Vec<u8> {
        let mut ws = tungstenite::WebSocket::from_raw_socket(io::Cursor::new(Vec::new()), Role::Server, None);
        for message in messages {
            ws.send(message).unwrap();
        }
        ws.into_inner().into_inner()
    }

    /// `len` payload bytes that differ from their neighbours.
    fn payload(len: usize) -> Bytes {
        (0..len).map(|i| b'a' + (i % 23) as u8).collect::<Vec<_>>().into()
    }

    /// The lengths around which the header's size changes.
    const EDGES: [usize; 6] = [0, 1, 125, 126, 65535, 65536];

    #[tokio::test]
    async fn frames_are_tungstenites_byte_for_byte() {
        for len in EDGES {
            for text in [true, false] {
                let message = if text {
                    Message::Text(Utf8Bytes::try_from(payload(len)).unwrap())
                } else {
                    Message::Binary(payload(len))
                };
                let mut out = Vec::new();
                let mut batch = VecDeque::from([Outbound::data(text, payload(len), LIMIT)]);
                write_batch(&mut out, &mut batch).await.unwrap();
                assert!(batch.is_empty());
                assert!(tungstenite_bytes([message]) == out, "text={text} len={len}");
            }
        }
        let mut out = Vec::new();
        write_batch(&mut out, &mut VecDeque::from([Outbound::ping(LIMIT)])).await.unwrap();
        assert_eq!(tungstenite_bytes([Message::Ping(Bytes::new())]), out);
        assert_eq!(vec![0x89, 0x00], out);
    }

    /// A socket that takes at most `first` bytes in the first write and `chunk` in
    /// the others, and is not ready every other time.
    struct Choppy {
        out: Vec<u8>,
        first: usize,
        chunk: usize,
        vectored: bool,
        ready: bool,
        writes: usize,
        /// Bytes written before the last flush.
        flushed: usize,
        /// Flushing never completes.
        stuck: bool,
    }

    impl Choppy {
        fn new(chunk: usize, vectored: bool) -> Self {
            Self { out: Vec::new(), first: chunk, chunk, vectored, ready: false, writes: 0, flushed: 0, stuck: false }
        }

        fn take(&mut self, cx: &mut Context<'_>, slices: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
            self.ready = !self.ready;
            if !self.ready {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let limit = if self.writes == 0 { self.first } else { self.chunk };
            self.writes += 1;
            let before = self.out.len();
            for slice in slices {
                let n = slice.len().min(limit - (self.out.len() - before));
                self.out.extend_from_slice(&slice[..n]);
            }
            Poll::Ready(Ok(self.out.len() - before))
        }
    }

    impl AsyncWrite for Choppy {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            self.take(cx, &[IoSlice::new(buf)])
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            // As tokio's default implementation, unless vectored.
            let first = bufs.iter().position(|b| !b.is_empty()).unwrap_or(0);
            let bufs = if self.vectored { bufs } else { &bufs[first..=first] };
            self.take(cx, bufs)
        }

        fn is_write_vectored(&self) -> bool {
            self.vectored
        }

        fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.flushed = self.out.len();
            if self.stuck { Poll::Pending } else { Poll::Ready(Ok(())) }
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// Payload lengths of full batches with every header size in several positions.
    const BATCHES: [[usize; MAX_QUEUED]; 3] =
        [[0, 1, 125, 126, 300, 0, 2, 127], [70_000, 3, 126, 0, 65_536, 65_535, 1, 5], [5; MAX_QUEUED]];

    fn batch_of(lens: &[usize]) -> (VecDeque<Outbound>, Vec<u8>) {
        let batch = lens.iter().enumerate().map(|(i, len)| Outbound::data(i % 2 == 1, payload(*len), LIMIT)).collect();
        let messages = lens.iter().enumerate().map(|(i, len)| match i % 2 {
            1 => Message::Text(Utf8Bytes::try_from(payload(*len)).unwrap()),
            _ => Message::Binary(payload(*len)),
        });
        (batch, tungstenite_bytes(messages))
    }

    async fn check_partial(lens: &[usize], mut io: Choppy) {
        let (first, chunk, vectored) = (io.first, io.chunk, io.vectored);
        let (mut batch, expected) = batch_of(lens);
        write_batch(&mut io, &mut batch).await.unwrap();
        assert!(expected == io.out, "{lens:?} vectored={vectored} first={first} chunk={chunk}");
        assert_eq!(expected.len(), io.flushed, "flushed after the last write");
        assert!(batch.is_empty());
    }

    #[tokio::test]
    async fn partial_writes_lose_and_repeat_nothing() {
        for vectored in [true, false] {
            for lens in BATCHES {
                let (_, expected) = batch_of(&lens);
                let chunks = if expected.len() < 1000 { 1..expected.len() + 1 } else { 4095..4097 };
                for chunk in chunks {
                    check_partial(&lens, Choppy::new(chunk, vectored)).await;
                }
                // One split, at every byte of every header and around it.
                let mut start = 0;
                for len in lens {
                    let header = FrameHeader::new(OP_TEXT, len).bytes().len();
                    for first in start..=start + header + 1 {
                        let io = Choppy { first, ..Choppy::new(usize::MAX, vectored) };
                        if (1..=expected.len()).contains(&first) {
                            check_partial(&lens, io).await;
                        }
                    }
                    start += header + len;
                }
                assert_eq!(expected.len(), start);
            }
        }
    }

    /// A batch is one write, also where only single buffers can be written, and
    /// with pings beyond the queue's limit still few.
    #[tokio::test]
    async fn a_batch_is_one_write() {
        for vectored in [true, false] {
            for lens in BATCHES {
                let (mut batch, expected) = batch_of(&lens);
                let mut io = Choppy::new(usize::MAX, vectored);
                write_batch(&mut io, &mut batch).await.unwrap();
                assert!(expected == io.out);
                assert_eq!(1, io.writes, "{lens:?} vectored={vectored}");
            }
        }

        let (mut batch, mut expected) = batch_of(&BATCHES[0]);
        for _ in 0..2 * MAX_WRITE_FRAMES {
            batch.push_back(Outbound::ping(LIMIT));
            expected.extend([0x89, 0]);
        }
        let mut io = Choppy::new(usize::MAX, true);
        write_batch(&mut io, &mut batch).await.unwrap();
        assert_eq!((expected, 3), (io.out, io.writes));
    }

    /// tokio-rustls takes the slices of a batch together, and keeps the records a
    /// full socket did not take until it is flushed: the client must get them all.
    #[tokio::test]
    async fn batches_are_flushed_through_tls() {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
        use tokio::io::AsyncReadExt;

        let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
        let cert = CertificateDer::from_pem_file(format!("{fixtures}/server.crt")).unwrap();
        let key = PrivateKeyDer::from_pem_file(format!("{fixtures}/server.key")).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key)
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();

        // Smaller than a TLS record, so that writes are often partial.
        let (near, far) = tokio::io::duplex(1024);
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client));
        let client = connector.connect(ServerName::try_from("localhost").unwrap(), far);
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let (client, server) = tokio::join!(client, acceptor.accept(near));
        let (mut client, mut server) = (client.unwrap(), server.unwrap());
        assert!(server.is_write_vectored());

        for lens in BATCHES {
            let (mut batch, expected) = batch_of(&lens);
            let mut got = vec![0; expected.len()];
            let (wrote, read) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(write_batch(&mut server, &mut batch), client.read_exact(&mut got))
            })
            .await
            .expect("the whole batch arrives");
            wrote.unwrap();
            read.unwrap();
            assert!(expected == got, "{lens:?}");
        }
    }

    #[tokio::test]
    async fn a_write_of_nothing_is_an_error() {
        for vectored in [true, false] {
            let (mut batch, _) = batch_of(&[1, 2]);
            let err = write_batch(&mut Choppy::new(0, vectored), &mut batch).await;
            assert_eq!(Err("IO error: Connection reset while sending".to_owned()), err);
        }
    }

    /// The timeout of a queued frame starts with its write, not while it waits.
    #[tokio::test]
    async fn write_timeouts_start_with_the_write() {
        let timeout = Duration::from_millis(200);
        let gate = Gate::default();
        let (conn, io_loop) = gate.connect();
        assert_eq!(Ok(true), conn.try_write_frame(&text("data"), timeout));
        tokio::time::sleep(2 * timeout).await;

        tokio::spawn(io_loop);
        until("a write", || gate.wire().writes > 0).await;
        gate.allow(usize::MAX);
        until("the data", || gate.out() == b"\x81\x04data").await;
        assert!(!conn.is_closed());
    }

    /// Each batch has the whole timeout: a client that keeps taking them is not
    /// dropped, however long a frame waited behind another batch.
    #[tokio::test]
    async fn a_slow_client_that_takes_every_batch_in_time_stays() {
        let timeout = Duration::from_secs(1);
        let stall = Duration::from_millis(600);
        let gate = Gate::default();
        let conn = gate.connection().await;
        assert_eq!(Ok(true), conn.try_write_frame(&text("first"), timeout));
        until("a write", || gate.wire().writes > 0).await;
        for _ in 0..MAX_QUEUED {
            assert_eq!(Ok(true), conn.try_write_frame(&text("more"), timeout));
        }
        assert_eq!(Ok(false), conn.try_write_frame(&text("full"), timeout));

        let mut expected = b"\x81\x05first".to_vec();
        tokio::time::sleep(stall).await;
        gate.allow(expected.len());
        until("the first frame", || gate.out() == expected).await;
        tokio::time::sleep(stall).await;
        gate.allow(usize::MAX);
        expected.extend(b"\x81\x04more".repeat(MAX_QUEUED));
        until("the other frames", || gate.out() == expected).await;
        assert!(!conn.is_closed());
    }

    /// A client that does not take a batch within the timeout is dropped, with the
    /// frames behind it, even if it takes some bytes all along.
    #[tokio::test]
    async fn a_client_that_does_not_take_a_batch_in_time_is_dropped() {
        let timeout = Duration::from_millis(400);
        for trickle in [false, true] {
            let gate = Gate::default();
            let conn = gate.connection().await;
            let started = Instant::now();
            assert_eq!(Ok(true), conn.try_write_frame(&text("a frame with a few bytes"), timeout));
            until("a write", || gate.wire().writes > 0).await;
            assert_eq!(Ok(true), conn.try_write_frame(&text("behind"), timeout));
            while !conn.is_closed() && started.elapsed() < Duration::from_secs(5) {
                tokio::time::sleep(Duration::from_millis(40)).await;
                gate.allow(usize::from(trickle));
            }
            assert_eq!("i/o timeout", ended(&conn).await, "trickle={trickle}");
            let after = started.elapsed();
            assert!(after >= timeout && after < timeout + Duration::from_secs(2), "dropped after {after:?}");
            assert_eq!(trickle, !gate.out().is_empty());
            assert_eq!(
                Err(ConnectionError("i/o timeout".into())),
                conn.try_write_frame(&text("late"), timeout),
                "trickle={trickle}"
            );
        }
    }

    /// How long a batch may take on a socket that takes nothing.
    async fn stalled_batch(name: &str, batch: impl IntoIterator<Item = Outbound>) -> Duration {
        let started = Instant::now();
        let mut batch = batch.into_iter().collect();
        let res = tokio::time::timeout(Duration::from_secs(10), write_batch(&mut Gate::default(), &mut batch)).await;
        assert_eq!(Ok(Err("i/o timeout".to_owned())), res, "{name}: the batch fails by itself");
        started.elapsed()
    }

    /// The flush (where TLS writes what the socket did not take) counts.
    #[tokio::test]
    async fn the_limit_covers_the_flush() {
        let limit = Duration::from_millis(200);
        let started = Instant::now();
        let mut io = Choppy { stuck: true, ..Choppy::new(usize::MAX, true) };
        let mut batch = [Outbound::data(true, payload(4), WriteLimit::within(limit))].into();
        let res = tokio::time::timeout(Duration::from_secs(10), write_batch(&mut io, &mut batch)).await;
        assert_eq!(Ok(Err("i/o timeout".to_owned())), res, "the flush ends with the limit");
        assert!(started.elapsed() >= limit);
        assert_eq!(b"\x81\x04abcd".to_vec(), io.out, "only the flush was pending");
    }

    /// The earliest limit of a batch bounds it, wherever its frame is.
    #[tokio::test]
    async fn the_earliest_limit_bounds_a_batch() {
        const SHORT: Duration = Duration::from_millis(200);
        const LONG: Duration = Duration::from_secs(3600);
        // Built when its batch starts, as a ping's deadline is absolute.
        let data: fn(Duration) -> Outbound = |t| Outbound::data(true, payload(5), WriteLimit::within(t));
        let ping: fn(Duration) -> Outbound = |t| Outbound::ping(WriteLimit::Until(Instant::now() + t));
        for (name, batch) in [
            ("ping last and shorter", [(data, LONG), (data, LONG), (ping, SHORT)]),
            ("ping first and shorter", [(ping, SHORT), (data, LONG), (data, LONG)]),
            ("ping last and longer", [(data, SHORT), (data, SHORT), (ping, LONG)]),
            ("ping first and longer", [(ping, LONG), (data, SHORT), (data, SHORT)]),
            ("shorter ping first", [(ping, SHORT), (data, LONG), (ping, LONG)]),
            ("shorter ping last", [(ping, LONG), (data, LONG), (ping, SHORT)]),
            ("shorter data first", [(data, SHORT), (data, LONG), (data, LONG)]),
            ("shorter data in the middle", [(data, LONG), (data, SHORT), (data, LONG)]),
            ("shorter data last", [(data, LONG), (data, LONG), (data, SHORT)]),
        ] {
            let after = stalled_batch(name, batch.map(|(frame, limit)| frame(limit))).await;
            assert!(after >= SHORT, "{name}: {after:?}");
        }
        assert!(stalled_batch("ping alone", [ping(SHORT)]).await >= SHORT);
    }

    /// A ping that waited past its deadline fails the connection, with the data in
    /// its batch, unless the socket takes the batch at once.
    #[tokio::test]
    async fn an_overdue_ping_fails_a_batch_that_cannot_be_written_at_once() {
        let batch = |overdue: Instant| {
            let data = || Outbound::data(true, payload(4), LIMIT);
            [data(), Outbound::ping(WriteLimit::Until(overdue)), data()]
        };
        let overdue = Instant::now();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let after = stalled_batch("overdue ping", batch(overdue)).await;
        assert!(after < Duration::from_secs(5), "at once, not after the data's limit: {after:?}");

        let mut gate = Gate::default();
        gate.allow(usize::MAX);
        write_batch(&mut gate, &mut batch(overdue).into()).await.unwrap();
        assert_eq!(b"\x81\x04abcd\x89\x00\x81\x04abcd".to_vec(), gate.out());
    }

    /// A connection that had frames queued keeps room for several.
    #[test]
    fn queued_frames_stay_small() {
        assert!(size_of::<Outbound>() <= 64, "{}", size_of::<Outbound>());
    }

    #[tokio::test]
    async fn endless_write_timeouts_do_not_overflow() {
        let mut batch = VecDeque::from([Outbound::data(true, Bytes::new(), WriteLimit::within(Duration::MAX))]);
        assert!(batch_deadline(batch.make_contiguous()).unwrap() > Instant::now() + Duration::from_secs(3600));
        // Not ready at first, so that the timer is armed.
        write_batch(&mut Choppy::new(usize::MAX, true), &mut batch).await.unwrap();
        assert!(batch.is_empty());
        assert_eq!(None, batch_deadline(&[]));
    }

    /// A pong that is not written within a second (gorilla's `writeWait`) ends the
    /// connection, as in Go: nothing may follow the part that was written.
    #[tokio::test]
    async fn a_pong_that_cannot_be_written_ends_the_connection() {
        let mut fastest = Duration::MAX;
        // Again only if the machine was too busy to tell one second from two.
        for _ in 0..3 {
            let gate = Gate::default();
            gate.allow(1);
            let conn = gate.connection().await;
            let started = Instant::now();
            gate.client_sends(9, b"hi");
            until("the start of the pong", || gate.out() == [0x8a]).await;
            queue(&conn, "data");

            assert_eq!("i/o timeout", ended(&conn).await);
            let after = started.elapsed();
            assert!(after >= Duration::from_secs(1), "ended after {after:?}");
            gate.allow(usize::MAX);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(vec![0x8a], gate.out(), "no frame inside the pong");

            fastest = fastest.min(after);
            if fastest < Duration::from_millis(1250) {
                return;
            }
        }
        panic!("ended after {fastest:?} at best, not a second");
    }

    #[tokio::test]
    async fn a_pong_that_fails_ends_the_connection() {
        let gate = Gate::default();
        gate.update(|w| w.broken = true);
        let conn = gate.connection().await;
        gate.client_sends(9, b"hi");
        assert_eq!("IO error: broken pipe", ended(&conn).await);
        assert!(gate.out().is_empty());
    }

    /// A close requested and then left (the last handle dropped before the io
    /// loop ran, as when a handler refuses a client with `Try again later` and
    /// returns) is still written, after the frames queued before it. Before,
    /// the io loop saw the dropped handle first and closed the socket without
    /// a close frame.
    #[tokio::test]
    async fn a_close_requested_before_the_last_handle_is_dropped_is_sent() {
        let gate = Gate::default();
        let (conn, io_loop) = gate.connect();
        queue(&conn, "bye");
        close_without_waiting(&conn, CLOSE_TRY_AGAIN_LATER, "Try again later");
        drop(conn);
        gate.allow(usize::MAX);

        tokio::time::timeout(Duration::from_secs(10), io_loop).await.expect("the io loop ends");

        let close = CloseFrame { code: CloseCode::from(1013), reason: Utf8Bytes::from_static("Try again later") };
        assert_eq!(tungstenite_bytes([Message::text("bye"), Message::Close(Some(close))]), gate.out());
    }

    /// Without a close requested, the last handle dropped ends the connection
    /// without writing anything more.
    #[tokio::test]
    async fn an_abandoned_connection_ends_without_a_close_frame() {
        let gate = Gate::default();
        let (conn, io_loop) = gate.connect();
        drop(conn);
        gate.allow(usize::MAX);

        tokio::time::timeout(Duration::from_secs(10), io_loop).await.expect("the io loop ends");

        assert!(gate.out().is_empty());
    }

    /// Frames queued while a pong is written follow it.
    #[tokio::test]
    async fn frames_follow_a_slow_pong() {
        let gate = Gate::default();
        gate.allow(1);
        let conn = gate.connection().await;
        gate.client_sends(9, b"hi");
        until("the start of the pong", || gate.out() == [0x8a]).await;
        queue(&conn, "data");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(vec![0x8a], gate.out());

        gate.allow(usize::MAX);
        until("the data", || gate.out() == b"\x8a\x02hi\x81\x04data").await;
        assert!(!conn.is_closed());
    }

    /// Records the messages delivered, and what the client had been sent by then.
    struct Inbox {
        gate: Gate,
        messages: Mutex<Vec<(Bytes, Vec<u8>)>>,
        /// Keeps the permits (the messages are being executed).
        busy: std::sync::atomic::AtomicBool,
        permits: Mutex<Vec<ReadPermit>>,
        ended: Mutex<Option<String>>,
    }

    impl Inbox {
        fn of(gate: &Gate, conn: &WsConnection) -> Arc<Inbox> {
            let inbox = Arc::new(Inbox {
                gate: gate.clone(),
                messages: Mutex::default(),
                busy: false.into(),
                permits: Mutex::default(),
                ended: Mutex::default(),
            });
            conn.set_inbound_handler(inbox.clone());
            inbox
        }

        fn messages(&self) -> Vec<(Bytes, Vec<u8>)> {
            self.messages.lock().unwrap().clone()
        }

        fn end(&self) -> Option<String> {
            self.ended.lock().unwrap().clone()
        }
    }

    impl InboundHandler for Inbox {
        fn on_message(self: Arc<Self>, msg: Bytes, permit: ReadPermit) {
            let sent = self.gate.out();
            self.messages.lock().unwrap().push((msg, sent));
            if self.busy.load(std::sync::atomic::Ordering::SeqCst) {
                self.permits.lock().unwrap().push(permit);
            }
        }

        fn on_end(self: Arc<Self>, err: ConnectionError) {
            *self.ended.lock().unwrap() = Some(err.0);
        }
    }

    /// The bytes of text frames.
    fn texts<'a>(payloads: impl IntoIterator<Item = &'a str>) -> Vec<u8> {
        payloads.into_iter().flat_map(|p| [&[0x81, p.len() as u8], p.as_bytes()].concat()).collect()
    }

    /// A connection that is writing "one" (the socket takes nothing) with "two" queued.
    async fn behind(gate: &Gate) -> (WsConnection, Arc<Inbox>) {
        let conn = gate.connection().await;
        let inbox = Inbox::of(gate, &conn);
        queue(&conn, "one");
        until("a write", || gate.wire().writes > 0).await;
        queue(&conn, "two");
        (conn, inbox)
    }

    /// Queues `frames` frames, refilling the queue whenever the io loop has taken it, as
    /// a session with a backlog does. Returns how many are left.
    fn refill_queue(conn: &WsConnection, frames: usize) -> Arc<Mutex<usize>> {
        let left = Arc::new(Mutex::new(frames));
        let refill = {
            let (shared, left) = (Arc::downgrade(&conn.shared), Arc::clone(&left));
            move || {
                let Some(shared) = shared.upgrade() else { return };
                shared.handles.fetch_add(1, Ordering::Relaxed);
                let conn = WsConnection { shared };
                let mut left = left.lock().unwrap();
                while *left > 0 && conn.try_write_frame(&text("frame"), Duration::from_secs(10)) == Ok(true) {
                    *left -= 1;
                }
            }
        };
        conn.set_writable_handler(Box::new(refill.clone()));
        refill();
        left
    }

    /// Deviation D-072: while a batch of frames for a client is being written, its
    /// messages stay unread. They are delivered before the next batch.
    #[tokio::test]
    async fn deviation_d072_messages_wait_for_the_batch_being_written() {
        let gate = Gate::default();
        let (_conn, inbox) = behind(&gate).await;
        gate.client_sends(1, b"hello");
        let unread = gate.wire().input.len();
        for part in [0, 1] {
            gate.allow(part);
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(part, gate.out().len());
            assert_eq!((vec![], unread), (inbox.messages(), gate.wire().input.len()));
        }

        gate.allow(texts(["one"]).len() - 1);
        until("the message", || !inbox.messages().is_empty()).await;
        assert_eq!(vec![(Bytes::from_static(b"hello"), texts(["one"]))], inbox.messages());
        assert_eq!(texts(["one"]), gate.out());
        gate.allow(usize::MAX);
        until("the other frame", || gate.out() == texts(["one", "two"])).await;
    }

    /// A client whose queue is never empty has one message handled per batch written,
    /// in the order it sent them.
    #[tokio::test]
    async fn a_client_with_a_backlog_is_read_one_message_per_batch() {
        let gate = Gate::default();
        let (conn, inbox) = behind(&gate).await;
        for message in [b"m0", b"m1", b"m2", b"m3"] {
            gate.client_sends(1, message);
        }
        let mut written = vec!["one"];
        for (i, message) in [b"m0", b"m1", b"m2", b"m3"].iter().enumerate() {
            let frame = texts(["one"]).len();
            assert_eq!(i, inbox.messages().len(), "one message per batch");
            gate.allow(frame);
            until("the message", || inbox.messages().len() > i).await;
            // The next batch is being written; queue one behind it.
            assert_eq!((Bytes::from_static(*message), texts(written.iter().copied())), inbox.messages()[i]);
            queue(&conn, "two");
            written.push("two");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(4, inbox.messages().len());
    }

    /// A message that is still being executed holds the next one back, also between
    /// batches; the frames go on.
    #[tokio::test]
    async fn a_message_in_progress_holds_the_next_one_back_between_batches() {
        let gate = Gate::default();
        let (conn, inbox) = behind(&gate).await;
        inbox.busy.store(true, std::sync::atomic::Ordering::SeqCst);
        gate.client_sends(1, b"m0");
        gate.client_sends(1, b"m1");
        let frame = texts(["one"]).len();
        for batch in 1..=5 {
            gate.allow(frame);
            until("the batch", || gate.out().len() == batch * frame).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(1, inbox.messages().len());
            queue(&conn, "two");
        }
        inbox.permits.lock().unwrap().clear();
        gate.allow(frame);
        until("the other message", || inbox.messages().len() == 2).await;
    }

    /// A client that sends without pause does not hold its frames back: between two of
    /// its messages a whole batch is written.
    #[tokio::test]
    async fn a_flood_of_messages_does_not_stop_frames() {
        const FRAMES: usize = 400;
        let gate = Gate::default();
        gate.allow(usize::MAX);
        for _ in 0..2 * FRAMES {
            gate.client_sends(1, b"flood");
        }
        let (conn, io_loop) = gate.connect();
        let inbox = Inbox::of(&gate, &conn);
        refill_queue(&conn, FRAMES);
        tokio::spawn(io_loop);
        let all = texts(std::iter::repeat_n("frame", FRAMES));
        until("every frame", || gate.out() == all).await;

        // A batch is a full queue; all but the first follow a message.
        let sent: Vec<usize> = inbox.messages().iter().map(|(_, sent)| sent.len()).filter(|n| *n < all.len()).collect();
        assert!(sent.is_sorted_by(|a, b| a < b), "no two messages without frames in between: {sent:?}");
        let batches = FRAMES / MAX_QUEUED;
        assert_eq!(batches - 1, sent.len(), "the client is read all along");
    }

    /// A ping between two batches is answered between them, and pongs are handled.
    #[tokio::test]
    async fn pings_and_pongs_are_handled_between_batches() {
        let gate = Gate::default();
        let (conn, inbox) = behind(&gate).await;
        let pongs = Arc::new(Mutex::new(Vec::new()));
        let (seen, socket) = (Arc::clone(&pongs), gate.clone());
        conn.set_pong_handler(move || seen.lock().unwrap().push(socket.out().len()));
        gate.client_sends(9, b"hi");
        gate.client_sends(10, b"");
        gate.allow(texts(["one"]).len() + b"\x8a\x02hi".len());
        let one = [&texts(["one"])[..], b"\x8a\x02hi"].concat();
        until("the pong", || gate.out() == one).await;
        // "two" is being written.
        tokio::time::sleep(Duration::from_millis(10)).await;
        queue(&conn, "three");
        gate.allow(texts(["two"]).len());
        let two = [&one[..], &texts(["two"])].concat();
        until("the pong handler", || !pongs.lock().unwrap().is_empty()).await;
        assert_eq!((vec![two.len()], two), (pongs.lock().unwrap().clone(), gate.out()));
        assert!(inbox.messages().is_empty() && !conn.is_closed());
    }

    /// A pong that cannot be written ends the connection between two batches as well:
    /// the next batch does not land inside it.
    #[tokio::test]
    async fn a_pong_stuck_between_batches_ends_the_connection() {
        let gate = Gate::default();
        let (conn, _inbox) = behind(&gate).await;
        gate.client_sends(9, b"hi");
        gate.allow(texts(["one"]).len() + 1);
        assert_eq!("i/o timeout", ended(&conn).await);
        gate.allow(usize::MAX);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!([&texts(["one"])[..], &[0x8a]].concat(), gate.out());
    }

    /// A close frame between two batches is answered before the next batch, without the frames that
    /// are still queued.
    #[tokio::test]
    async fn a_close_frame_between_batches_ends_the_connection() {
        let gate = Gate::default();
        let (conn, _inbox) = behind(&gate).await;
        gate.client_sends(8, b"\x03\xe8");
        gate.allow(usize::MAX);
        assert_eq!("websocket: close 1000 (normal)", ended(&conn).await);
        assert_eq!([&texts(["one"])[..], b"\x88\x02\x03\xe8"].concat(), gate.out());
    }

    /// Once a close frame is requested, the queued frames and it are written and
    /// nothing more is read.
    #[tokio::test]
    async fn nothing_is_read_once_a_close_is_requested() {
        let gate = Gate::default();
        let (conn, inbox) = behind(&gate).await;
        gate.client_sends(1, b"late");
        assert!(conn.request_close(CLOSE_NORMAL_CLOSURE, ""));
        gate.allow(usize::MAX);
        assert_eq!("websocket: close sent", ended(&conn).await);
        assert_eq!([&texts(["one", "two"])[..], b"\x88\x02\x03\xe8"].concat(), gate.out());
        assert!(inbox.messages().is_empty());
    }

    /// Looking at the reader between batches costs a connection that keeps up
    /// nothing: the reader is polled once per batch, when the loop waits for a message,
    /// and once per batch at most otherwise.
    #[tokio::test]
    async fn the_reader_is_polled_once_per_batch() {
        let gate = Gate::default();
        gate.allow(usize::MAX);
        let conn = gate.connection().await;
        until("the loop to wait", || gate.wire().reads > 0).await;
        for i in 1..=20 {
            let reads = gate.wire().reads;
            let out = gate.out().len();
            queue(&conn, "frame");
            until("the frame", || gate.out().len() > out).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
            assert_eq!(reads + 1, gate.wire().reads, "frame {i}");
        }

        let gate = Gate::default();
        let (conn, _inbox) = behind(&gate).await;
        assert_eq!(0, gate.wire().reads, "the first batch comes first");
        for batch in 1..=20 {
            gate.allow(texts(["one"]).len());
            until("the next batch", || gate.out().len() == batch * texts(["one"]).len()).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
            assert_eq!(batch, gate.wire().reads);
            queue(&conn, "two");
        }
    }

    /// The permit of a message that was handled while it was handed over does not wake the
    /// loop, which looks for the next message anyway.
    #[tokio::test]
    async fn a_message_handled_at_once_does_not_wake_the_loop() {
        struct Inline {
            shared: Arc<Shared>,
            /// Whether the loop was woken by the permit of each message.
            woken: Mutex<Vec<bool>>,
        }

        impl InboundHandler for Inline {
            fn on_message(self: Arc<Self>, _msg: Bytes, permit: ReadPermit) {
                drop(permit);
                let woken = std::pin::pin!(self.shared.wake.notified());
                let woken = woken.poll(&mut Context::from_waker(Waker::noop())).is_ready();
                self.woken.lock().unwrap().push(woken);
            }

            fn on_end(self: Arc<Self>, _err: ConnectionError) {}
        }

        let gate = Gate::default();
        let conn = gate.connection().await;
        let handler = Arc::new(Inline { shared: Arc::clone(&conn.shared), woken: Mutex::default() });
        conn.set_inbound_handler(handler.clone());
        for i in 1..=3 {
            gate.client_sends(1, b"ping");
            until("the message", || handler.woken.lock().unwrap().len() == i).await;
        }
        assert_eq!([false; 3], handler.woken.lock().unwrap()[..]);
    }

    /// A connection that had a backlog does not keep a queue of that size.
    #[tokio::test]
    async fn a_backlog_leaves_no_large_queue() {
        let gate = Gate::default();
        gate.allow(usize::MAX);
        let (conn, io_loop) = gate.connect();
        for _ in 0..MAX_QUEUED {
            queue(&conn, "frame");
        }
        assert!(conn.shared.lock().out.capacity() >= MAX_QUEUED);
        tokio::spawn(io_loop);
        // The loop and the connection swap their queues with every batch: both are seen.
        for frames in MAX_QUEUED..MAX_QUEUED + 3 {
            let expected = frames * texts(["frame"]).len();
            until("the frames", || gate.out().len() == expected).await;
            let kept = conn.shared.lock().out.capacity();
            assert!(kept <= KEPT_FRAMES, "{kept} after {frames} frames");
            queue(&conn, "frame");
        }
    }

    /// What every connection costs, idle or not (64-bit; the locks are smaller on Linux).
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn connections_stay_small() {
        assert!(size_of::<Shared>() <= 296, "{}", size_of::<Shared>());
        assert_eq!([8, 8], [size_of::<WsConnection>(), size_of::<ReadPermit>()]);
        let (_conn, io_loop) = connect(tokio::io::empty(), reader(), None);
        assert!(size_of_val(&io_loop) <= 232, "{}", size_of_val(&io_loop));
    }

    /// tokio's readiness flag makes a look at a socket without data free of system
    /// calls: this stream reads as `TcpStream` does, counting the calls.
    #[tokio::test]
    async fn looking_at_a_socket_without_data_makes_no_system_call() {
        use tokio::io::AsyncReadExt;
        use tokio::net::{TcpListener, TcpStream};

        struct Counted {
            stream: TcpStream,
            /// Calls of `poll_read`, and `read` system calls.
            counts: Arc<[AtomicUsize; 2]>,
        }

        impl AsyncRead for Counted {
            fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
                self.counts[0].fetch_add(1, Ordering::SeqCst);
                loop {
                    ready!(self.stream.poll_read_ready(cx))?;
                    self.counts[1].fetch_add(1, Ordering::SeqCst);
                    match self.stream.try_read(buf.initialize_unfilled()) {
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                        res => {
                            buf.advance(res?);
                            return Poll::Ready(Ok(()));
                        }
                    }
                }
            }
        }

        impl AsyncWrite for Counted {
            fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
                Pin::new(&mut self.stream).poll_write(cx, buf)
            }

            fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.stream).poll_flush(cx)
            }

            fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.stream).poll_shutdown(cx)
            }
        }

        const FRAMES: usize = 400;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap());
        let (client, server) = tokio::join!(client, listener.accept());
        let mut client = client.unwrap();
        let counts = Arc::new([const { AtomicUsize::new(0) }; 2]);
        let io = Counted { stream: server.unwrap().0, counts: Arc::clone(&counts) };
        let (conn, io_loop) = connect(io, reader(), None);
        let left = refill_queue(&conn, FRAMES);
        tokio::spawn(io_loop);
        let expected = texts(std::iter::repeat_n("frame", FRAMES));
        let mut got = vec![0; expected.len()];
        tokio::time::timeout(Duration::from_secs(10), client.read_exact(&mut got)).await.unwrap().unwrap();
        assert_eq!(expected, got);
        assert_eq!(0, *left.lock().unwrap());

        let [polls, reads] = [0, 1].map(|i| counts[i].load(Ordering::SeqCst));
        // One look between every two batches, and one before waiting.
        assert!(polls >= FRAMES / MAX_QUEUED - 1, "{polls} looks");
        // Tokio takes an accepted socket to be readable until its first read says otherwise.
        assert!(reads <= 1, "{reads} system calls for {polls} looks");
    }

    /// Deviation D-072: messages received while a write is blocked are not delivered
    /// if that write fails.
    #[tokio::test]
    async fn deviation_d072_messages_behind_a_failed_write_are_not_delivered() {
        let gate = Gate::default();
        let conn = gate.connection().await;
        let inbox = Inbox::of(&gate, &conn);
        assert_eq!(Ok(true), conn.try_write_frame(&text("data"), Duration::from_millis(100)));
        until("a write", || gate.wire().writes > 0).await;
        gate.client_sends(1, b"hello");
        let unread = gate.wire().input.len();

        assert_eq!("i/o timeout", ended(&conn).await);
        gate.allow(usize::MAX);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!((vec![], unread), (inbox.messages(), gate.wire().input.len()));
    }

    /// Records what an inbound handler is given. Handed the first message, it
    /// asks for a close and returns only once the io loop has ended, so the
    /// connection ends while that message is being handed over.
    struct EndsOnFirstMessage {
        conn: WsConnection,
        io_loop_ended: Arc<std::sync::atomic::AtomicBool>,
        events: Mutex<Vec<String>>,
    }

    impl InboundHandler for EndsOnFirstMessage {
        fn on_message(self: Arc<Self>, msg: Bytes, _permit: ReadPermit) {
            close_without_waiting(&self.conn, 1000, "");
            let started = Instant::now();
            while !self.io_loop_ended.load(std::sync::atomic::Ordering::SeqCst) {
                assert!(started.elapsed() < Duration::from_secs(10), "the io loop did not end");
                std::thread::sleep(Duration::from_millis(5));
            }
            self.events.lock().unwrap().push(format!("message {}", String::from_utf8_lossy(&msg)));
        }

        fn on_end(self: Arc<Self>, _err: ConnectionError) {
            self.events.lock().unwrap().push("end".to_owned());
        }
    }

    /// A message received before the inbound handler is set is handed to it
    /// before the end, also when the connection ends while it is handed over.
    #[tokio::test]
    async fn the_end_follows_a_message_received_before_the_handler() {
        let gate = Gate::default();
        gate.allow(usize::MAX);
        let (conn, io_loop) = gate.connect();
        let io_loop_ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ended = Arc::clone(&io_loop_ended);
        tokio::spawn(async move {
            io_loop.await;
            ended.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        gate.client_sends(1, b"first");
        until("the message in the inbound slot", || conn.shared.lock().inbound.is_some()).await;

        let handler = Arc::new(EndsOnFirstMessage { conn: conn.clone(), io_loop_ended, events: Mutex::default() });
        let (set_on, set) = (conn.clone(), Arc::clone(&handler));
        tokio::task::spawn_blocking(move || set_on.set_inbound_handler(set)).await.unwrap();
        until("the end", || handler.events.lock().unwrap().len() == 2).await;
        assert_eq!(vec!["message first".to_owned(), "end".to_owned()], *handler.events.lock().unwrap());
    }

    /// Dropping or aborting the io future (including before its first poll) closes
    /// the connection, wakes waiters, fires `on_end` and releases the inbound handler.
    #[tokio::test]
    async fn cancelling_the_io_task_closes_the_connection_and_releases_the_handler() {
        // Case 1: dropped before first poll.
        let gate = Gate::default();
        let (conn, io_loop) = gate.connect();
        let inbox = Inbox::of(&gate, &conn);
        let weak_handler = Arc::downgrade(&inbox);
        drop(io_loop);
        assert!(conn.is_closed());
        assert_eq!("connection cancelled", ended(&conn).await);
        assert!(conn.try_write_frame(&text("late"), Duration::from_secs(1)).is_err());
        assert!(inbox.end().is_some());
        drop(inbox);
        assert!(weak_handler.upgrade().is_none(), "handler must be released");

        // Case 2: aborted while running with an active handler.
        let gate = Gate::default();
        gate.allow(usize::MAX);
        let (conn, io_loop) = gate.connect();
        let handle = tokio::spawn(io_loop);
        let inbox = Inbox::of(&gate, &conn);
        let weak_handler = Arc::downgrade(&inbox);
        gate.client_sends(1, b"hi");
        until("message delivered", || inbox.messages().len() == 1).await;

        handle.abort();
        let _ = handle.await;
        assert!(conn.is_closed());
        assert_eq!("connection cancelled", ended(&conn).await);
        assert!(conn.try_write_frame(&text("late"), Duration::from_secs(1)).is_err());
        assert!(inbox.end().is_some());
        drop(inbox);
        assert!(weak_handler.upgrade().is_none(), "handler must be released after abort");
    }
}
