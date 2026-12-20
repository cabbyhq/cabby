//! Go-style response writing for long-running handlers (SSE, long polling):
//! [`ResponseWriter`] (Go's `http.ResponseWriter` plus `http.Flusher`) and the
//! adapter serving such a handler on the hyper server ([`channel_response`]).
//!
//! # Design
//!
//! The SSE and Durable Streams handlers are written like their Go counterparts:
//! headers are edited, a status line is sent, and body bytes are written and
//! flushed by whoever holds the writer, which includes the session's writer on
//! the node's task pool. The writer is shared ([`SharedResponseWriter`]) between
//! the handler and the transport connection, so writes from both sides stay
//! ordered under one lock.
//!
//! On the server, [`ChannelResponseWriter`] turns these calls into a hyper
//! response the way Go's server frames one: the status line is recorded, and the
//! head goes out with the first flush, once more than
//! [`BUFFER_BEFORE_CHUNKING`] body bytes are written, or when the handler
//! finishes (then with a `Content-Length`, as Go sets one for a short body
//! written by a handler that returned). A missing `Content-Type` is sniffed from
//! the first body bytes, as Go does. Body bytes are queued for a streaming
//! [`Body`].
//!
//! # A client that does not read
//!
//! The queue is bounded: a write is taken while fewer than [`MAX_BUFFERED`]
//! bytes wait, so the queue holds less than [`MAX_BUFFERED`] plus one write
//! (hyper's own write buffer holds at most 16 more chunks, below its buffer
//! size). Sessions write with [`ResponseWriter::try_write`], which never waits:
//! a full queue refuses the write, the session keeps it, and the writable
//! handler runs once the client has taken enough for the queue to be under the
//! bound, as with the WebSocket connection's queue. So no thread waits for a
//! client to read. [`ResponseWriter::write`] still waits for room, at most
//! [`WRITE_TIMEOUT`] (handler setup, writers that are not sessions).
//!
//! # A write stall
//!
//! A write stall is data waiting in the server's queues (this queue, hyper's
//! write buffer) while the connection takes no bytes of it for the stall
//! limit (D-031, D-141, D-202). Progress is what the socket accepts: a
//! client that keeps reading is kept however much waits for it, as long as
//! the socket takes some bytes within each stall limit. On the server the
//! connection watches its own socket ([`channel_response_for`]): a write the
//! socket takes nothing of starts a timer in the connection's task, the next
//! byte taken stops it, and when it passes the connection ends. The timer
//! exists only while a write waits, and writes the socket takes read no
//! clock, so an idle stream costs nothing.
//!
//! A response its handler finished (a catch-up read, the end of a long poll)
//! has a stall limit of
//! [`STALL_WRITE_TIMEOUTS`](super::http_server::STALL_WRITE_TIMEOUTS) write
//! timeouts (15 s with [`WRITE_TIMEOUT`]). A client takes bytes in steps, as
//! its receive window opens again, so the slowest reader kept is about one
//! window step per stall limit.
//!
//! A long-lived live stream (an SSE stream;
//! [`ResponseWriter::live_stream`]) has no stall limit unless the server sets
//! `stream_stall_timeout`: no time limit applies to a client that keeps
//! reading. Once what was written before it went live (its history) has
//! left this queue, its socket's send buffer is capped until the request
//! ends, so a client that stops reading holds a bounded number of bytes
//! (what the socket and its receive buffer take); the rest waits in this
//! queue and then in its session, which disconnects it as too slow at its
//! pending limit. A session without a pending limit would keep the rest
//! without bound, so its stream has the stall limit of a finished response.
//!
//! Once the response winds down (its session closes: a disconnect, a slow
//! client, `sse_ttl`; or the server shuts down, which winds down every
//! stream response), what is left of it has one write timeout from then, so
//! a graceful shutdown does not wait for a client that stopped reading.
//!
//! The response then fails: its queue is dropped, writes fail with `i/o
//! timeout` ([`ResponseWriter::timed_out`]; the session disconnects and counts
//! a write timeout, as for a WebSocket), and the writable handler runs so a
//! waiting session finds out. A write that waits for room
//! ([`ResponseWriter::write`]) fails the same way when the client takes none
//! of the queue for the write timeout.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Frame;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::http_server::{BUFFER_BEFORE_CHUNKING, WriteStall};
use super::{Body, BoxError, Response};

/// Go's `http.ResponseWriter` plus `http.Flusher`.
pub trait ResponseWriter: Send {
    /// The headers sent with the status line (edits after it have no effect).
    fn headers_mut(&mut self) -> &mut http::HeaderMap;
    /// Sends the status line (Go `WriteHeader`; only the first call has effect).
    fn write_header(&mut self, status: u16);
    /// Writes body bytes (implicitly `write_header(200)` first).
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize>;
    /// Transfers an owned buffer to the response queue when supported.
    fn write_bytes(&mut self, data: Bytes) -> std::io::Result<usize> {
        self.write(&data)
    }
    /// Sends buffered data to the client (implicitly `write_header(200)` first).
    fn flush(&mut self);
    /// The handler returned: complete the response (Go's server does this after
    /// `ServeHTTP`). Later calls have no effect on the response.
    fn finish(&mut self) {}
    /// A handle that ends writes waiting for the client, taken before the
    /// writer is shared (see [`StopWaits`]); `None` when writes never wait.
    fn stop_waits_handle(&self) -> Option<StopWaits> {
        None
    }
    /// Whether [`ResponseWriter::try_write`] never waits for the client.
    fn nonblocking(&self) -> bool {
        false
    }
    /// Writes body bytes, the concatenation of `chunks`, without waiting for
    /// the client to read them: `Ok(false)` when the queue is full and nothing
    /// was written; the handler set with [`ResponseWriter::set_writable_handler`]
    /// then runs once the client has taken some of the queue, or the response
    /// failed. The chunks are queued together, without copying them. Writers
    /// that do not queue just write.
    fn try_write(&mut self, chunks: &[Bytes]) -> std::io::Result<bool> {
        self.write(&chunks.concat()).map(|_| true)
    }
    /// Sets the handler [`ResponseWriter::try_write`] promises to call after
    /// refusing a write.
    fn set_writable_handler(&mut self, _handler: WritableHandler) {}
    /// Whether the response failed with a write stall (see the module
    /// documentation): its writes fail with `i/o timeout`.
    fn timed_out(&self) -> bool {
        false
    }
    /// The response is a long-lived live stream (an SSE stream), whose
    /// session has a pending limit or not (`pending_limit`): it has no stall
    /// limit unless the server sets one or the session has no pending limit,
    /// and its socket's send buffer is capped once what was written before
    /// (history) has left the queue (see the module documentation). Called
    /// once the history is written.
    fn live_stream(&mut self, _pending_limit: bool) {}
}

/// Called when a refused [`ResponseWriter::try_write`] may succeed.
pub type WritableHandler = Arc<dyn Fn() + Send + Sync>;

/// Ends the writes of a [`ChannelResponseWriter`] that wait for the client to
/// read: [`StopWaits::stop`] makes a write that waits for queue space, and any
/// later one that would, fail at once without queuing its data. A transport
/// connection calls it when it closes, so closing never waits behind a write
/// to a slow client, and the writer is free for the handler to finish.
#[derive(Clone)]
pub struct StopWaits(Arc<ChannelShared>);

impl StopWaits {
    pub fn stop(&self) {
        self.0.state().stopped = true;
        self.0.space.notify_all();
    }

    /// The response winds down (its session closes): what is left of it has
    /// one write timeout from now (see the module documentation).
    pub fn wind_down(&self) {
        self.0.wind_down();
    }
}

impl std::fmt::Debug for StopWaits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StopWaits")
    }
}

impl<W: ResponseWriter + ?Sized> ResponseWriter for Box<W> {
    fn headers_mut(&mut self) -> &mut http::HeaderMap {
        (**self).headers_mut()
    }

    fn write_header(&mut self, status: u16) {
        (**self).write_header(status);
    }

    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        (**self).write(data)
    }

    fn write_bytes(&mut self, data: Bytes) -> std::io::Result<usize> {
        (**self).write_bytes(data)
    }

    fn flush(&mut self) {
        (**self).flush();
    }

    fn finish(&mut self) {
        (**self).finish();
    }

    fn stop_waits_handle(&self) -> Option<StopWaits> {
        (**self).stop_waits_handle()
    }

    fn nonblocking(&self) -> bool {
        (**self).nonblocking()
    }

    fn try_write(&mut self, chunks: &[Bytes]) -> std::io::Result<bool> {
        (**self).try_write(chunks)
    }

    fn set_writable_handler(&mut self, handler: WritableHandler) {
        (**self).set_writable_handler(handler);
    }

    fn timed_out(&self) -> bool {
        (**self).timed_out()
    }

    fn live_stream(&mut self, pending_limit: bool) {
        (**self).live_stream(pending_limit);
    }
}

/// A response writer shared by a handler and its transport connection.
pub type SharedResponseWriter = Arc<Mutex<dyn ResponseWriter>>;

/// Wraps a writer for sharing.
pub fn shared_writer(w: Box<dyn ResponseWriter>) -> SharedResponseWriter {
    Arc::new(Mutex::new(w))
}

/// Locks a shared writer (a panic while it was held does not poison it for others).
pub fn lock_writer(w: &SharedResponseWriter) -> MutexGuard<'_, dyn ResponseWriter + 'static> {
    w.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Body bytes queued for a slow client before writes are refused (or wait).
pub const MAX_BUFFERED: usize = 1024 * 1024;

/// How long the connection may take nothing while data waits for the client
/// before the response fails (and how long a waiting write waits for room).
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// The error of writes to a response that failed with a write stall (the
/// network timeout text, which the session counts as one).
fn timed_out() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, "i/o timeout")
}

#[derive(Default)]
struct ChannelState {
    chunks: VecDeque<Bytes>,
    buffered: usize,
    /// The handler finished: the body ends once the queue is drained.
    finished: bool,
    /// The client is gone (the body or the pending response was dropped).
    gone: bool,
    waker: Option<Waker>,
    /// The whole body's length, when the handler finished before the head
    /// was sent.
    exact: Option<u64>,
    /// Writes no longer wait for queue space (see [`StopWaits`]).
    stopped: bool,
    /// Writers waiting on `space`.
    waiters: usize,
    /// Called once the client has taken enough for a refused write to fit.
    writable: Option<WritableHandler>,
    /// A `try_write` was refused since the writable handler last ran.
    want_writable: bool,
    /// Since when a write has waited for room without the client taking any
    /// of the queue.
    stalled_since: Option<Instant>,
    /// The response failed with a write stall.
    failed: bool,
    /// The bytes written before the response became a live stream that are
    /// still queued: the socket's send buffer is capped once they are out.
    cap_after: Option<usize>,
}

impl ChannelState {
    /// The writable handler, taken off: the response is over.
    fn release_handler(&mut self) -> Option<WritableHandler> {
        let handler = self.writable.take();
        handler.filter(|_| std::mem::take(&mut self.want_writable))
    }
}

struct ChannelShared {
    state: Mutex<ChannelState>,
    space: Condvar,
    /// [`MAX_BUFFERED`] and [`WRITE_TIMEOUT`] (smaller in tests).
    max_buffered: usize,
    write_timeout: Duration,
    /// Cancelled when the client goes away (Go's request context).
    client_gone: CancellationToken,
    /// Cancelled when a waiting write fails: the server then drops the HTTP
    /// connection (`None` outside the server).
    abort: Option<CancellationToken>,
    /// The connection's write stall watch (`None` outside the server).
    stall: Option<WriteStall>,
    /// Where the writable handler of a failed waiting write runs.
    runtime: tokio::runtime::Handle,
}

impl ChannelShared {
    fn state(&self) -> MutexGuard<'_, ChannelState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn notify_waiters(&self, s: &ChannelState) {
        if s.waiters > 0 {
            self.space.notify_all();
        }
    }

    /// The response winds down: what is left of it has one write timeout
    /// from now, not the stall limit.
    fn wind_down(&self) {
        if let Some(stall) = &self.stall {
            stall.wind_down();
        }
    }

    /// The client is gone: the body or the pending response was dropped. When
    /// the connection ended with a write stall, the response failed with it.
    fn mark_gone(&self) {
        let stalled = self.stall.as_ref().is_some_and(WriteStall::stalled);
        let (waker, handler) = {
            let mut s = self.state();
            s.gone = true;
            s.failed |= stalled;
            s.chunks.clear();
            s.buffered = 0;
            s.stalled_since = None;
            self.notify_waiters(&s);
            (s.waker.take(), s.release_handler())
        };
        self.client_gone.cancel();
        drop(waker);
        // A session waiting for room finds out that the client is gone.
        if let Some(handler) = handler {
            handler();
        }
    }

    /// A waiting write's client took none of the queue for the write timeout:
    /// drop the queue, fail the writes, tell a waiting session, abort the
    /// connection. The writer holds the response writer's lock, so the session
    /// is told on the runtime, as the session's writes take that lock.
    fn fail(&self, mut s: MutexGuard<'_, ChannelState>) {
        s.failed = true;
        s.stalled_since = None;
        s.chunks.clear();
        s.buffered = 0;
        self.notify_waiters(&s);
        let waker = s.waker.take();
        let handler = s.release_handler();
        drop(s);
        if let Some(handler) = handler {
            drop(self.runtime.spawn(async move { handler() }));
        }
        if let Some(waker) = waker {
            waker.wake();
        }
        if let Some(abort) = &self.abort {
            abort.cancel();
        }
    }
}

/// A [`ResponseWriter`] producing a hyper response (see the module documentation).
pub struct ChannelResponseWriter {
    headers: http::HeaderMap,
    head: Option<oneshot::Sender<http::response::Parts>>,
    /// The status recorded by `write_header` before the head is sent.
    status: Option<u16>,
    /// Body bytes queued before the head (at most [`BUFFER_BEFORE_CHUNKING`]).
    pending: usize,
    /// The request is a HEAD request.
    head_request: bool,
    shared: Arc<ChannelShared>,
    finished: bool,
}

/// Go `bodyAllowedForStatus`.
fn body_allowed(status: u16) -> bool {
    !((100..200).contains(&status) || status == 204 || status == 304)
}

impl ChannelResponseWriter {
    /// Sends the head; `extra` are body bytes about to be queued (sniffed with
    /// the queued ones when there is no `Content-Type`).
    fn send_head(&mut self, extra: &[u8]) {
        let Some(tx) = self.head.take() else { return };
        let status = self.status.unwrap_or(200);
        if body_allowed(status)
            && !self.headers.contains_key(http::header::CONTENT_TYPE)
            && !self.headers.contains_key(http::header::TRANSFER_ENCODING)
        {
            // The first bytes only, as many as sniffing reads.
            let mut first = Vec::with_capacity(SNIFF_LEN);
            for chunk in self.shared.state().chunks.iter().map(|c| &c[..]).chain([extra]) {
                let take = chunk.len().min(SNIFF_LEN - first.len());
                first.extend_from_slice(&chunk[..take]);
                if first.len() == SNIFF_LEN {
                    break;
                }
            }
            if !first.is_empty() {
                self.headers
                    .insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static(sniff_content_type(&first)));
            }
        }
        let mut resp = http::Response::new(());
        *resp.status_mut() = http::StatusCode::from_u16(status).unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
        *resp.headers_mut() = std::mem::take(&mut self.headers);
        let (parts, ()) = resp.into_parts();
        // The receiver is gone when the client went away before the head.
        let _ = tx.send(parts);
    }

    /// Queues `data` before the head, within [`BUFFER_BEFORE_CHUNKING`].
    fn buffer_before_head(&mut self, data: Bytes) {
        self.pending += data.len();
        let mut s = self.shared.state();
        if !s.gone {
            s.buffered += data.len();
            s.chunks.push_back(data);
        }
    }
}

/// How many bytes of a body [`sniff_content_type`] reads (Go's `sniffLen`).
const SNIFF_LEN: usize = 512;

/// Go `http.DetectContentType` for the bodies Cabby writes: byte order marks,
/// HTML and XML documents, PDF, other binary data, and plain text.
pub fn sniff_content_type(data: &[u8]) -> &'static str {
    let data = &data[..data.len().min(SNIFF_LEN)];
    if data.starts_with(&[0xFE, 0xFF]) {
        return "text/plain; charset=utf-16be";
    }
    if data.starts_with(&[0xFF, 0xFE]) {
        return "text/plain; charset=utf-16le";
    }
    if data.starts_with(&[0xEF, 0xBB, 0xBF]) {
        return "text/plain; charset=utf-8";
    }
    let start = data.iter().position(|b| !b"\t\n\x0c\r ".contains(b)).unwrap_or(data.len());
    let text = &data[start..];
    const HTML: [&[u8]; 17] = [
        b"<!DOCTYPE HTML",
        b"<HTML",
        b"<HEAD",
        b"<SCRIPT",
        b"<IFRAME",
        b"<H1",
        b"<DIV",
        b"<FONT",
        b"<TABLE",
        b"<A",
        b"<STYLE",
        b"<TITLE",
        b"<B",
        b"<BODY",
        b"<BR",
        b"<P",
        b"<!--",
    ];
    for sig in HTML {
        if text.len() > sig.len()
            && text[..sig.len()].eq_ignore_ascii_case(sig)
            && matches!(text[sig.len()], b' ' | b'>')
        {
            return "text/html; charset=utf-8";
        }
    }
    if text.starts_with(b"<?xml") {
        return "text/xml; charset=utf-8";
    }
    if data.starts_with(b"%PDF-") {
        return "application/pdf";
    }
    if data.iter().any(|&b| matches!(b, 0x00..=0x08 | 0x0B | 0x0E..=0x1A | 0x1C..=0x1F)) {
        return "application/octet-stream";
    }
    "text/plain; charset=utf-8"
}

impl ResponseWriter for ChannelResponseWriter {
    fn headers_mut(&mut self) -> &mut http::HeaderMap {
        &mut self.headers
    }

    /// Records the status (only the first call counts); the head goes out with
    /// the first flush, a body larger than Go's buffer, or the handler's end.
    fn write_header(&mut self, status: u16) {
        if self.head.is_some() && self.status.is_none() {
            self.status = Some(status);
        }
    }

    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.write_bytes(Bytes::copy_from_slice(data))
    }

    fn write_bytes(&mut self, data: Bytes) -> std::io::Result<usize> {
        if self.finished {
            return Err(std::io::Error::other("http: response already finished"));
        }
        if data.is_empty() {
            return Ok(0);
        }
        let len = data.len();
        if self.head.is_some() && self.pending + len <= BUFFER_BEFORE_CHUNKING {
            self.buffer_before_head(data);
            return Ok(len);
        }
        self.send_head(&data);
        self.push(&[data], true).map(|_| len)
    }

    fn flush(&mut self) {
        // Queued bytes are sent as soon as the body is polled.
        self.send_head(&[]);
    }

    fn stop_waits_handle(&self) -> Option<StopWaits> {
        Some(StopWaits(self.shared.clone()))
    }

    fn nonblocking(&self) -> bool {
        true
    }

    /// Queues the chunks unless the queue is full (see the module docs).
    fn try_write(&mut self, chunks: &[Bytes]) -> std::io::Result<bool> {
        if self.finished {
            return Err(std::io::Error::other("http: response already finished"));
        }
        if chunks.iter().all(Bytes::is_empty) {
            return Ok(true);
        }
        if self.head.is_some() {
            // Before the head (not a session's write): as one write.
            let data = chunks.concat();
            if self.pending + data.len() <= BUFFER_BEFORE_CHUNKING {
                self.buffer_before_head(data.into());
                return Ok(true);
            }
            self.send_head(&data);
        }
        self.push(chunks, false)
    }

    fn set_writable_handler(&mut self, handler: WritableHandler) {
        let mut s = self.shared.state();
        if !s.gone && !s.failed {
            s.writable = Some(handler);
        }
    }

    fn timed_out(&self) -> bool {
        self.shared.state().failed
    }

    fn live_stream(&mut self, pending_limit: bool) {
        let Some(stall) = &self.shared.stall else { return };
        stall.live_stream(pending_limit);
        let mut s = self.shared.state();
        match s.buffered {
            0 => stall.cap_send_buffer(),
            queued => s.cap_after = Some(queued),
        }
    }

    fn finish(&mut self) {
        if self.finished {
            return;
        }
        if self.head.is_some() {
            // Go sets the length of a body the handler wrote in full (none for
            // a HEAD request that wrote nothing).
            let status = self.status.unwrap_or(200);
            let pending = self.pending as u64;
            if body_allowed(status)
                && !self.headers.contains_key(http::header::CONTENT_LENGTH)
                && !self.headers.contains_key(http::header::TRANSFER_ENCODING)
                && (!self.head_request || pending > 0)
            {
                self.headers.insert(http::header::CONTENT_LENGTH, http::HeaderValue::from(pending));
                self.shared.state().exact = Some(pending);
            }
            self.send_head(&[]);
        }
        self.finished = true;
        if let Some(stall) = &self.shared.stall {
            stall.finished();
        }
        let (waker, handler) = {
            let mut s = self.shared.state();
            s.finished = true;
            // Nothing is written from now on (the handler, maybe the session's,
            // is dropped outside the state lock).
            (s.waker.take(), s.writable.take())
        };
        if let Some(w) = waker {
            w.wake();
        }
        drop(handler);
    }
}

impl ChannelResponseWriter {
    /// Queues the chunks, together, once fewer than `max_buffered` bytes wait.
    /// With a full queue, `wait` waits for room (at most the write timeout
    /// without the client taking any, then the response fails); otherwise the
    /// write is refused (`Ok(false)`).
    fn push(&mut self, chunks: &[Bytes], wait: bool) -> std::io::Result<bool> {
        let shared = &self.shared;
        let mut s = shared.state();
        loop {
            if s.failed {
                return Err(timed_out());
            }
            if s.gone {
                return Err(std::io::ErrorKind::BrokenPipe.into());
            }
            if s.buffered < shared.max_buffered {
                break;
            }
            if s.stopped {
                return Err(std::io::Error::other("http: response writes stopped"));
            }
            if !wait {
                s.want_writable = true;
                return Ok(false);
            }
            // The deadline moves on whenever the client takes some of the queue.
            let since = *s.stalled_since.get_or_insert_with(Instant::now);
            let left = (since + shared.write_timeout).saturating_duration_since(Instant::now());
            if left.is_zero() {
                shared.fail(s);
                return Err(timed_out());
            }
            s.waiters += 1;
            s = shared.space.wait_timeout(s, left).unwrap_or_else(PoisonError::into_inner).0;
            s.waiters -= 1;
        }
        for chunk in chunks.iter().filter(|c| !c.is_empty()) {
            s.buffered += chunk.len();
            s.chunks.push_back(chunk.clone());
        }
        let waker = s.waker.take();
        drop(s);
        if let Some(w) = waker {
            w.wake();
        }
        Ok(true)
    }
}

impl Drop for ChannelResponseWriter {
    fn drop(&mut self) {
        self.finish();
    }
}

/// The streaming body of a [`ChannelResponseWriter`]'s response.
struct ChannelBody {
    shared: Arc<ChannelShared>,
}

impl hyper::body::Body for ChannelBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let shared = &self.shared;
        let mut s = shared.state();
        if let Some(chunk) = s.chunks.pop_front() {
            s.buffered -= chunk.len();
            if let Some(left) = s.cap_after {
                // Chunks are queued whole: the history ends at a chunk's end.
                s.cap_after = left.checked_sub(chunk.len()).filter(|&left| left > 0);
                if s.cap_after.is_none()
                    && let Some(stall) = &shared.stall
                {
                    stall.cap_send_buffer();
                }
            }
            let mut handler = None;
            if s.buffered < shared.max_buffered {
                s.stalled_since = None;
                if std::mem::take(&mut s.want_writable) {
                    handler = s.writable.clone();
                }
            } else if s.stalled_since.is_some() {
                // A waiting write does not fit yet, but the client takes
                // some: its write timeout starts again.
                s.stalled_since = Some(Instant::now());
            }
            shared.notify_waiters(&s);
            drop(s);
            if let Some(handler) = handler {
                handler();
            }
            return Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        if s.failed {
            return Poll::Ready(Some(Err(Box::new(timed_out()))));
        }
        if s.finished || s.gone {
            return Poll::Ready(None);
        }
        s.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        let s = self.shared.state();
        s.chunks.is_empty() && !s.failed && (s.finished || s.gone)
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        match self.shared.state().exact {
            Some(n) => hyper::body::SizeHint::with_exact(n),
            None => hyper::body::SizeHint::default(),
        }
    }
}

impl Drop for ChannelBody {
    fn drop(&mut self) {
        self.shared.mark_gone();
    }
}

/// Cancels the client token if the pending response is dropped (the client went
/// away before the head was sent), unless disarmed.
struct PendingGuard(Option<Arc<ChannelShared>>);

impl PendingGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if let Some(shared) = self.0.take() {
            shared.mark_gone();
        }
    }
}

/// A writer, the token cancelled when the client goes away, and the future of the
/// response the writer produces (it resolves once the head is sent; the body
/// streams what is written afterwards and ends when the writer finishes or is
/// dropped).
pub fn channel_response()
-> (ChannelResponseWriter, CancellationToken, impl std::future::Future<Output = Response> + Send + 'static) {
    channel_response_with_limits(MAX_BUFFERED, WRITE_TIMEOUT, false, None, None)
}

/// [`channel_response`] for `req`, a stream response with `write_timeout`
/// (normally [`WRITE_TIMEOUT`]): a HEAD response gets no `Content-Length: 0`
/// when nothing is written, the token is also cancelled when the client
/// closes its side of the connection (the request's context ends), and
/// the connection watches its writes for a write stall of
/// [`STALL_WRITE_TIMEOUTS`](super::http_server::STALL_WRITE_TIMEOUTS) write timeouts, which fails the response (see the
/// module documentation).
pub fn channel_response_for<B>(
    req: &http::Request<B>,
    write_timeout: Duration,
) -> (ChannelResponseWriter, CancellationToken, impl std::future::Future<Output = Response> + Send + 'static) {
    let stall = super::http_server::write_stall(req);
    if let Some(stall) = &stall {
        stall.start(write_timeout);
    }
    new_channel_response(
        MAX_BUFFERED,
        write_timeout,
        req.method() == http::Method::HEAD,
        super::http_server::client_closed(req),
        super::http_server::abort_connection(req),
        stall,
    )
}

/// A channel response outside the server, with the given limits (tests).
pub(crate) fn channel_response_with_limits(
    max_buffered: usize,
    write_timeout: Duration,
    head_request: bool,
    client_closed: Option<CancellationToken>,
    abort: Option<CancellationToken>,
) -> (ChannelResponseWriter, CancellationToken, impl std::future::Future<Output = Response> + Send + 'static) {
    new_channel_response(max_buffered, write_timeout, head_request, client_closed, abort, None)
}

fn new_channel_response(
    max_buffered: usize,
    write_timeout: Duration,
    head_request: bool,
    client_closed: Option<CancellationToken>,
    abort: Option<CancellationToken>,
    stall: Option<WriteStall>,
) -> (ChannelResponseWriter, CancellationToken, impl std::future::Future<Output = Response> + Send + 'static) {
    let (tx, rx) = oneshot::channel();
    let shared = Arc::new(ChannelShared {
        state: Mutex::new(ChannelState::default()),
        space: Condvar::new(),
        max_buffered,
        write_timeout,
        client_gone: client_closed.map_or_else(CancellationToken::new, |c| c.child_token()),
        abort,
        stall,
        runtime: super::http_server::runtime_handle(),
    });
    let writer = ChannelResponseWriter {
        headers: http::HeaderMap::new(),
        head: Some(tx),
        status: None,
        pending: 0,
        head_request,
        shared: shared.clone(),
        finished: false,
    };
    let client_gone = shared.client_gone.clone();
    let mut guard = PendingGuard(Some(shared.clone()));
    let response = async move {
        let parts = match rx.await {
            Ok(parts) => parts,
            // The writer was dropped without a status line (cannot happen: dropping
            // finishes it, which sends one).
            Err(_) => return super::status_response(500),
        };
        guard.disarm();
        let body: Body = ChannelBody { shared }.boxed();
        http::Response::from_parts(parts, body)
    };
    (writer, client_gone, response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::tests::support::{
        STALL_TEST_STREAM_STALL_TIMEOUT, STALL_TEST_WRITE_TIMEOUT, closed_within, start, stream_request,
    };
    use crate::server::{HttpServer, Request, STALL_WRITE_TIMEOUTS};

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
    }

    #[test]
    fn head_is_sent_with_the_first_write_and_body_streams() {
        runtime().block_on(async {
            let (mut w, gone, resp) = channel_response();
            w.headers_mut().insert("x-test", http::HeaderValue::from_static("1"));
            let writer = std::thread::spawn(move || {
                w.write(b"hello ").unwrap();
                w.write(b"world").unwrap();
                w.finish();
            });
            let resp = resp.await;
            assert_eq!(200, resp.status());
            assert_eq!("1", resp.headers()["x-test"]);
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&b"hello world"[..], &body[..]);
            writer.join().unwrap();
            assert!(gone.is_cancelled(), "the body was dropped after being read");
        });
    }

    #[tokio::test]
    async fn owned_writes_reach_the_body_without_copying() {
        for len in [32, MAX_BUFFERED + 1] {
            let (w, _gone, resp) = channel_response();
            let mut writer = Box::new(w) as Box<dyn ResponseWriter>;
            let bytes = Bytes::from(vec![42; len]);
            assert_eq!(writer.write_bytes(bytes.clone()).unwrap(), len);
            writer.finish();
            let mut body = resp.await.into_body();
            let chunk = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(chunk.len(), len);
            assert_eq!(bytes.as_ptr(), chunk.as_ptr());
            assert!(body.frame().await.is_none());
        }
    }

    #[test]
    fn status_line_without_body() {
        runtime().block_on(async {
            let (mut w, _gone, resp) = channel_response();
            w.write_header(401);
            drop(w);
            let resp = resp.await;
            assert_eq!(401, resp.status());
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            assert!(body.is_empty());
        });
    }

    #[test]
    fn dropping_the_pending_response_cancels_the_client_token() {
        let (_w, gone, resp) = channel_response();
        drop(resp);
        assert!(gone.is_cancelled());
    }

    /// Deviation D-031: a write to a client that stopped reading fails once the
    /// queue is full and stays full for the write timeout (Go blocks indefinitely).
    #[test]
    fn deviation_d031_writes_to_a_stalled_client_time_out() {
        runtime().block_on(async {
            let (mut w, _gone, resp) = channel_response_with_limits(4, Duration::from_millis(50), false, None, None);
            w.write_header(200);
            w.flush();
            // The client got the head but reads nothing.
            let _resp = resp.await;
            let writer = std::thread::spawn(move || {
                w.write(b"1234").expect("fits the queue");
                let started = Instant::now();
                let err = w.write(b"5").expect_err("the queue is full");
                (err.kind(), started.elapsed())
            });
            let (kind, waited) = writer.join().unwrap();
            assert_eq!(std::io::ErrorKind::TimedOut, kind);
            assert!(waited >= Duration::from_millis(50), "{waited:?}");
        });
    }

    /// D-031: `StopWaits::stop` ends a write that waits for queue space at
    /// once, without queuing its data; writes that fit the queue still go.
    #[test]
    fn deviation_d031_stop_ends_a_write_waiting_for_room() {
        runtime().block_on(async {
            let (mut w, _gone, resp) = channel_response_with_limits(4, Duration::from_secs(60), false, None, None);
            let stop = w.stop_waits_handle().expect("channel writes can wait");
            w.write_header(200);
            w.flush();
            let resp = resp.await;
            w.write(b"1234").expect("fits the queue");
            let (tx, rx) = std::sync::mpsc::channel();
            let writer = std::thread::spawn(move || {
                let _ = tx.send(w.write(b"5").map_err(|e| e.to_string()));
                w
            });
            stop.stop();
            let res = rx.recv_timeout(Duration::from_secs(5)).expect("the waiting write ends");
            assert_eq!(Err("http: response writes stopped".to_owned()), res);
            let mut w = writer.join().unwrap();
            w.finish();
            assert_eq!(&b"1234"[..], &resp.into_body().collect().await.unwrap().to_bytes()[..]);
        });
    }

    /// A writable handler that counts its calls.
    fn writable_counter() -> (WritableHandler, std::sync::mpsc::Receiver<()>) {
        let (tx, rx) = std::sync::mpsc::channel();
        let tx = Mutex::new(tx);
        (
            Arc::new(move || {
                let _ = tx.lock().unwrap().send(());
            }),
            rx,
        )
    }

    fn kind(res: std::io::Result<bool>) -> Result<bool, (std::io::ErrorKind, String)> {
        res.map_err(|e| (e.kind(), e.to_string()))
    }

    /// D-141: a write that finds the queue full is refused at once instead of
    /// waiting for the client (no thread waits for it), and the writable
    /// handler runs once the client has taken some of the queue; the refused
    /// data fits then, and the client gets everything once, in order.
    #[test]
    fn deviation_d141_try_write_refuses_a_full_queue_without_waiting() {
        runtime().block_on(async {
            let (mut w, _gone, resp) = channel_response_with_limits(4, Duration::from_secs(60), false, None, None);
            assert!(w.nonblocking(), "the channel writer never waits in try_write");
            let (handler, writable) = writable_counter();
            w.set_writable_handler(handler);
            w.write_header(200);
            w.flush();
            let resp = resp.await;
            assert_eq!(Ok(true), kind(w.try_write(&[Bytes::from_static(b"1234")])));
            let (tx, rx) = std::sync::mpsc::channel();
            let writer = std::thread::spawn(move || {
                let _ = tx.send(kind(w.try_write(&[Bytes::from_static(b"5")])));
                w
            });
            assert_eq!(Ok(false), rx.recv_timeout(Duration::from_secs(5)).expect("refused without waiting"));
            let mut w = writer.join().unwrap();
            assert!(writable.try_recv().is_err(), "the client has taken nothing yet");

            let mut body = resp.into_body();
            let first = body.frame().await.expect("a frame").expect("data").into_data().unwrap();
            assert_eq!(&b"1234"[..], &first[..]);
            writable.recv_timeout(Duration::from_secs(5)).expect("the writable handler runs");
            assert_eq!(Ok(true), kind(w.try_write(&[Bytes::from_static(b"5")])));
            w.finish();
            assert_eq!(&b"5"[..], &body.collect().await.unwrap().to_bytes()[..]);
            assert!(writable.try_recv().is_err(), "called once per refusal");
        });
    }

    /// A server whose `/stream` responses are live streams through a channel
    /// writer with [`STALL_TEST_WRITE_TIMEOUT`], each handed to `respond` on
    /// a thread of its own, and its address. `stream_stall_timeout` is the
    /// server's setting.
    fn stream_server(
        stream_stall_timeout: Option<Duration>,
        respond: impl Fn(ChannelResponseWriter) + Send + Sync + 'static,
    ) -> (Arc<HttpServer>, std::net::SocketAddr) {
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        if let Some(timeout) = stream_stall_timeout {
            server.set_stream_stall_timeout(timeout);
        }
        let respond = Arc::new(respond);
        server.setup_handler("/stream", move |req: Request| {
            let respond = respond.clone();
            async move {
                let (mut w, _gone, response) = channel_response_for(&req, STALL_TEST_WRITE_TIMEOUT);
                w.live_stream(true);
                std::thread::spawn(move || respond(w));
                response.await
            }
        });
        let addr = start(&server);
        (server, addr)
    }

    /// The client of [`stream_server`] reads nothing; its receive buffer is small.
    fn stopped_client(addr: std::net::SocketAddr) -> std::net::TcpStream {
        stream_request(addr, "/stream", Some(4096))
    }

    /// Writes `total` bytes in chunks of `chunk` bytes, as one response of
    /// [`stream_server`]; none is refused (the queue's bound is far).
    fn write_below_the_bound(w: &mut ChannelResponseWriter, total: usize, chunk: usize) {
        w.write_header(200);
        w.flush();
        let data = Bytes::from(vec![b'x'; chunk]);
        for _ in 0..total / chunk {
            assert_eq!(Ok(true), kind(w.try_write(std::slice::from_ref(&data))));
        }
    }

    /// Waits up to `within` for the response to fail with a write stall: how
    /// long that took, if it did.
    fn wait_for_the_stall(w: &ChannelResponseWriter, within: Duration) -> Option<Duration> {
        let started = Instant::now();
        while started.elapsed() < within {
            if w.timed_out() {
                return Some(started.elapsed());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    }

    /// D-141, keeping D-031's rule, with D-202's definition: with
    /// `stream_stall_timeout` set, when the connection takes nothing for it
    /// while a refused write waits, the response fails. What is queued is
    /// dropped, writes fail with `i/o timeout`, and the writable handler runs
    /// (so the session finds out); the server ends the connection.
    #[test]
    fn deviation_d141_a_client_that_takes_nothing_fails_the_response() {
        let (tx, rx) = std::sync::mpsc::channel();
        let (_server, addr) = stream_server(Some(STALL_TEST_STREAM_STALL_TIMEOUT), move |mut w| {
            let (handler, writable) = writable_counter();
            w.set_writable_handler(handler);
            w.write_header(200);
            w.flush();
            // Refused writes wait for the handler until one fails.
            let chunk = Bytes::from(vec![b'x'; 16 * 1024]);
            let mut told = 0;
            while let Ok(written) = w.try_write(std::slice::from_ref(&chunk)) {
                if !written {
                    if writable.recv_timeout(Duration::from_secs(10)).is_err() {
                        break;
                    }
                    told += 1;
                }
            }
            let _ = tx.send((told, w.timed_out(), kind(w.try_write(&[chunk])), kind(w.write(b"6").map(|_| true))));
        });
        let mut client = stopped_client(addr);
        let (told, timed_out, try_write, write) = rx.recv_timeout(Duration::from_secs(15)).expect("the response ends");
        assert!(told > 0, "the writable handler runs");
        assert!(timed_out);
        let failed = Err((std::io::ErrorKind::TimedOut, "i/o timeout".to_owned()));
        assert_eq!((&failed, &failed), (&try_write, &write));
        let (_, received) =
            closed_within(&mut client, Duration::from_secs(10)).expect("the server ends the connection");
        assert!(received.len() < MAX_BUFFERED, "the queue was dropped: {} bytes came", received.len());
    }

    /// Pins D-202: with `stream_stall_timeout` set, a write stall below the
    /// queue's bound fails a live stream too: data that waits in the server
    /// while the connection takes nothing for that long. The client reads
    /// nothing; its receive buffer and the socket's capped send buffer fill
    /// first, and 768 KiB, three quarters of the bound, are more than they
    /// hold (macOS gives the client about 320 KiB whatever it asks).
    #[test]
    fn deviation_d202_with_a_stream_stall_timeout_a_stall_below_the_queues_bound_fails_the_response() {
        let (tx, rx) = std::sync::mpsc::channel();
        let (_server, addr) = stream_server(Some(STALL_TEST_STREAM_STALL_TIMEOUT), move |mut w| {
            let started = Instant::now();
            write_below_the_bound(&mut w, 768 * 1024, 1024);
            let stalled = wait_for_the_stall(&w, Duration::from_secs(10)).map(|_| started.elapsed());
            let _ = tx.send((stalled, kind(w.try_write(&[Bytes::from_static(b"late")]))));
        });
        let _client = stopped_client(addr);
        let (stalled, late) = rx.recv_timeout(Duration::from_secs(15)).expect("the response ends");
        let stalled = stalled.expect("the response fails within 10 s");
        // Timed from before the first write; before the stall limit of a
        // finished response (the exact timing is pinned with a paused clock
        // in `http_server`).
        assert!(
            STALL_TEST_STREAM_STALL_TIMEOUT <= stalled && stalled < STALL_TEST_WRITE_TIMEOUT * STALL_WRITE_TIMEOUTS,
            "failed after {stalled:?}"
        );
        assert_eq!(Err((std::io::ErrorKind::TimedOut, "i/o timeout".to_owned())), late);
    }

    /// Pins D-202: by default a live stream has no stall limit. Data waits
    /// below the queue's bound with the client reading nothing, past the
    /// stall limit of a finished response, and the response stays; once it
    /// winds down (its session closes), it fails within a write timeout.
    #[test]
    fn deviation_d202_a_live_stream_has_no_stall_limit_until_it_winds_down() {
        let (tx, rx) = std::sync::mpsc::channel();
        let (_server, addr) = stream_server(None, move |mut w| {
            write_below_the_bound(&mut w, 768 * 1024, 1024);
            let kept = wait_for_the_stall(&w, STALL_TEST_WRITE_TIMEOUT * (STALL_WRITE_TIMEOUTS + 2));
            w.stop_waits_handle().expect("a channel writer").wind_down();
            let _ = tx.send((kept, wait_for_the_stall(&w, Duration::from_secs(10))));
        });
        let _client = stopped_client(addr);
        let (kept, wound_down) = rx.recv_timeout(Duration::from_secs(25)).expect("the response ends");
        assert_eq!(None, kept, "no stall limit");
        let wound_down = wound_down.expect("the response fails once it winds down");
        // One write timeout (pinned with a paused clock in `http_server`),
        // less than the stall limit of a finished response.
        assert!(wound_down < STALL_TEST_WRITE_TIMEOUT * STALL_WRITE_TIMEOUTS, "failed after {wound_down:?}");
    }

    /// Pins D-202: at the server's shutdown a stream response winds down,
    /// whatever its kind (a long poll, a catch-up read): here a live stream
    /// with no stall limit, whose client stopped reading, is kept past the
    /// stall limit of a finished response, then fails within a write timeout
    /// of the shutdown.
    #[test]
    fn deviation_d202_a_stream_response_winds_down_at_shutdown() {
        let (tx, rx) = std::sync::mpsc::channel();
        let (server, addr) = stream_server(None, move |mut w| {
            write_below_the_bound(&mut w, 768 * 1024, 1024);
            let _ = tx.send(wait_for_the_stall(&w, Duration::from_secs(20)).map(|_| Instant::now()));
        });
        let _client = stopped_client(addr);
        std::thread::sleep(STALL_TEST_WRITE_TIMEOUT * (STALL_WRITE_TIMEOUTS + 1));
        let shutdown = Instant::now();
        server.shutdown();
        let failed = rx.recv_timeout(Duration::from_secs(25)).expect("the handler waits for the stall");
        let after = failed.expect("the response fails within 20 s").duration_since(shutdown);
        assert!(after < STALL_TEST_WRITE_TIMEOUT * STALL_WRITE_TIMEOUTS, "failed {after:?} after the shutdown");
    }

    /// D-202: bytes written before a response becomes a live stream (its
    /// history) go out with the socket's own send buffer: the cap applies
    /// once they have left the queue.
    #[test]
    fn a_live_stream_caps_the_send_buffer_once_its_history_is_out() {
        let (tx, rx) = std::sync::mpsc::channel();
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler("/stream", move |req: Request| {
            let tx = tx.clone();
            async move {
                let conn = crate::server::TestConn::of(&req);
                let (mut w, _gone, response) = channel_response_for(&req, STALL_TEST_WRITE_TIMEOUT);
                std::thread::spawn(move || {
                    // Kept before the head (not flushed): the body takes
                    // none of it yet.
                    w.write_header(200);
                    w.write(b"history").unwrap();
                    w.live_stream(true);
                    let queued = conn.caps_send_buffer();
                    w.flush();
                    let started = Instant::now();
                    while !conn.caps_send_buffer() && started.elapsed() < Duration::from_secs(10) {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    let _ = tx.send((queued, conn.caps_send_buffer()));
                    drop(w);
                });
                response.await
            }
        });
        let _client = stream_request(start(&server), "/stream", None);
        let (queued, out) = rx.recv_timeout(Duration::from_secs(15)).expect("the handler reports");
        assert_eq!((false, true), (queued, out), "capped while the history is queued, once it is out");
    }

    /// D-141 with D-202's definition: a finished response whose client takes
    /// nothing of what is left for the stall limit of a finished response
    /// (a live stream until the handler finished, here before the first
    /// write: its send buffer is capped all the same) ends the connection, so
    /// a stalled client keeps neither its connection nor a graceful shutdown
    /// waiting. The client reads nothing until the response failed, then what
    /// was sent and the end of the connection without the rest. (The stall
    /// limit's timing is pinned with a paused clock in `http_server`.)
    #[test]
    fn deviation_d141_a_finished_response_the_client_does_not_take_is_aborted() {
        const TOTAL: usize = 768 * 1024;
        let (tx, rx) = std::sync::mpsc::channel();
        let (_server, addr) = stream_server(None, move |mut w| {
            write_below_the_bound(&mut w, TOTAL, 4096);
            w.finish();
            let _ = tx.send(wait_for_the_stall(&w, Duration::from_secs(20)));
        });
        let mut client = stopped_client(addr);
        let stalled = rx.recv_timeout(Duration::from_secs(25)).expect("the handler waits for the stall");
        stalled.expect("the response fails within 20 s");
        let (_, received) =
            closed_within(&mut client, Duration::from_secs(10)).expect("the server ends the connection");
        assert!(received.len() < TOTAL, "{} bytes came", received.len());
        assert!(!received.ends_with(b"0\r\n\r\n"), "the body is incomplete");
    }

    /// Pins D-202: a finished response keeps its stall limit to its end. Its
    /// client reads in steps, pausing one and a half write timeouts between them,
    /// so the socket takes nothing for longer than one write timeout while
    /// most of the body waits; the client gets the whole body.
    #[test]
    fn deviation_d202_a_finished_response_read_in_steps_is_complete() {
        use std::io::Read as _;
        const TOTAL: usize = 640 * 1024;
        const STEP: usize = 192 * 1024;
        let (_server, addr) = stream_server(None, move |mut w| {
            write_below_the_bound(&mut w, TOTAL, 4096);
            w.finish();
        });
        let mut client = stream_request(addr, "/stream", Some(16 * 1024));
        let (mut received, mut buf) = (Vec::new(), vec![0u8; 16 * 1024]);
        while !received.ends_with(b"0\r\n\r\n") {
            std::thread::sleep(STALL_TEST_WRITE_TIMEOUT * 3 / 2);
            let step = received.len() + STEP;
            while received.len() < step && !received.ends_with(b"0\r\n\r\n") {
                match client.read(&mut buf) {
                    Ok(0) => panic!("the server ended the connection after {} bytes", received.len()),
                    Ok(n) => received.extend_from_slice(&buf[..n]),
                    Err(e) => panic!("{e} after {} bytes", received.len()),
                }
            }
        }
        assert!(received.len() > TOTAL, "{} bytes came", received.len());
    }

    /// Fills a queue of 4 bytes to 7 in four chunks (`1`, `2`, `3`, `4567`),
    /// so the client takes three of them before a write fits again.
    fn fill_in_four_chunks(w: &mut ChannelResponseWriter) {
        for chunk in [&b"1"[..], b"2", b"3", b"4567"] {
            assert_eq!(Ok(true), kind(w.try_write(&[Bytes::copy_from_slice(chunk)])));
        }
    }

    /// Takes the four chunks of [`fill_in_four_chunks`], one every `pause`.
    async fn take_four_chunks(body: &mut Body, pause: Duration) {
        for chunk in [&b"1"[..], b"2", b"3", b"4567"] {
            tokio::time::sleep(pause).await;
            let frame = body.frame().await.expect("a frame").expect("data").into_data().unwrap();
            assert_eq!(chunk, &frame[..]);
        }
    }

    /// D-141: a client that takes some of a full queue, too little for a
    /// refused write to fit, keeps the response going, and the writable
    /// handler runs once the write fits: here it takes a chunk every 150 ms
    /// for 600 ms with a write timeout of 500 ms.
    #[test]
    fn a_client_that_takes_some_of_a_full_queue_keeps_a_refused_write() {
        runtime().block_on(async {
            let abort = CancellationToken::new();
            let (mut w, _gone, resp) =
                channel_response_with_limits(4, Duration::from_millis(500), false, None, Some(abort.clone()));
            let (handler, writable) = writable_counter();
            w.set_writable_handler(handler);
            w.write_header(200);
            w.flush();
            let mut body = resp.await.into_body();
            fill_in_four_chunks(&mut w);
            assert_eq!(Ok(false), kind(w.try_write(&[Bytes::from_static(b"8")])));

            take_four_chunks(&mut body, Duration::from_millis(150)).await;
            assert!(!abort.is_cancelled(), "the response failed while the client took data");
            writable.recv_timeout(Duration::from_secs(5)).expect("the writable handler runs");
            assert_eq!(Ok(true), kind(w.try_write(&[Bytes::from_static(b"8")])));
            w.finish();
            assert_eq!(&b"8"[..], &body.collect().await.unwrap().to_bytes()[..]);
        });
    }

    /// D-031: the same for a write that waits for room.
    #[test]
    fn a_client_that_takes_some_of_a_full_queue_keeps_a_waiting_write() {
        runtime().block_on(async {
            let (mut w, _gone, resp) = channel_response_with_limits(4, Duration::from_millis(500), false, None, None);
            w.write_header(200);
            w.flush();
            let mut body = resp.await.into_body();
            fill_in_four_chunks(&mut w);
            let writer = std::thread::spawn(move || {
                let res = w.write(b"8").map_err(|e| e.to_string());
                w.finish();
                res
            });

            take_four_chunks(&mut body, Duration::from_millis(150)).await;
            assert_eq!(&b"8"[..], &body.collect().await.unwrap().to_bytes()[..]);
            assert_eq!(Ok(1), writer.join().unwrap());
        });
    }

    /// A finished response whose client reads it is not aborted.
    #[test]
    fn a_finished_response_that_is_read_is_not_aborted() {
        runtime().block_on(async {
            let abort = CancellationToken::new();
            let (mut w, _gone, resp) =
                channel_response_with_limits(4, Duration::from_millis(50), false, None, Some(abort.clone()));
            w.write_header(200);
            w.flush();
            let resp = resp.await;
            w.write(b"12").unwrap();
            w.finish();
            assert_eq!(&b"12"[..], &resp.into_body().collect().await.unwrap().to_bytes()[..]);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!abort.is_cancelled());
        });
    }

    #[test]
    fn a_reading_client_unblocks_writers() {
        runtime().block_on(async {
            let (mut w, _gone, resp) = channel_response_with_limits(4, Duration::from_secs(5), false, None, None);
            w.write_header(200);
            w.flush();
            let resp = resp.await;
            let writer = std::thread::spawn(move || {
                for _ in 0..10 {
                    w.write(b"1234").expect("the client reads");
                }
            });
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            writer.join().unwrap();
            assert_eq!(40, body.len());
        });
    }

    #[test]
    fn writes_fail_once_the_client_is_gone() {
        runtime().block_on(async {
            let (mut w, gone, resp) = channel_response();
            w.write_header(200);
            w.flush();
            drop(resp.await);
            assert!(gone.is_cancelled());
            assert!(w.write(b"late").is_err());
        });
    }

    /// Low (HTTP framing): like Go's server, a short body written by a
    /// handler that returns without flushing gets a `Content-Length` (and a
    /// sniffed `Content-Type` when it set none); a flushed or longer body
    /// streams (chunked). Before, every response streamed.
    #[test]
    fn frames_responses_like_go() {
        use hyper::body::Body as _;
        runtime().block_on(async {
            let (mut w, _gone, resp) = channel_response();
            w.headers_mut().insert("content-type", http::HeaderValue::from_static("application/json"));
            w.write(b"[1,").unwrap();
            w.write(b"2]").unwrap();
            w.finish();
            let resp = resp.await;
            assert_eq!("5", resp.headers()["content-length"]);
            assert_eq!("application/json", resp.headers()["content-type"]);
            assert_eq!(Some(5), resp.body().size_hint().exact());

            let (mut w, _gone, resp) = channel_response();
            w.write_header(400);
            w.write(b"bad request\n").unwrap();
            drop(w);
            let resp = resp.await;
            assert_eq!(400, resp.status());
            assert_eq!("12", resp.headers()["content-length"]);
            assert_eq!("text/plain; charset=utf-8", resp.headers()["content-type"]);

            // Nothing written: `Content-Length: 0`, except for HEAD requests
            // and statuses without a body.
            let (mut w, _gone, resp) = channel_response();
            w.write_header(204);
            drop(w);
            assert!(resp.await.headers().get("content-length").is_none());
            let (w, _gone, resp) = channel_response_for(&http::Request::head("/").body(()).unwrap(), WRITE_TIMEOUT);
            drop(w);
            assert!(resp.await.headers().get("content-length").is_none());
            let (w, _gone, resp) = channel_response_for(&http::Request::get("/").body(()).unwrap(), WRITE_TIMEOUT);
            drop(w);
            assert_eq!("0", resp.await.headers()["content-length"]);

            // The head waits for a flush (only the first status counts).
            let (mut w, _gone, resp) = channel_response();
            w.write_header(200);
            w.write_header(500);
            let mut resp = Box::pin(resp);
            assert!(tokio::time::timeout(Duration::from_millis(50), resp.as_mut()).await.is_err());
            w.flush();
            let resp = resp.await;
            assert_eq!(200, resp.status());
            assert!(resp.headers().get("content-length").is_none());
            assert_eq!(None, resp.body().size_hint().exact());

            // More than Go's 2048-byte buffer: the head goes out, chunked.
            let (mut w, _gone, resp) = channel_response();
            w.write(&[b'a'; 2048]).unwrap();
            let mut resp = Box::pin(resp);
            assert!(tokio::time::timeout(Duration::from_millis(50), resp.as_mut()).await.is_err());
            w.write(b"b").unwrap();
            let resp = resp.await;
            assert!(resp.headers().get("content-length").is_none());
            assert_eq!("text/plain; charset=utf-8", resp.headers()["content-type"]);
            drop(w);
            assert_eq!(2049, resp.into_body().collect().await.unwrap().to_bytes().len());

            // Only the first 512 bytes are sniffed, across the queued bytes
            // and the write that sends the head.
            let (mut w, _gone, resp) = channel_response();
            w.write(&[b'a'; 300]).unwrap();
            w.write(&[[b'b'; 2000].as_slice(), b"\x00"].concat()).unwrap();
            assert_eq!("text/plain; charset=utf-8", resp.await.headers()["content-type"]);
        });
    }

    #[test]
    fn sniffs_content_types_like_go() {
        assert_eq!("text/plain; charset=utf-8", sniff_content_type(b"Ah, ha, ha, ha, stayin' alive"));
        assert_eq!("text/html; charset=utf-8", sniff_content_type(b"\n <html><body>"));
        assert_eq!("text/xml; charset=utf-8", sniff_content_type(b"<?xml version=\"1.0\"?>"));
        assert_eq!("application/octet-stream", sniff_content_type(b"\x00\x01"));
        assert_eq!("text/plain; charset=utf-8", sniff_content_type("caf\u{e9}".as_bytes()));
    }
}
