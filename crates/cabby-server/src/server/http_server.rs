//! The HTTP server (upstream `server.HTTPServer` and `server.ForPort`).
//!
//! # Design
//!
//! * **One server per port.** Components share a port through [`for_port`], as
//!   upstream: the WebSocket endpoints, health, the broadcast endpoint, the API and
//!   Prometheus register routes on the main server when they are configured with
//!   its port, and get their own server otherwise. A server one of them starts
//!   before the others have mounted their routes accepts once they have: the
//!   runner holds it ([`HttpServer::hold`]) until then.
//! * **hyper, HTTP/1.1.** Each accepted connection is one Tokio task running a
//!   hyper `http1` connection with upgrades enabled. Nothing else is allocated per
//!   connection: no per-connection buffers outside hyper's own (released when a
//!   WebSocket upgrade takes the socket over), no per-connection timers except the
//!   5s header read timeout and the idle timeout. The header timeout is Go's
//!   `ReadHeaderTimeout: 5s` as upstream sets it: it covers the first request's
//!   head from the accept, and each later request's head from its first 4
//!   bytes, or from the previous response if they came with or during it
//!   ([`HeaderTimeout`]). Servers made from [`ServerDefaults`] close a
//!   keep-alive connection that waits `idle_timeout` for its next request
//!   (620 s by default); the idle timer never runs while a
//!   request is read or answered (streamed responses and long polls included)
//!   or on an upgraded connection. There is no read timeout, and no write
//!   timeout except on a connection serving a stream response (SSE, Durable
//!   Streams): there a write that waits the stall limit with the socket
//!   taking nothing ends the connection ([`WriteStall`]); that timer exists
//!   only while a write waits. The stall limit of a finished response is
//!   [`STALL_WRITE_TIMEOUTS`] write timeouts; a live stream has none unless
//!   the server sets `stream_stall_timeout` or its session has no pending
//!   limit, and every stream response has only one write timeout once it
//!   winds down (its session closes, or the server shuts down). A live
//!   stream's socket gets a send buffer of [`STREAM_SEND_BUFFER`] until the
//!   request ends.
//!   Accepted sockets get `TCP_NODELAY` and
//!   TCP keep-alive (a probe after 15 s idle, then every 15 s, 9 in all), as
//!   Go's listener sets them, so a peer that vanishes without closing is
//!   noticed on a connection the server writes nothing to.
//! * **Header limits.** net/http's: the request line and headers may take up to
//!   1 MiB + 4 KiB (`DefaultMaxHeaderBytes` plus its slack); hyper also needs a
//!   header count limit (see `MAX_HEADERS`). A connection whose request head
//!   took more than [`LARGE_HEAD_BYTES`] to read is closed after its response,
//!   so that hyper's read buffer, which keeps the size the head needed, does
//!   not stay that large on an idle keep-alive connection. Reads that may
//!   hold a head take at most a quarter of that, so the count stays close to
//!   the head's own size.
//! * **Routing.** Exact paths, plus `prefix/*` patterns (chi's wildcard). The route
//!   table is copy-on-write behind an `ArcSwap`: registering takes a lock,
//!   dispatching a request is a lock-free load. Unknown paths get Go's
//!   `404 page not found`.
//! * **Limits.** `max_conn` bounds concurrently open connections (upstream
//!   `netutil.LimitListener`): accepting waits for a free slot, and the slot is
//!   held by the socket itself, so an upgraded WebSocket keeps its slot until it
//!   closes, as in Go.
//! * **TLS.** rustls with the `ring` provider, TLS 1.2 at least (upstream
//!   `tls.Config{MinVersion: tls.VersionTLS12}`), handshakes bounded by 5s.
//! * **Shutdown.** [`HttpServer::shutdown`] stops accepting and asks idle and
//!   in-flight HTTP connections to close gracefully; [`HttpServer::shutdown_graceful`]
//!   also waits for the listener to close (the accept loop prefers the
//!   cancellation to a connection waiting in the backlog) and for them, with a
//!   deadline, counting a connection from its accept
//!   (so a TLS handshake in progress is waited for). Upgraded connections are not tracked
//!   (as Go's hijacked connections are not): the node closes its sessions.
//!   [`HttpServer::shutdown_token`] is upstream `ShutdownCtx`, for long-running
//!   responses (SSE, long polling). [`HttpServer::stop_accepting`] does the
//!   first part alone: the listener closes and idle connections close, while
//!   long-running responses go on until the shutdown token is cancelled.

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;

use arc_swap::ArcSwap;
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use cabby_core::logger::{Attr, Level, LogValue};

use super::SslConfig;
use crate::tcp_keepalive::{GO_KEEPALIVE, go_keepalive, socket2};

/// Upstream `ReadHeaderTimeout`; also bounds TLS handshakes and, through
/// [`BODY_READ_TIMEOUT`], reading a request body.
pub(crate) const READ_HEADER_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a handler's read of a request body may take, from when the read
/// starts: as long as the server gives a request head (D-097, D-119).
pub const BODY_READ_TIMEOUT: Duration = READ_HEADER_TIMEOUT;

/// Go's text for a read past its deadline (`os.ErrDeadlineExceeded`).
const DEADLINE_EXCEEDED: &str = "i/o timeout";

/// net/http reads at most `DefaultMaxHeaderBytes` (1 MiB) plus 4096 bytes of
/// slack for a request line and its headers.
const MAX_HEADER_BYTES: usize = (1 << 20) + 4096;

/// hyper also limits the number of header fields (net/http does not); this
/// many fit in the byte limit only when they are a few bytes each.
const MAX_HEADERS: usize = 1024;

/// A request whose head took more than this many bytes to read is answered
/// with `Connection: close`, and the connection is closed after the response
/// (D-150). hyper's read buffer grows to hold the head it reads and
/// keeps that capacity for the life of the connection, and a keep-alive
/// connection may stay open indefinitely: closing after a large head keeps an
/// idle connection's buffer to about twice this size instead of
/// [`MAX_HEADER_BYTES`]. 64 KiB is above what common proxies forward (nginx
/// 32 KiB by default, AWS load balancers 64 KiB) and several times what
/// browsers send, so clients rarely see the close.
pub(crate) const LARGE_HEAD_BYTES: usize = 64 * 1024;

/// TCP keep-alive on accepted sockets: Go's listener turns it on for every
/// accepted connection, with its default timings, so a peer that vanishes
/// without closing is noticed where the server writes nothing for a long
/// time (an idle keep-alive connection, a Pusher session).
const ACCEPTED_KEEPALIVE: socket2::TcpKeepalive = go_keepalive(GO_KEEPALIVE, GO_KEEPALIVE);

/// A boxed error carried by response bodies.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
/// A response body: a full buffer or a stream (SSE).
pub type Body = BoxBody<Bytes, BoxError>;
/// An incoming request.
pub type Request = http::Request<Incoming>;
/// A response to an incoming request.
pub type Response = http::Response<Body>;
/// What a [`Handler`] returns.
pub type ResponseFuture = Pin<Box<dyn Future<Output = Response> + Send>>;

/// An HTTP endpoint mounted on a server (upstream `http.Handler`). Closures
/// `Fn(Request) -> impl Future<Output = Response>` are handlers.
pub trait Handler: Send + Sync + 'static {
    fn call(&self, req: Request) -> ResponseFuture;
}

impl<F, Fut> Handler for F
where
    F: Fn(Request) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    fn call(&self, req: Request) -> ResponseFuture {
        Box::pin(self(req))
    }
}

/// Writes are watched for a write stall while the
/// connection serves a stream response ([`WriteStall`]): a write the socket
/// takes none of starts the stall timer, a write it takes some of stops it,
/// and when it passes, the write fails, which ends the connection. The timer
/// exists only while a write waits (boxed: most connections never have one),
/// so a connection with nothing to write holds none, and writes the socket
/// takes read no clock.
pub(crate) struct WatchedSocket<I> {
    io: I,
    /// `None` once the connection is upgraded: its writes are not watched.
    state: Option<Arc<ConnState>>,
    /// The timer of the write that waits, if one does.
    stall: Option<Box<Stall>>,
    /// While the send buffer is capped for a live stream: its size before,
    /// given back for the next request.
    uncapped: Option<usize>,
}

impl<I> WatchedSocket<I> {
    fn new(io: I, state: Arc<ConnState>) -> Self {
        Self { io, state: Some(state), stall: None, uncapped: None }
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for WatchedSocket<I> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

/// How many write timeouts the socket of a finished stream response may take
/// nothing while data waits before the connection ends: its stall limit (see
/// [`WriteStall`]). A client that reads keeps its receive window closed
/// until it has freed a step of its receive buffer, so the slowest reader
/// kept while data waits is about one step per stall limit. With the
/// default buffers, steps are up to about 240 KB on Linux and about
/// 500 KiB on macOS: with three write timeouts (15 s), Linux clients reading
/// 12 KiB/s and macOS clients reading 32 KiB/s were kept, Linux clients
/// reading 8 KiB/s and macOS clients reading 24 KiB/s were not.
pub(crate) const STALL_WRITE_TIMEOUTS: u32 = 3;

/// The send buffer of a socket that serves a live stream response
/// (`SO_SNDBUF`): with it, a client that stops reading leaves at most this
/// much in the socket, plus what its own receive buffer holds, before a
/// write waits.
pub(crate) const STREAM_SEND_BUFFER: usize = 64 * 1024;

/// A socket whose send buffer can be capped (one that reports none takes no
/// cap). Sizes are the ones the system reports.
pub(crate) trait SendBuffer {
    /// The send buffer's size, if the socket reports one.
    fn send_buffer(&self) -> Option<usize> {
        None
    }

    /// Sets the send buffer to `bytes` (a socket that refuses keeps its own).
    fn set_send_buffer(&self, _bytes: usize) {}
}

impl SendBuffer for tokio::net::TcpStream {
    fn send_buffer(&self) -> Option<usize> {
        socket2::SockRef::from(self).send_buffer_size().ok()
    }

    fn set_send_buffer(&self, bytes: usize) {
        // Linux doubles the size set (the rest is its bookkeeping) and
        // reports the doubled size; other systems take it as set.
        let request = if cfg!(target_os = "linux") { bytes / 2 } else { bytes };
        let _ = socket2::SockRef::from(self).set_send_buffer_size(request);
    }
}

/// The stall timer of a waiting write that has a time to fail.
struct Stall {
    /// Since when the write waits.
    since: tokio::time::Instant,
    /// Since when it waits with the response winding down: when the write
    /// saw the wind-down, or started to wait, whichever came later.
    winding_down_since: Option<tokio::time::Instant>,
    deadline: Pin<Box<tokio::time::Sleep>>,
}

impl Stall {
    fn new() -> Box<Self> {
        let since = tokio::time::Instant::now();
        Box::new(Self { since, winding_down_since: None, deadline: Box::pin(tokio::time::sleep_until(since)) })
    }

    /// Whether the write has waited out its time: `limit` from when it
    /// started to wait or, once the response winds down, `wind_down` from
    /// then, whichever comes first. Until then the task is woken when it has;
    /// with neither, the write never has.
    fn passed(&mut self, limit: Option<Duration>, wind_down: Option<Duration>, cx: &mut Context<'_>) -> bool {
        // A limit too far to reach as an instant is none.
        let limit = limit.and_then(|limit| self.since.checked_add(limit));
        let wind_down =
            wind_down.map(|left| *self.winding_down_since.get_or_insert_with(tokio::time::Instant::now) + left);
        let Some(deadline) = limit.into_iter().chain(wind_down).min() else { return false };
        if self.deadline.deadline() != deadline {
            self.deadline.as_mut().reset(deadline);
        }
        self.deadline.as_mut().poll(cx).is_ready()
    }
}

/// The error of a write that waited out its time with the socket taking
/// nothing.
fn write_stall_error() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "write timeout")
}

impl<I: AsyncWrite + SendBuffer + Unpin> WatchedSocket<I> {
    /// `write` on the socket, watched for a write stall (see
    /// [`WatchedSocket`]).
    fn write_watched(
        &mut self,
        cx: &mut Context<'_>,
        write: impl FnOnce(Pin<&mut I>, &mut Context<'_>) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        let Some(state) = &self.state else { return write(Pin::new(&mut self.io), cx) };
        // The cap is set whatever the size (a smaller buffer would grow on
        // Linux, where setting one ends its automatic sizing); the size is
        // given back only if it was larger.
        if state.watch().caps_send_buffer() {
            if self.uncapped.is_none()
                && let Some(bytes) = self.io.send_buffer()
            {
                self.io.set_send_buffer(STREAM_SEND_BUFFER);
                self.uncapped = Some(bytes);
            }
        } else if let Some(bytes) = self.uncapped.take()
            && bytes > STREAM_SEND_BUFFER
        {
            self.io.set_send_buffer(bytes);
        }
        let written = write(Pin::new(&mut self.io), cx);
        match &written {
            Poll::Ready(Ok(n)) if *n > 0 => self.stall = None,
            Poll::Pending if state.watch().write_timeout().is_some() => {
                // Registered before the watch is read again, so that a change
                // made meanwhile (a wind-down) wakes the task.
                state.stall_waker.register(cx.waker());
                let (limit, wind_down) = state.stall_times();
                if limit.is_none() && wind_down.is_none() {
                    // Nothing ends this wait: no timer.
                    self.stall = None;
                } else if self.stall.get_or_insert_with(Stall::new).passed(limit, wind_down, cx) {
                    self.stall = None;
                    state.write_stalled.store(true, Ordering::Release);
                    return Poll::Ready(Err(write_stall_error()));
                }
            }
            Poll::Pending => self.stall = None,
            Poll::Ready(_) => {}
        }
        written
    }
}

impl<I: AsyncWrite + SendBuffer + Unpin> AsyncWrite for WatchedSocket<I> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        self.get_mut().write_watched(cx, |io, cx| io.poll_write(cx, buf))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().write_watched(cx, |io, cx| io.poll_write_vectored(cx, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// The write stall watch of the request a connection serves, in one word, so
/// that a change made for one request never applies to the next: the
/// request's generation (the high 32 bits), the write timeout in milliseconds
/// (0: not watched), whether the response winds down, whether it is a live
/// stream and whether its session has no pending limit, and whether its
/// socket's send buffer is capped, which a live stream that finishes keeps
/// (see [`WriteStall`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Watch(u64);

impl Watch {
    const LIVE_STREAM: u64 = 1;
    const NO_PENDING_LIMIT: u64 = 1 << 1;
    const CAP_SEND_BUFFER: u64 = 1 << 2;
    const WINDING_DOWN: u64 = 1 << 3;
    const TIMEOUT_SHIFT: u32 = 4;
    const TIMEOUT_MAX_MILLIS: u64 = (1 << 28) - 1;
    const GENERATION_SHIFT: u32 = 32;

    fn generation(self) -> u64 {
        self.0 >> Self::GENERATION_SHIFT
    }

    /// The watch of the next request: not watched.
    fn next_request(self) -> Self {
        Self((self.generation() + 1) << Self::GENERATION_SHIFT)
    }

    fn write_timeout(self) -> Option<Duration> {
        match (self.0 >> Self::TIMEOUT_SHIFT) & Self::TIMEOUT_MAX_MILLIS {
            0 => None,
            millis => Some(Duration::from_millis(millis)),
        }
    }

    fn with_write_timeout(self, timeout: Duration) -> Self {
        let millis = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX).clamp(1, Self::TIMEOUT_MAX_MILLIS);
        Self(self.0 & !(Self::TIMEOUT_MAX_MILLIS << Self::TIMEOUT_SHIFT) | millis << Self::TIMEOUT_SHIFT)
    }

    fn winding_down(self) -> bool {
        self.0 & Self::WINDING_DOWN != 0
    }

    fn live_stream(self) -> bool {
        self.0 & Self::LIVE_STREAM != 0
    }

    fn no_pending_limit(self) -> bool {
        self.0 & Self::NO_PENDING_LIMIT != 0
    }

    fn caps_send_buffer(self) -> bool {
        self.0 & Self::CAP_SEND_BUFFER != 0
    }

    fn with(self, flag: u64) -> Self {
        Self(self.0 | flag)
    }

    fn without(self, flag: u64) -> Self {
        Self(self.0 & !flag)
    }
}

/// The write stall watch of a request's connection (see [`write_stall`]). A
/// write stall is data waiting while the socket takes none of it. Changes
/// made through it apply only while the connection serves its request.
#[derive(Clone)]
pub(crate) struct WriteStall {
    state: Arc<ConnState>,
    generation: u64,
}

impl WriteStall {
    /// Applies `change` to the watch, unless the connection serves another
    /// request by now, and wakes a waiting write for it.
    fn update(&self, change: impl Fn(Watch) -> Watch) {
        let changed = self.state.watch.try_update(Ordering::AcqRel, Ordering::Acquire, |word| {
            let watch = Watch(word);
            (watch.generation() == self.generation).then(|| change(watch).0)
        });
        if changed.is_ok() {
            self.state.stall_waker.wake();
        }
    }

    /// The response is a stream response: a write that waits the stall limit
    /// ([`STALL_WRITE_TIMEOUTS`] times `write_timeout`, unless it is a live
    /// stream) with the socket taking nothing fails, which ends the
    /// connection.
    pub(crate) fn start(&self, write_timeout: Duration) {
        self.update(|watch| watch.with_write_timeout(write_timeout));
    }

    /// The response winds down (its session closes, or the server shuts
    /// down): what is left of it has one write timeout from now (or from when
    /// a write starts to wait, if later), and no more than the stall limit,
    /// live streams included.
    pub(crate) fn wind_down(&self) {
        self.update(|watch| watch.with(Watch::WINDING_DOWN));
    }

    /// The response is a long-lived live stream. Its stall limit is the
    /// server's `stream_stall_timeout`. Without one, it has none when its
    /// session has a pending limit (`pending_limit`): a client that reads
    /// slowly is not cut for the time it takes, and one that stops reading
    /// is left to that limit. A session without a pending limit would keep
    /// what waits without bound, so its stream keeps the stall limit of a
    /// finished response.
    pub(crate) fn live_stream(&self, pending_limit: bool) {
        let flags = if pending_limit { Watch::LIVE_STREAM } else { Watch::LIVE_STREAM | Watch::NO_PENDING_LIMIT };
        self.update(|watch| watch.with(flags));
    }

    /// The socket's send buffer is [`STREAM_SEND_BUFFER`] from the next write
    /// until the request ends, so the session of a live stream sees a client
    /// that stops reading after a bounded number of bytes (and the stream
    /// sends at most that much per round trip). The next request gets the
    /// size back if it was larger; on Linux, setting the send buffer ends its
    /// automatic sizing, so it keeps the size it had when capped.
    pub(crate) fn cap_send_buffer(&self) {
        self.update(|watch| watch.with(Watch::CAP_SEND_BUFFER));
    }

    /// The handler finished the response (an SSE stream that ends): what is
    /// left of it has the stall limit of a finished response, live stream or
    /// not. A capped send buffer stays so, even if the handler finishes
    /// before the next write, so what a client does not take waits in the
    /// response's queue, where the stall limit sees it.
    pub(crate) fn finished(&self) {
        self.update(|watch| watch.without(Watch::LIVE_STREAM));
    }

    /// Whether the connection failed with a write stall.
    pub(crate) fn stalled(&self) -> bool {
        self.state.write_stalled.load(Ordering::Acquire)
    }
}

/// The write stall watch of the connection of `req`, if the request came from
/// an [`HttpServer`].
pub(crate) fn write_stall<B>(req: &http::Request<B>) -> Option<WriteStall> {
    req.extensions().get::<ConnControl>().map(|c| WriteStall { state: c.state.clone(), generation: c.generation })
}

/// The connection a request arrived on, available as a request extension
/// (see [`conn_info`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ConnInfo {
    pub remote_addr: Option<SocketAddr>,
    pub tls: bool,
}

/// The connection a request arrived on (default for requests built elsewhere).
pub fn conn_info<B>(req: &http::Request<B>) -> ConnInfo {
    req.extensions().get::<ConnInfo>().copied().unwrap_or_default()
}

/// A body with the given bytes.
pub fn full(body: impl Into<Bytes>) -> Body {
    Full::new(body.into()).map_err(|never| match never {}).boxed()
}

/// An empty body.
pub fn empty() -> Body {
    Empty::new().map_err(|never| match never {}).boxed()
}

/// A response with a status and no body.
pub fn status_response(status: u16) -> Response {
    let mut resp = http::Response::new(empty());
    *resp.status_mut() = http::StatusCode::from_u16(status).unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    resp
}

/// Go `http.Error(w, message, status)`: a plain-text body with a newline.
pub fn error_response(status: u16, message: &str) -> Response {
    let mut resp = http::Response::new(full(format!("{message}\n")));
    *resp.status_mut() = http::StatusCode::from_u16(status).unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    let headers = resp.headers_mut();
    headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("text/plain; charset=utf-8"));
    headers.insert("x-content-type-options", http::HeaderValue::from_static("nosniff"));
    resp
}

/// Go `http.NotFound`.
pub fn not_found() -> Response {
    error_response(404, "404 page not found")
}

/// A request body could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BodyError {
    /// The body exceeds the limit (Go `http.MaxBytesError`).
    #[error("http: request body too large")]
    TooLarge(u64),
    #[error("{0}")]
    Read(String),
}

/// Reads a whole request body, at most `limit` bytes (Go `http.MaxBytesReader` + `io.ReadAll`).
pub async fn read_body(body: Incoming, limit: Option<u64>) -> Result<Bytes, BodyError> {
    collect_body(body, limit).await
}

/// [`read_body`] for any body.
async fn collect_body<B>(body: B, limit: Option<u64>) -> Result<Bytes, BodyError>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: std::fmt::Display,
{
    buffer_body(body, limit).await.map(BodyBuffer::into_bytes)
}

/// Reads `body` into a [`BodyBuffer`], at most `limit` bytes.
async fn buffer_body<B>(body: B, limit: Option<u64>) -> Result<BodyBuffer, BodyError>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: std::fmt::Display,
{
    let max = limit.map_or(usize::MAX, |limit| usize::try_from(limit).unwrap_or(usize::MAX));
    let declared = hyper::body::Body::size_hint(&body).upper();
    let expected = declared.map_or(max, |len| usize::try_from(len).unwrap_or(usize::MAX).min(max));
    let mut buffer = BodyBuffer::default();
    let mut body = std::pin::pin!(body);
    while let Some(frame) = body.frame().await {
        let Ok(data) = frame.map_err(|e| BodyError::Read(e.to_string()))?.into_data() else {
            continue;
        };
        if let Some(limit) = limit
            && data.len() > max - buffer.len()
        {
            return Err(BodyError::TooLarge(limit));
        }
        buffer.push(data, expected);
    }
    Ok(buffer)
}

/// A request body as read so far: its first frame as it came, then, from
/// the second, all of it copied into one buffer, so each frame is freed
/// once copied and the body is never held twice.
#[derive(Default)]
struct BodyBuffer {
    first: Bytes,
    rest: Vec<u8>,
}

impl BodyBuffer {
    fn len(&self) -> usize {
        self.first.len() + self.rest.len()
    }

    /// Adds `data`. The buffer grows to twice what has arrived, or to the
    /// `expected` length when that is less: a body that arrives in full ends
    /// in one buffer of its size, and one that stops early holds no more than
    /// twice what it sent.
    fn push(&mut self, data: Bytes, expected: usize) {
        if data.is_empty() {
            return;
        }
        if self.len() == 0 {
            self.first = data;
            return;
        }
        let needed = self.len() + data.len();
        if self.rest.capacity() < needed {
            let target = needed.max(expected.min(needed.saturating_mul(2)));
            self.rest.reserve_exact(target - self.rest.len());
        }
        if self.rest.is_empty() {
            self.rest.extend_from_slice(&std::mem::take(&mut self.first));
        }
        self.rest.extend_from_slice(&data);
    }

    fn into_bytes(self) -> Bytes {
        if self.rest.is_empty() { self.first } else { self.rest.into() }
    }
}

/// [`read_body`] within `timeout`: a body that has not arrived when it passes
/// fails as a read past its deadline fails in Go,
/// `BodyError::Read("i/o timeout")` (D-097, D-119).
pub async fn read_body_within(body: Incoming, limit: Option<u64>, timeout: Duration) -> Result<Bytes, BodyError> {
    tokio::time::timeout(timeout, read_body(body, limit))
        .await
        .unwrap_or_else(|_| Err(BodyError::Read(DEADLINE_EXCEEDED.to_owned())))
}

/// A server failure (bind, TLS configuration).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ServerError(pub String);

// --- Runtime -----------------------------------------------------------------

/// The Tokio runtime servers run on: the current one, or a shared background
/// runtime when called outside of any (e.g. from a synchronous `start`).
pub fn runtime_handle() -> tokio::runtime::Handle {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        return handle;
    }
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("cabby-http")
                .enable_all()
                .build()
                .expect("a Tokio runtime for HTTP servers")
        })
        .handle()
        .clone()
}

fn log(level: Level, msg: &str, attrs: &[Attr]) {
    let mut all = Vec::with_capacity(attrs.len() + 1);
    all.push(Attr::new("context", LogValue::String("http".into())));
    all.extend_from_slice(attrs);
    crate::metrics::log(level, msg, &all);
}

// --- Registry ----------------------------------------------------------------

/// Settings of servers created by [`for_port`] (upstream package variables
/// `server.Host`, `server.SSL` and `server.MaxConn`, set by the CLI), plus
/// the idle timeout of keep-alive connections and the stall limit of live
/// streams.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerDefaults {
    pub host: String,
    pub ssl: Option<SslConfig>,
    /// 0: unlimited.
    pub max_conn: usize,
    /// How long a keep-alive connection may wait for its next request;
    /// `None`: no limit.
    pub idle_timeout: Option<Duration>,
    /// How long the socket of a live stream may take nothing while data
    /// waits; `None` (the default): no limit.
    pub stream_stall_timeout: Option<Duration>,
}

impl Default for ServerDefaults {
    fn default() -> Self {
        Self::from(&super::Config::new())
    }
}

impl From<&super::Config> for ServerDefaults {
    fn from(c: &super::Config) -> Self {
        Self {
            host: c.host.clone(),
            ssl: c.ssl.available().then(|| c.ssl.clone()),
            max_conn: usize::try_from(c.max_conn).unwrap_or(0),
            idle_timeout: seconds(c.idle_timeout),
            stream_stall_timeout: seconds(c.stream_stall_timeout),
        }
    }
}

/// A setting in seconds; 0 or less: none.
fn seconds(value: i64) -> Option<Duration> {
    u64::try_from(value).ok().filter(|&s| s > 0).map(Duration::from_secs)
}

impl ServerDefaults {
    /// A server for `host` and `port` with these settings (not started).
    pub fn new_server(&self, host: &str, port: &str) -> Result<Arc<HttpServer>, ServerError> {
        let server = HttpServer::new(host, port, self.ssl.as_ref(), self.max_conn)?;
        if let Some(timeout) = self.idle_timeout {
            server.set_idle_timeout(timeout);
        }
        if let Some(timeout) = self.stream_stall_timeout {
            server.set_stream_stall_timeout(timeout);
        }
        Ok(server)
    }
}

fn defaults() -> &'static RwLock<ServerDefaults> {
    static DEFAULTS: OnceLock<RwLock<ServerDefaults>> = OnceLock::new();
    DEFAULTS.get_or_init(|| RwLock::new(ServerDefaults::default()))
}

fn registry() -> &'static Mutex<HashMap<String, Arc<HttpServer>>> {
    static SERVERS: OnceLock<Mutex<HashMap<String, Arc<HttpServer>>>> = OnceLock::new();
    SERVERS.get_or_init(Mutex::default)
}

/// Sets the settings of servers created later by [`for_port`].
pub fn set_defaults(value: ServerDefaults) {
    *defaults().write().unwrap_or_else(|e| e.into_inner()) = value;
}

/// The current [`for_port`] settings.
pub fn current_defaults() -> ServerDefaults {
    defaults().read().unwrap_or_else(|e| e.into_inner()).clone()
}

/// The server for `port`, created on first use with the current defaults
/// (upstream `ForPort`).
pub fn for_port(port: &str) -> Result<Arc<HttpServer>, ServerError> {
    for_host_port("", port).map(|(server, _)| server)
}

/// [`for_port`] listening on `host` (empty: the defaults' host) when it
/// creates the server; a server already created for `port` keeps its host.
/// Also returns whether this call created the server.
pub fn for_host_port(host: &str, port: &str) -> Result<(Arc<HttpServer>, bool), ServerError> {
    let mut servers = registry().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(server) = servers.get(port) {
        return Ok((Arc::clone(server), false));
    }
    let d = current_defaults();
    let server = d.new_server(if host.is_empty() { &d.host } else { host }, port)?;
    servers.insert(port.to_owned(), Arc::clone(&server));
    Ok((server, true))
}

// --- Server ------------------------------------------------------------------

struct Route {
    /// The exact path, or the prefix of a `prefix/*` pattern.
    path: String,
    prefix: bool,
    handler: Arc<dyn Handler>,
}

#[derive(Default)]
struct State {
    started: bool,
    stopped: bool,
    local_addr: Option<SocketAddr>,
    /// How long a keep-alive connection may wait for its next request; `None`
    /// (the default, as upstream) keeps it open.
    idle_timeout: Option<Duration>,
    /// The stall limit of live streams; `None` (the default): no limit.
    stream_stall_timeout: Option<Duration>,
}

/// Open HTTP connections (not upgraded ones), counted from their accept, for
/// graceful shutdown.
#[derive(Default)]
struct Active {
    count: AtomicUsize,
    idle: Notify,
}

struct ActiveGuard(Arc<Active>);

impl ActiveGuard {
    fn new(active: &Arc<Active>) -> Self {
        active.count.fetch_add(1, Ordering::AcqRel);
        ActiveGuard(Arc::clone(active))
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        if self.0.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

/// What connection tasks share.
struct Inner {
    routes: ArcSwap<Vec<Route>>,
    shutdown: CancellationToken,
    /// Cancelled when the server stops accepting connections: with
    /// `shutdown` (its parent), or before it ([`HttpServer::stop_accepting`]).
    accepting: CancellationToken,
    /// Cancelled once the accept loop of a started server has ended and its
    /// listener is closed.
    listener_closed: CancellationToken,
    active: Arc<Active>,
    /// The [`AcceptHold`]s alive: a started server accepts once there are none.
    holds: watch::Sender<usize>,
}

impl Inner {
    fn dispatch(&self, req: Request) -> ResponseFuture {
        let routes = self.routes.load();
        let path = req.uri().path();
        let handler = routes.iter().find(|r| !r.prefix && r.path == path).or_else(|| {
            routes.iter().filter(|r| r.prefix && path.starts_with(r.path.as_str())).max_by_key(|r| r.path.len())
        });
        match handler {
            Some(route) => route.handler.call(req),
            None => Box::pin(std::future::ready(not_found())),
        }
    }
}

/// Keeps a server from accepting connections while it lives
/// ([`HttpServer::hold`]).
#[must_use = "the server accepts once the hold is dropped"]
pub struct AcceptHold(Arc<Inner>);

impl Drop for AcceptHold {
    fn drop(&mut self) {
        self.0.holds.send_modify(|n| *n -= 1);
    }
}

/// An HTTP server bound to one address (upstream `server.HTTPServer`).
pub struct HttpServer {
    host: String,
    port: String,
    addr: String,
    tls: Option<TlsAcceptor>,
    max_conn: usize,
    inner: Arc<Inner>,
    state: Mutex<State>,
}

impl std::fmt::Debug for HttpServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpServer").field("addr", &self.addr).field("secured", &self.tls.is_some()).finish()
    }
}

/// Go `net.JoinHostPort`, for a host as [`bind`] reads it: one given in
/// brackets is written in one pair.
fn join_host_port(host: &str, port: &str) -> String {
    let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
    if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
}

/// The address a server on `host` and `port` announces: `http://host:port`,
/// or `https://` with TLS.
pub(crate) fn address(secured: bool, host: &str, port: &str) -> String {
    let scheme = if secured { "https://" } else { "http://" };
    format!("{scheme}{}", join_host_port(host, port))
}

impl HttpServer {
    /// Upstream `NewServer(host, port, ssl, maxConn)`: TLS when `ssl` has both a
    /// certificate and a key.
    pub fn new(host: &str, port: &str, ssl: Option<&SslConfig>, max_conn: usize) -> Result<Arc<Self>, ServerError> {
        let tls = match ssl {
            Some(ssl) if ssl.available() => Some(load_tls(ssl)?),
            _ => None,
        };
        Ok(Arc::new(HttpServer {
            host: host.to_owned(),
            port: port.to_owned(),
            addr: join_host_port(host, port),
            tls,
            max_conn,
            inner: Arc::new({
                let shutdown = CancellationToken::new();
                Inner {
                    routes: ArcSwap::from_pointee(Vec::new()),
                    accepting: shutdown.child_token(),
                    listener_closed: CancellationToken::new(),
                    shutdown,
                    active: Arc::default(),
                    holds: watch::Sender::new(0),
                }
            }),
            state: Mutex::default(),
        }))
    }

    /// Mounts `handler` at `path`: an exact path, or `prefix/*` for everything
    /// under `prefix/` (upstream `SetupHandler`). Registering a path again
    /// replaces its handler. A stopped server ignores new handlers.
    pub fn setup_handler(&self, path: &str, handler: impl Handler) {
        self.setup_handler_arc(path, Arc::new(handler));
    }

    /// [`HttpServer::setup_handler`] with a shared handler.
    pub fn setup_handler_arc(&self, path: &str, handler: Arc<dyn Handler>) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped {
            return;
        }
        let (path, prefix) = match path.strip_suffix('*') {
            Some(prefix) => (prefix.to_owned(), true),
            None => (path.to_owned(), false),
        };
        let mut routes: Vec<Route> = self
            .inner
            .routes
            .load()
            .iter()
            .filter(|r| r.path != path || r.prefix != prefix)
            .map(|r| Route { path: r.path.clone(), prefix: r.prefix, handler: Arc::clone(&r.handler) })
            .collect();
        routes.push(Route { path, prefix, handler });
        self.inner.routes.store(Arc::new(routes));
    }

    /// Keeps the server from accepting connections until the returned hold
    /// (and every other one) is dropped. Started meanwhile, it listens, so
    /// binding fails as it would otherwise, and connections wait in the
    /// backlog: the endpoints that share its port mount their routes before
    /// it answers a request. A hold taken once the server accepts changes
    /// nothing.
    pub fn hold(&self) -> AcceptHold {
        self.inner.holds.send_modify(|n| *n += 1);
        AcceptHold(Arc::clone(&self.inner))
    }

    /// Closes keep-alive connections that wait longer than `timeout` for their
    /// next request (Go `http.Server.IdleTimeout`). Takes effect for servers
    /// started afterwards.
    pub fn set_idle_timeout(&self, timeout: Duration) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).idle_timeout = Some(timeout);
    }

    /// Ends a live stream (SSE, Durable Streams) whose socket takes nothing
    /// for `timeout` while data waits (see [`WriteStall::live_stream`]).
    /// Takes effect for servers started afterwards.
    pub fn set_stream_stall_timeout(&self, timeout: Duration) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).stream_stall_timeout = Some(timeout);
    }

    /// Binds the listener and serves in the background (upstream `Start`, which
    /// blocks instead). Returns once listening; a second call is a no-op.
    pub fn start(&self) -> Result<(), ServerError> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.started || state.stopped {
            return Ok(());
        }
        let listener =
            bind(&self.host, &self.port).map_err(|e| ServerError(format!("listen tcp {}: {e}", self.addr)))?;
        state.local_addr = listener.local_addr().ok();
        state.started = true;
        let (idle_timeout, stream_stall_timeout) = (state.idle_timeout, state.stream_stall_timeout);
        drop(state);

        let inner = Arc::clone(&self.inner);
        let tls = self.tls.clone();
        // A cap above what a semaphore counts (about 2^61) is no cap in practice.
        let limit = (self.max_conn > 0).then(|| Arc::new(Semaphore::new(self.max_conn.min(Semaphore::MAX_PERMITS))));
        let addr = self.addr.clone();
        // Dropped once `accept_loop` has returned, its listener with it.
        let closed = inner.listener_closed.clone().drop_guard();
        runtime_handle().spawn(async move {
            let _closed = closed;
            match TcpListener::from_std(listener) {
                Ok(listener) => accept_loop(listener, inner, tls, limit, idle_timeout, stream_stall_timeout).await,
                Err(e) => log(
                    Level::Error,
                    "HTTP server failed",
                    &[Attr::new("addr", LogValue::String(addr)), Attr::new("error", LogValue::String(e.to_string()))],
                ),
            }
        });
        Ok(())
    }

    /// Upstream `StartAndAnnounce`.
    pub fn start_and_announce(&self, name: &str) -> Result<(), ServerError> {
        let attrs =
            [Attr::new("name", LogValue::String(name.to_owned())), Attr::new("addr", LogValue::String(self.address()))];
        if self.running() {
            log(Level::Debug, "HTTP server has been already started", &attrs);
            return Ok(());
        }
        log(Level::Debug, "starting HTTP server", &attrs);
        self.start()
    }

    /// Whether the server has been started (upstream `Running`).
    pub fn running(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).started
    }

    /// Whether the server has been shut down (upstream `Stopped`).
    pub fn stopped(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).stopped
    }

    /// `scheme://host:port` as configured (upstream `Address`).
    pub fn address(&self) -> String {
        address(self.tls.is_some(), &self.host, &self.port)
    }

    /// Whether the server uses TLS.
    pub fn secured(&self) -> bool {
        self.tls.is_some()
    }

    /// The connection cap (0: unlimited).
    pub fn max_conn(&self) -> usize {
        self.max_conn
    }

    /// The HTTP connections open (tests).
    #[cfg(test)]
    pub(crate) fn open_connections(&self) -> usize {
        self.inner.active.count.load(Ordering::Acquire)
    }

    /// The idle timeout of keep-alive connections, if any.
    pub fn idle_timeout(&self) -> Option<Duration> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).idle_timeout
    }

    /// The stall limit of live streams, if any.
    pub fn stream_stall_timeout(&self) -> Option<Duration> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).stream_stall_timeout
    }

    /// The bound address once started (useful with port 0).
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).local_addr
    }

    /// Cancelled when the server shuts down (upstream `ShutdownCtx`): long-running
    /// handlers must finish their responses then.
    pub fn shutdown_token(&self) -> CancellationToken {
        self.inner.shutdown.clone()
    }

    /// Stops accepting connections and closes HTTP connections once their
    /// current request completes; long-running responses go on until
    /// [`HttpServer::shutdown`] (or until they end). Upgraded connections are
    /// not affected. The server is the port's ([`for_port`]): every handler
    /// mounted on it stops taking connections, such as `/metrics`, the HTTP
    /// broadcast endpoint and the API when they share the port.
    pub fn stop_accepting(&self) {
        self.inner.accepting.cancel();
    }

    /// Stops accepting connections and closes HTTP connections once their
    /// current request completes. Later calls are no-ops.
    pub fn shutdown(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped {
            return;
        }
        state.stopped = true;
        drop(state);
        {
            let mut servers = registry().lock().unwrap_or_else(|e| e.into_inner());
            if servers.get(&self.port).is_some_and(|entry| Arc::ptr_eq(&entry.inner, &self.inner)) {
                servers.remove(&self.port);
            }
        }
        self.inner.shutdown.cancel();
    }

    /// Release the handlers after the listener closes, even if the caller
    /// runs out of time or drops the graceful shutdown future.
    pub(crate) fn release_handlers(&self) {
        if !self.running() || self.inner.listener_closed.is_cancelled() {
            self.inner.routes.store(Arc::new(Vec::new()));
        } else {
            let inner = Arc::clone(&self.inner);
            runtime_handle().spawn(async move {
                inner.listener_closed.cancelled().await;
                inner.routes.store(Arc::new(Vec::new()));
            });
        }
    }

    /// [`HttpServer::shutdown`], then waits up to `timeout` for the listener
    /// of a started server to close (no connection is accepted once this
    /// returns) and for open HTTP connections to finish (upstream
    /// `Shutdown(ctx)`).
    pub async fn shutdown_graceful(&self, timeout: Duration) -> Result<(), ServerError> {
        struct ReleaseHandlers<'a>(&'a HttpServer);
        impl Drop for ReleaseHandlers<'_> {
            fn drop(&mut self) {
                self.0.release_handlers();
            }
        }

        self.shutdown();
        let _release = ReleaseHandlers(self);
        let deadline = tokio::time::Instant::now() + timeout;
        let deadline_exceeded = || ServerError("context deadline exceeded".to_owned());
        if self.running() && tokio::time::timeout_at(deadline, self.inner.listener_closed.cancelled()).await.is_err() {
            return Err(deadline_exceeded());
        }
        loop {
            // Created before the count is read: `notify_waiters` wakes every
            // `Notified` created before it, polled yet or not, so a last
            // connection that ends between the read and the wait wakes it.
            let idle = self.inner.active.idle.notified();
            if self.inner.active.count.load(Ordering::Acquire) == 0 {
                return Ok(());
            }
            if tokio::time::timeout_at(deadline, idle).await.is_err() {
                return Err(deadline_exceeded());
            }
        }
    }
}

/// Binds `host:port`: an empty host and `0.0.0.0` listen on all interfaces,
/// IPv6 and IPv4; a name listens on one of its addresses, IPv4 first.
fn bind(host: &str, port: &str) -> io::Result<std::net::TcpListener> {
    bind_with(host, port, listen, log)
}

/// [`bind`] with the function that opens a listening socket and the one that
/// logs, so tests can make the first fail as it does on a host without IPv6
/// and read what the second is given.
fn bind_with(
    host: &str,
    port: &str,
    listen: impl Fn(SocketAddr) -> io::Result<std::net::TcpListener>,
    log: impl Fn(Level, &str, &[Attr]),
) -> io::Result<std::net::TcpListener> {
    let port: u16 = port.parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid port"))?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if host.is_empty() || host.parse() == Ok(Ipv4Addr::UNSPECIFIED) {
        return listen_on_all_interfaces(port, listen, log);
    }
    let mut addrs: Vec<SocketAddr> = (host, port).to_socket_addrs()?.collect();
    addrs.sort_by_key(|a| a.is_ipv6());
    // The first address that binds, as `std::net::TcpListener::bind` tries them.
    let mut failed = io::Error::new(io::ErrorKind::InvalidInput, "could not resolve to any addresses");
    for addr in addrs {
        match listen(addr) {
            Ok(listener) => return Ok(listener),
            Err(e) => failed = e,
        }
    }
    Err(failed)
}

/// The IPv6 wildcard address with IPv4 connections too (one socket; IPv4
/// clients arrive as IPv4-mapped addresses, which the accept loop reports as
/// IPv4). On a host without IPv6, or whose IPv6 sockets cannot take IPv4
/// connections, the IPv4 wildcard address, with an info line giving the
/// address it listens on once it does (D-197); any other failure (such as the
/// port being in use, see [`hold_ipv4_side`]) is returned. Port 0 tries again
/// with another port when the one the system picked is in use for IPv6.
fn listen_on_all_interfaces(
    port: u16,
    listen: impl Fn(SocketAddr) -> io::Result<std::net::TcpListener>,
    log: impl Fn(Level, &str, &[Attr]),
) -> io::Result<std::net::TcpListener> {
    const PORT_0_TRIES: usize = 16;
    let tries = if port == 0 { PORT_0_TRIES } else { 1 };
    let mut attempt = 1;
    loop {
        match listen_on_all_interfaces_once(port, &listen, &log) {
            Err(e) if e.kind() == io::ErrorKind::AddrInUse && attempt < tries => attempt += 1,
            result => return result,
        }
    }
}

/// One try of [`listen_on_all_interfaces`].
fn listen_on_all_interfaces_once(
    port: u16,
    listen: impl Fn(SocketAddr) -> io::Result<std::net::TcpListener>,
    log: impl Fn(Level, &str, &[Attr]),
) -> io::Result<std::net::TcpListener> {
    let mut ipv4_side = hold_ipv4_side(port, bound_socket)?;
    let port = ipv4_side.port;
    let reason = match listen(SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port)) {
        Ok(listener) => match socket2::SockRef::from(&listener).only_v6()? {
            false => return Ok(listener),
            true => "IPv6 sockets take no IPv4 connections".to_owned(),
        },
        Err(e) if ipv6_unavailable(&e) => e.to_string(),
        Err(e) => return Err(e),
    };
    // The IPv4 wildcard address is bound below; the loopback address stays
    // held until it listens.
    drop(ipv4_side.any.take());
    let listener = listen(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port))?;
    drop(ipv4_side.loopback);
    log(
        Level::Info,
        "IPv6 is not available, listening on IPv4 only",
        &[
            Attr::new("addr", LogValue::String(listener.local_addr()?.to_string())),
            Attr::new("error", LogValue::String(reason)),
        ],
    );
    Ok(listener)
}

/// Bound sockets, not listening, on the IPv4 wildcard and loopback addresses
/// of a port, held while the IPv6 wildcard address binds the same port.
struct Ipv4Side {
    /// The port, the one the system picked for port 0.
    port: u16,
    any: Option<socket2::Socket>,
    loopback: Option<socket2::Socket>,
}

/// Holds the IPv4 side of `port` (see [`Ipv4Side`]) with sockets from
/// `bind`, or fails with `AddrInUse` when another socket listens there; an
/// address that fails to bind otherwise is not held (macOS lets a user other
/// than root bind a port below 1024 on the wildcard addresses only). On
/// macOS an IPv6 socket that takes IPv4 connections binds even while another
/// socket listens on `0.0.0.0` or `127.0.0.1` with the port, and IPv4
/// clients then reach that one; Linux refuses such a bind, and these sockets
/// bind there as the IPv6 one would. `SO_REUSEADDR` lets them bind a port with connections in
/// `TIME_WAIT`, as listeners do, and a bound socket does not keep the IPv6
/// one from binding. Off on Windows, where listeners do not set
/// `SO_REUSEADDR` and a held socket would keep the IPv6 one from binding.
fn hold_ipv4_side(port: u16, bind: impl Fn(SocketAddr) -> io::Result<socket2::Socket>) -> io::Result<Ipv4Side> {
    if cfg!(windows) {
        return Ok(Ipv4Side { port, any: None, loopback: None });
    }
    let hold = |ip: Ipv4Addr, port: u16| match bind(SocketAddr::new(IpAddr::V4(ip), port)) {
        Ok(socket) => Ok(Some(socket)),
        Err(e) if e.kind() == io::ErrorKind::AddrInUse => Err(e),
        Err(_) => Ok(None),
    };
    // Port 0 takes its port from the IPv4 wildcard address, which the system
    // never gives a port an IPv4 socket holds.
    let any = hold(Ipv4Addr::UNSPECIFIED, port)?;
    let port = any.as_ref().and_then(|s| s.local_addr().ok()?.as_socket()).map_or(port, |addr| addr.port());
    // Without a port, nothing to hold on the loopback address.
    let loopback = if port == 0 { None } else { hold(Ipv4Addr::LOCALHOST, port)? };
    Ok(Ipv4Side { port, any, loopback })
}

/// Whether binding the IPv6 wildcard address failed because the host has no
/// usable IPv6: no IPv6 sockets (`EAFNOSUPPORT`, as on Linux started with
/// `ipv6.disable=1`) or no IPv6 address to bind (`EADDRNOTAVAIL`). (With IPv6
/// turned off on the interfaces only, `disable_ipv6=1` on Linux, the wildcard
/// address still binds.)
fn ipv6_unavailable(e: &io::Error) -> bool {
    #[cfg(unix)]
    if rustix::io::Errno::from_io_error(e) == Some(rustix::io::Errno::AFNOSUPPORT) {
        return true;
    }
    e.kind() == io::ErrorKind::AddrNotAvailable
}

/// The address a peer is reported by: an IPv4 client of a dual-stack listener
/// arrives as an IPv4-mapped address (`::ffff:192.0.2.1`) and is reported by
/// the IPv4 address it stands for; any other address (an IPv6 one with its
/// zone included) as it is.
fn reported_peer(peer: SocketAddr) -> SocketAddr {
    match peer.ip().to_canonical() {
        ip @ IpAddr::V4(_) => SocketAddr::new(ip, peer.port()),
        IpAddr::V6(_) => peer,
    }
}

/// The listen queue a listener asks for: the longest the system allows (the
/// kernel lowers a larger value to its limit, `net.core.somaxconn` on Linux,
/// `kern.ipc.somaxconn` on macOS), as Go's `net.Listen` asks for that limit,
/// so a burst of clients reconnecting at once waits in the queue instead of
/// having its connection attempts dropped. (`std::net::TcpListener::bind`
/// asks for 128.)
const LISTEN_BACKLOG: i32 = i32::MAX;

/// A non-blocking listening socket on `addr`: `SO_REUSEADDR` where the
/// standard library sets it (not on Windows) and the longest listen queue.
/// An IPv6 socket takes IPv4 connections too (`IPV6_V6ONLY` off, whatever
/// the system's default, as Go's `net.Listen` sets it), so the IPv6 wildcard
/// address listens on both; a system that refuses keeps its default.
pub(super) fn listen(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    let socket = bound_socket(addr)?;
    socket.listen(LISTEN_BACKLOG)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

/// A TCP socket bound to `addr` with the options of [`listen`].
fn bound_socket(addr: SocketAddr) -> io::Result<socket2::Socket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    if addr.is_ipv6() {
        let _ = socket.set_only_v6(false);
    }
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    socket.bind(&addr.into())?;
    Ok(socket)
}

/// Loads the certificate and key as a server with `ssl` does when it is
/// made, and drops them.
pub(crate) fn check_tls(ssl: &SslConfig) -> Result<(), ServerError> {
    load_tls(ssl).map(drop)
}

fn load_tls(ssl: &SslConfig) -> Result<TlsAcceptor, ServerError> {
    let fail = |e: &dyn std::fmt::Display| ServerError(format!("failed to load SSL certificate: {e}"));
    let certs = CertificateDer::pem_file_iter(&ssl.cert_path)
        .map_err(|e| fail(&e))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| fail(&e))?;
    let key = PrivateKeyDer::from_pem_file(&ssl.key_path).map_err(|e| fail(&e))?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .map_err(|e| fail(&e))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| fail(&e))?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

async fn accept_loop(
    listener: TcpListener,
    inner: Arc<Inner>,
    tls: Option<TlsAcceptor>,
    limit: Option<Arc<Semaphore>>,
    idle_timeout: Option<Duration>,
    stream_stall_timeout: Option<Duration>,
) {
    // Connections wait in the backlog while the server is held.
    let mut holds = inner.holds.subscribe();
    tokio::select! {
        biased;
        () = inner.accepting.cancelled() => return,
        _ = holds.wait_for(|&n| n == 0) => {}
    }
    let mut backoff = Duration::ZERO;
    loop {
        let permit = match &limit {
            None => None,
            Some(sem) => tokio::select! {
                biased;
                () = inner.accepting.cancelled() => return,
                p = Arc::clone(sem).acquire_owned() => p.ok(),
            },
        };
        // Biased: once the server stops accepting, no connection waiting in
        // the backlog is taken.
        let accepted = tokio::select! {
            biased;
            () = inner.accepting.cancelled() => return,
            a = listener.accept() => a,
        };
        let (stream, peer) = match accepted {
            // Handlers, RPC (`REMOTE_ADDR`) and logs get an IPv4 client's
            // IPv4 address, also on a dual-stack listener.
            Ok((stream, peer)) => {
                backoff = Duration::ZERO;
                (stream, reported_peer(peer))
            }
            Err(e) => {
                // Out of file descriptors and similar: retry with a backoff (as Go's
                // `Serve` does for temporary errors), without the connection slot,
                // and stop at once on shutdown.
                drop(permit);
                backoff = (backoff * 2).clamp(Duration::from_millis(5), Duration::from_secs(1));
                log(Level::Debug, "accept failed", &[Attr::new("error", LogValue::String(e.to_string()))]);
                tokio::select! {
                    biased;
                    () = inner.accepting.cancelled() => return,
                    () = tokio::time::sleep(backoff) => continue,
                }
            }
        };
        // Go enables TCP_NODELAY and TCP keep-alive on accepted connections;
        // a socket that refuses either is served without it.
        let _ = stream.set_nodelay(true);
        let _ = socket2::SockRef::from(&stream).set_tcp_keepalive(&ACCEPTED_KEEPALIVE);
        // Open from here, so a graceful shutdown waits for a TLS handshake in
        // progress (Go's `Shutdown` waits for connections in `StateNew`).
        let active = ActiveGuard::new(&inner.active);
        let inner = Arc::clone(&inner);
        let tls = tls.clone();
        tokio::spawn(async move {
            let info = ConnInfo { remote_addr: Some(peer), tls: tls.is_some() };
            let state = Arc::new(ConnState { stream_stall_timeout, ..ConnState::default() });
            let stream = WatchedSocket::new(stream, state.clone());
            match tls {
                None => {
                    serve_conn(Slotted { io: stream, _permit: permit }, info, state, inner, active, idle_timeout).await;
                }
                // Boxed: the TLS handshake and the TLS connection's state are
                // several times the size of a plain connection's, and the
                // task of every connection would otherwise be that large.
                Some(acceptor) => {
                    Box::pin(async move {
                        match tokio::time::timeout(READ_HEADER_TIMEOUT, acceptor.accept(stream)).await {
                            Ok(Ok(stream)) => {
                                let io = Slotted { io: stream, _permit: permit };
                                serve_conn(io, info, state, inner, active, idle_timeout).await;
                            }
                            Ok(Err(e)) => {
                                log(
                                    Level::Debug,
                                    "TLS handshake failed",
                                    &[Attr::new("error", LogValue::String(e.to_string()))],
                                );
                            }
                            Err(_) => log(Level::Debug, "TLS handshake timed out", &[]),
                        }
                    })
                    .await
                }
            }
        });
    }
}

async fn serve_conn<I>(
    io: I,
    info: ConnInfo,
    state: Arc<ConnState>,
    inner: Arc<Inner>,
    _active: ActiveGuard,
    idle_timeout: Option<Duration>,
) where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (accepting, shutdown) = (inner.accepting.clone(), inner.shutdown.clone());
    let abort = state.abort.clone();
    let watched = Arc::clone(&state);
    let io = HeaderTimeout::new(io, Arc::clone(&state), idle_timeout);
    let service = service_fn(move |mut req: Request| {
        state.phase.store(PHASE_REQUEST, Ordering::Release);
        // What hyper still holds after this head came in the last read: the
        // next head's count starts from that read. With reads of at most
        // `HEAD_READ_BYTES`, a head is charged its size plus less than two
        // such reads (behind a `Content-Length` body over 64 KiB, plus the
        // last read made while that request was served).
        let large_head =
            state.head_bytes.swap(state.last_read.load(Ordering::Relaxed), Ordering::Relaxed) > LARGE_HEAD_BYTES;
        req.extensions_mut().insert(info);
        let bodyless = hyper::body::Body::is_end_stream(req.body());
        // A body of unknown size (chunked), or one no larger than a large
        // head, is read in short reads too: a head that follows it is then
        // charged little of it.
        let short_body =
            hyper::body::Body::size_hint(req.body()).upper().is_none_or(|len| len <= LARGE_HEAD_BYTES as u64);
        state.short_reads.store(short_body, Ordering::Relaxed);
        req.extensions_mut().insert(ClientClosed(state.next_request(bodyless)));
        req.extensions_mut().insert(ConnControl { state: state.clone(), generation: state.watch().generation() });
        #[cfg(test)]
        req.extensions_mut().insert(TestConn(Arc::clone(&state)));
        let http10_keep_alive = (req.version() == http::Version::HTTP_10)
            .then(|| has_token(req.headers().get(http::header::CONNECTION), "keep-alive"));
        let response = match go_request_check(&req) {
            Some(resp) => Box::pin(std::future::ready(resp)),
            None => inner.dispatch(req),
        };
        let conn_state = Arc::clone(&state);
        async move {
            let mut response = response.await;
            if !bodyless && conn_state.head_started() {
                // A body the handler dropped unread may still be in hyper's
                // buffer: hyper drains what it holds, or closes the
                // connection, when it runs again. Letting it run before the
                // response is done keeps its reads in the request phase, so
                // the body is not taken for the start of the next head. (A
                // body still held once the response is done is drained between
                // requests, where it counts for the next head; no handler here
                // holds one that long.)
                tokio::task::yield_now().await;
            }
            if response.status() == http::StatusCode::SWITCHING_PROTOCOLS {
                conn_state.upgraded();
                return Ok::<_, Infallible>(response);
            }
            let chunked = go_framing(&mut response, http10_keep_alive);
            if large_head {
                // Not kept for another request with the buffer this head needed.
                response.headers_mut().insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
            }
            Ok(response.map(|body| ResponseBody { inner: body, conn: conn_state, chunked }.boxed()))
        }
    });
    let conn = http1::Builder::new()
        .timer(TokioTimer::new())
        // Go's timeout semantics are implemented by `HeaderTimeout`.
        .header_read_timeout(None)
        .max_header_size(MAX_HEADER_BYTES)
        .max_buf_size(MAX_HEADER_BYTES + 8192)
        .max_headers(MAX_HEADERS)
        .title_case_headers(true)
        .serve_connection(TokioIo::new(io), service)
        .with_upgrades();
    tokio::pin!(conn);
    // A response whose client took nothing for the write timeout aborts the
    // connection: dropping it closes the socket and frees hyper's buffers.
    tokio::select! {
        _ = conn.as_mut() => return,
        () = abort.cancelled() => return,
        () = accepting.cancelled() => conn.as_mut().graceful_shutdown(),
    }
    // A response that goes on after it stopped accepting (a stream response,
    // until the shutdown) winds down at the shutdown.
    tokio::select! {
        _ = conn.as_mut() => return,
        () = abort.cancelled() => return,
        () = shutdown.cancelled() => watched.shut_down(),
    }
    tokio::select! {
        _ = conn => {}
        () = abort.cancelled() => {}
    }
}

// --- Header read timeout ------------------------------------------------------

/// Reading a request head (the header timeout runs).
const PHASE_HEAD: u8 = 0;
/// Serving a request: from its parsed head until its response body is done.
const PHASE_REQUEST: u8 = 1;
/// Between requests on a keep-alive connection: no timeout.
const PHASE_IDLE: u8 = 2;
/// Upgraded (WebSocket): no timeout.
const PHASE_UPGRADED: u8 = 3;

/// The bytes of a later request's head that start its header timeout (Go
/// `bufr.Peek(4)`).
const HEAD_START_BYTES: usize = 4;

/// The most one read takes when it may hold the start of a request head.
const HEAD_READ_BYTES: u64 = (LARGE_HEAD_BYTES / 4) as u64;

/// What a connection's reader shares with its requests.
struct ConnState {
    phase: AtomicU8,
    /// Bytes read since hyper's read buffer was last empty: hyper reads while
    /// a request is served only with its buffer empty, so each read then
    /// starts the count again. When a head is parsed, what the buffer had to
    /// hold for it; the count then starts again from the last read (what
    /// hyper still holds came in it), and after a response it covers what
    /// hyper may hold of the next request. Both include bytes read in the
    /// same reads: the end of the previous request, bytes sent after the head.
    head_bytes: AtomicUsize,
    /// The size of the last read that returned bytes.
    last_read: AtomicUsize,
    /// Reads while the current request is served take at most
    /// [`HEAD_READ_BYTES`]: its body is absent, chunked or no larger than
    /// [`LARGE_HEAD_BYTES`].
    short_reads: AtomicBool,
    /// Cancelled when the client closes its side or the connection fails
    /// while the current request is served (Go cancels the request context
    /// when its background read sees EOF).
    closed: Mutex<CancellationToken>,
    /// The current request has no body left to read, so an EOF while it is
    /// served is a half-close: hidden from hyper until the response is done.
    hide_eof: AtomicBool,
    /// The reader waiting for the response to finish after a hidden EOF.
    reader: Mutex<Option<std::task::Waker>>,
    /// Cancelled to drop the connection (see [`abort_connection`]).
    abort: CancellationToken,
    /// The write stall watch of the request served ([`Watch`]).
    watch: AtomicU64,
    /// A write waited out its time with the socket taking nothing.
    write_stalled: AtomicBool,
    /// The connection's task while a watched write waits, woken when the
    /// watch changes.
    stall_waker: futures_util::task::AtomicWaker,
    /// The stall limit of a live stream response; `None`: none, unless its
    /// session has no pending limit.
    stream_stall_timeout: Option<Duration>,
    /// The server shut down: every stream response winds down, also one
    /// whose request comes after.
    shut_down: AtomicBool,
}

impl Default for ConnState {
    fn default() -> Self {
        Self {
            phase: AtomicU8::new(PHASE_HEAD),
            head_bytes: AtomicUsize::new(0),
            last_read: AtomicUsize::new(0),
            short_reads: AtomicBool::new(true),
            closed: Mutex::new(CancellationToken::new()),
            hide_eof: AtomicBool::new(false),
            reader: Mutex::new(None),
            abort: CancellationToken::new(),
            watch: AtomicU64::new(0),
            write_stalled: AtomicBool::new(false),
            stall_waker: futures_util::task::AtomicWaker::new(),
            stream_stall_timeout: None,
            shut_down: AtomicBool::new(false),
        }
    }
}

impl ConnState {
    fn next_request(&self, bodyless: bool) -> CancellationToken {
        self.hide_eof.store(bodyless, Ordering::Release);
        // Writes are watched again only if this request gets a stream
        // response, and nothing done for the last request applies to it.
        self.watch.update(Ordering::AcqRel, Ordering::Acquire, |word| Watch(word).next_request().0);
        let token = CancellationToken::new();
        *self.closed.lock().unwrap_or_else(|e| e.into_inner()) = token.clone();
        token
    }

    /// The write stall watch of the request served.
    fn watch(&self) -> Watch {
        Watch(self.watch.load(Ordering::Acquire))
    }

    /// The times of a write of the request served that waits with the socket
    /// taking nothing: its stall limit, if any (see
    /// [`WriteStall::start`] and [`WriteStall::live_stream`]), and its time
    /// from a wind-down, once the response winds down. Neither if writes are
    /// not watched.
    fn stall_times(&self) -> (Option<Duration>, Option<Duration>) {
        let watch = self.watch();
        let Some(write_timeout) = watch.write_timeout() else { return (None, None) };
        let finished = write_timeout * STALL_WRITE_TIMEOUTS;
        let limit = if watch.live_stream() {
            self.stream_stall_timeout.or_else(|| watch.no_pending_limit().then_some(finished))
        } else {
            Some(finished)
        };
        let winding_down = watch.winding_down() || self.shut_down.load(Ordering::Acquire);
        (limit, winding_down.then_some(write_timeout))
    }

    /// The server shuts down: every stream response of the connection winds
    /// down (see [`WriteStall::wind_down`]), whichever its kind, the one
    /// served and any after it.
    fn shut_down(&self) {
        self.shut_down.store(true, Ordering::Release);
        self.stall_waker.wake();
    }

    /// Enough was read since hyper's buffer was last empty for the next
    /// head's header timeout to run (see [`ConnState::head_bytes`]).
    fn head_started(&self) -> bool {
        self.head_bytes.load(Ordering::Relaxed) >= HEAD_START_BYTES
    }

    /// The response is done: the connection is between requests.
    fn response_done(&self) {
        let _ = self.phase.compare_exchange(PHASE_REQUEST, PHASE_IDLE, Ordering::AcqRel, Ordering::Acquire);
        self.wake_reader();
    }

    /// The socket is taken over (WebSocket): no more HTTP heads. The wakers
    /// of the reader and of a waiting write go too: an upgraded stream keeps
    /// this state until it is unwrapped ([`UpgradedSocket`]), and a waker kept
    /// here would keep the finished connection task's memory with it.
    fn upgraded(&self) {
        self.phase.store(PHASE_UPGRADED, Ordering::Release);
        self.wake_reader();
        drop(self.stall_waker.take());
    }

    /// Wakes (and forgets) the reader waiting for the response to end.
    fn wake_reader(&self) {
        if let Some(waker) = self.reader.lock().unwrap_or_else(|e| e.into_inner()).take() {
            waker.wake();
        }
    }

    fn client_closed(&self) {
        self.closed.lock().unwrap_or_else(|e| e.into_inner()).cancel();
    }
}

/// Cancelled when the client closes its side of the connection (or the
/// connection fails) during the request: a request extension (see
/// [`client_closed`]).
#[derive(Debug, Clone)]
pub struct ClientClosed(pub CancellationToken);

/// The token cancelled when the client of `req` goes away (Go
/// `r.Context().Done()`), if the request came from an [`HttpServer`].
pub fn client_closed<B>(req: &http::Request<B>) -> Option<CancellationToken> {
    req.extensions().get::<ClientClosed>().map(|c| c.0.clone())
}

/// The connection state of a request, for tests: a request extension.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestConn(Arc<ConnState>);

#[cfg(test)]
impl TestConn {
    pub(crate) fn of<B>(req: &http::Request<B>) -> Self {
        req.extensions().get::<Self>().expect("a request from an HttpServer").clone()
    }

    /// See [`ConnState::head_bytes`].
    pub(crate) fn head_bytes(&self) -> usize {
        self.0.head_bytes.load(Ordering::Relaxed)
    }

    /// Whether the response served caps the socket's send buffer.
    pub(crate) fn caps_send_buffer(&self) -> bool {
        self.0.watch().caps_send_buffer()
    }
}

/// What a handler may do to the request's HTTP connection: drop it
/// ([`abort_connection`]) or watch its writes ([`write_stall`]). A request
/// extension.
#[derive(Clone)]
struct ConnControl {
    state: Arc<ConnState>,
    /// The request's generation ([`Watch`]).
    generation: u64,
}

/// The token that drops the HTTP connection of `req` when cancelled (a
/// response that cannot be completed), if the request came from an
/// [`HttpServer`].
pub(crate) fn abort_connection<B>(req: &http::Request<B>) -> Option<CancellationToken> {
    req.extensions().get::<ConnControl>().map(|c| c.state.abort.clone())
}

/// Go `http.Server` with `ReadHeaderTimeout` and no idle or read timeout: the
/// first request's head must arrive within the timeout from the accept; between
/// requests the connection may stay idle indefinitely, and the timeout for the
/// next head starts once 4 bytes have been read since hyper's buffer was last
/// empty (Go `bufr.Peek(4)`): when they arrive, or when the previous response
/// is done if they came with or during the previous request. Bytes of that
/// request read in the same reads count too, so 1 to 3 bytes after it can
/// start the timeout where Go waits for a fourth (D-160). When it expires,
/// reading fails and the connection is closed without a response, as in Go.
/// (hyper's own `header_read_timeout` also runs while a keep-alive connection
/// waits for the next request.) With an idle timeout
/// (Go `IdleTimeout`), waiting between requests is bounded too.
struct HeaderTimeout<I> {
    io: I,
    conn: Arc<ConnState>,
    /// The deadline of the head being read; `None` outside a head, so a
    /// long-lived (keep-alive or upgraded) connection holds no timer.
    sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    idle_timeout: Option<Duration>,
    /// The idle deadline while between requests, when there is an idle timeout.
    idle_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    /// The client closed its side while a request was served (see
    /// [`ConnState::hide_eof`]): reads wait for the response, then see EOF.
    eof: bool,
}

impl<I> HeaderTimeout<I> {
    fn new(io: I, conn: Arc<ConnState>, idle_timeout: Option<Duration>) -> Self {
        let deadline = tokio::time::Instant::now() + READ_HEADER_TIMEOUT;
        Self {
            io,
            conn,
            sleep: Some(Box::pin(tokio::time::sleep_until(deadline))),
            idle_timeout,
            idle_sleep: None,
            eof: false,
        }
    }

    fn arm(&mut self) {
        self.sleep = Some(Box::pin(tokio::time::sleep_until(tokio::time::Instant::now() + READ_HEADER_TIMEOUT)));
    }

    /// Between requests with the start of the next head read (see
    /// [`ConnState::head_started`]): its header timeout starts now, replacing
    /// any earlier deadline. Whether it did.
    fn start_head(&mut self) -> bool {
        let started = self.conn.head_started()
            && self.conn.phase.compare_exchange(PHASE_IDLE, PHASE_HEAD, Ordering::AcqRel, Ordering::Acquire).is_ok();
        if started {
            self.arm();
        }
        started
    }
}

fn header_timeout_error() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "read header timeout")
}

fn idle_timeout_error() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "idle timeout")
}

impl<I: AsyncRead + Unpin> AsyncRead for HeaderTimeout<I> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let mut phase = this.conn.phase.load(Ordering::Acquire);
        if this.eof {
            // A half-close: hyper (which would end the connection on an EOF
            // in the middle of a request) sees it once the response is done,
            // as Go writes the response after its handler saw the client go.
            if phase == PHASE_REQUEST {
                *this.conn.reader.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
                if this.conn.phase.load(Ordering::Acquire) == PHASE_REQUEST {
                    return Poll::Pending;
                }
            }
            return Poll::Ready(Ok(()));
        }
        if phase == PHASE_IDLE && this.start_head() {
            phase = PHASE_HEAD;
        }
        if phase == PHASE_HEAD {
            if this.sleep.as_ref().is_some_and(|s| tokio::time::Instant::now() >= s.deadline()) {
                return Poll::Ready(Err(header_timeout_error()));
            }
        } else {
            this.sleep = None;
        }
        if phase == PHASE_IDLE {
            if let Some(timeout) = this.idle_timeout {
                let idle = this.idle_sleep.get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
                if idle.is_elapsed() {
                    return Poll::Ready(Err(idle_timeout_error()));
                }
            }
        } else {
            this.idle_sleep = None;
        }
        if phase == PHASE_REQUEST {
            // hyper reads while a request is served only with its buffer
            // empty: the count starts again.
            this.conn.head_bytes.store(0, Ordering::Relaxed);
        }
        let before = buf.filled().len();
        // A read that may hold the start of a head takes at most
        // `HEAD_READ_BYTES`. For larger POST bodies, stay below hyper's
        // 64 KiB adaptive growth threshold so a keep-alive connection
        // doesn't retain a header-limit-sized buffer. Upgrades are uncapped.
        let short = match phase {
            PHASE_HEAD | PHASE_IDLE => true,
            PHASE_REQUEST => this.conn.short_reads.load(Ordering::Relaxed),
            _ => false,
        };
        let r = if short {
            Pin::new(&mut (&mut this.io).take(HEAD_READ_BYTES)).poll_read(cx, buf)
        } else if phase == PHASE_REQUEST {
            Pin::new(&mut (&mut this.io).take(64 * 1024 - 1)).poll_read(cx, buf)
        } else {
            Pin::new(&mut this.io).poll_read(cx, buf)
        };
        let eof = matches!(r, Poll::Ready(Ok(()))) && buf.remaining() > 0 && buf.filled().len() == before;
        if eof || matches!(r, Poll::Ready(Err(_))) {
            this.conn.client_closed();
        }
        let read = buf.filled().len() - before;
        if phase != PHASE_UPGRADED && read > 0 {
            this.conn.last_read.store(read, Ordering::Relaxed);
            this.conn.head_bytes.fetch_add(read, Ordering::Relaxed);
        }
        if eof && phase == PHASE_REQUEST && this.conn.hide_eof.load(Ordering::Acquire) {
            this.eof = true;
            *this.conn.reader.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
            if this.conn.phase.load(Ordering::Acquire) == PHASE_REQUEST {
                return Poll::Pending;
            }
        }
        match (phase, &r) {
            (PHASE_IDLE, Poll::Ready(Ok(()))) if this.start_head() => {}
            (PHASE_HEAD, Poll::Pending) if this.sleep.as_mut().is_some_and(|s| s.as_mut().poll(cx).is_ready()) => {
                return Poll::Ready(Err(header_timeout_error()));
            }
            (PHASE_IDLE, Poll::Pending) if this.idle_sleep.as_mut().is_some_and(|s| s.as_mut().poll(cx).is_ready()) => {
                return Poll::Ready(Err(idle_timeout_error()));
            }
            (PHASE_REQUEST, Poll::Pending) if this.idle_timeout.is_some() => {
                // hyper may wait on this read through the response: have the
                // end of the response poll again, so the idle timer starts.
                *this.conn.reader.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
                if this.conn.phase.load(Ordering::Acquire) != PHASE_REQUEST {
                    cx.waker().wake_by_ref();
                }
            }
            _ => {}
        }
        r
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for HeaderTimeout<I> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

// --- Response framing ----------------------------------------------------------

/// Go buffers this many bytes of a response body (`bufferBeforeChunkingSize`):
/// a handler that writes no more and returns gets a `Content-Length`; once
/// more is written, the response is chunked (unless the handler set a length).
pub const BUFFER_BEFORE_CHUNKING: usize = 2048;

/// Go's `http.StatusText` where it differs from the `http` crate's canonical
/// reason phrases.
fn go_reason_phrase(status: http::StatusCode) -> Option<&'static str> {
    match status.as_u16() {
        203 => Some("Non-Authoritative Information"),
        413 => Some("Request Entity Too Large"),
        414 => Some("Request URI Too Long"),
        416 => Some("Requested Range Not Satisfiable"),
        _ => None,
    }
}

/// Applies what Go's `net/http` does to every response head: its reason
/// phrases, the headers it suppresses for statuses without a body
/// (`suppressedHeaders`), and `Connection: close` after a 413 (a body over a
/// `MaxBytesReader` limit closes the connection). Returns whether the body
/// must be chunked: more than [`BUFFER_BEFORE_CHUNKING`] bytes and no
/// `Content-Length` set by the handler.
fn go_framing(response: &mut Response, http10_keep_alive: Option<bool>) -> bool {
    use hyper::body::Body as _;
    let status = response.status();
    if let Some(wants_keep_alive) = http10_keep_alive {
        // An HTTP/1.0 response is kept alive only when the client asked for it
        // and the length is known; otherwise Go drops the handler's
        // `Connection` header (unless it says `close`).
        let has_length = response.headers().contains_key(http::header::CONTENT_LENGTH)
            || response.body().size_hint().exact().is_some_and(|n| n <= BUFFER_BEFORE_CHUNKING as u64);
        let connection = response.headers().get(http::header::CONNECTION);
        let keep = wants_keep_alive && has_length && connection.is_some_and(|c| c.as_bytes() == b"keep-alive");
        if !keep && !has_token(connection, "close") {
            response.headers_mut().remove(http::header::CONNECTION);
        }
    }
    if let Some(reason) = go_reason_phrase(status) {
        response.extensions_mut().insert(hyper::ext::ReasonPhrase::from_static(reason.as_bytes()));
    }
    let headers = response.headers_mut();
    if status == http::StatusCode::NOT_MODIFIED {
        headers.remove(http::header::CONTENT_TYPE);
    }
    if status == http::StatusCode::NOT_MODIFIED || status == http::StatusCode::NO_CONTENT || status.is_informational() {
        headers.remove(http::header::CONTENT_LENGTH);
        headers.remove(http::header::TRANSFER_ENCODING);
        return false;
    }
    if status == http::StatusCode::PAYLOAD_TOO_LARGE {
        headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
    }
    !headers.contains_key(http::header::CONTENT_LENGTH)
        && response.body().size_hint().exact().is_some_and(|n| n > BUFFER_BEFORE_CHUNKING as u64)
}

/// Whether a comma-separated header value lists `token` (case-insensitive).
fn has_token(value: Option<&http::HeaderValue>, token: &str) -> bool {
    value.is_some_and(|v| {
        v.as_bytes().split(|b| *b == b',').any(|t| t.trim_ascii().eq_ignore_ascii_case(token.as_bytes()))
    })
}

/// Go `net/http` answers some requests before any handler sees them:
/// `OPTIONS *` (200, `Content-Length: 0`), an HTTP/1.1 request without a
/// `Host` header or with several, a `Host` header with a byte a host cannot
/// carry, and a request path with an invalid percent escape
/// (`url.ParseRequestURI` fails), with a plain 400 and `Connection: close`.
/// Cabby answers a `Host` header that is not `host[:port]` the same way
/// (D-187, [`valid_host_header`]).
fn go_request_check(req: &Request) -> Option<Response> {
    if req.method() == http::Method::OPTIONS && req.uri() == "*" {
        let mut resp = status_response(200);
        resp.headers_mut().insert(http::header::CONTENT_LENGTH, http::HeaderValue::from_static("0"));
        return Some(resp);
    }
    let mut hosts = req.headers().get_all(http::header::HOST).iter();
    match (hosts.next(), hosts.next()) {
        (None, _) if req.version() == http::Version::HTTP_11 && req.method() != http::Method::CONNECT => {
            return Some(go_bad_request(Some("missing required Host header")));
        }
        (Some(_), Some(_)) => return Some(go_bad_request(Some("too many Host headers"))),
        (Some(host), None) if !valid_host_header(host.as_bytes()) => {
            return Some(go_bad_request(Some("malformed Host header")));
        }
        _ => {}
    }
    if !valid_escapes(req.uri().path().as_bytes()) {
        return Some(go_bad_request(None));
    }
    None
}

/// Whether every `%` in `s` starts a percent escape (two hex digits follow).
fn valid_escapes(s: &[u8]) -> bool {
    s.iter().enumerate().all(|(i, &b)| {
        b != b'%'
            || (s.get(i + 1).is_some_and(u8::is_ascii_hexdigit) && s.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
    })
}

/// Whether a `Host` header value is `host[:port]` (RFC 3986 section 3.2.2):
/// a name or IPv4 address, or an IP literal in brackets (an IPv6 address,
/// with a zone, escaped as `%25` or not), then an optional port, digits no
/// greater than 65535. An empty value or port is valid, as RFC 9110 allows.
/// An IPv6 address without brackets is not.
fn valid_host_header(value: &[u8]) -> bool {
    let (valid_host, port) = match value.strip_prefix(b"[") {
        Some(rest) => {
            let Some(end) = rest.iter().position(|&b| b == b']') else { return false };
            let port = match &rest[end + 1..] {
                [] => None,
                [b':', port @ ..] => Some(port),
                _ => return false,
            };
            (valid_ipv6_literal(&rest[..end]), port)
        }
        None => match value.iter().rposition(|&b| b == b':') {
            Some(colon) => (valid_reg_name(&value[..colon]), Some(&value[colon + 1..])),
            None => (valid_reg_name(value), None),
        },
    };
    valid_host
        && port.is_none_or(|port| {
            port.iter().all(u8::is_ascii_digit)
                && (port.is_empty() || std::str::from_utf8(port).is_ok_and(|p| p.parse::<u16>().is_ok()))
        })
}

/// Whether `name` has only unreserved and sub-delimiter characters and
/// percent escapes, as a name or IPv4 address in a `Host` header may.
fn valid_reg_name(name: &[u8]) -> bool {
    valid_escapes(name) && name.iter().all(|&b| b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=%".contains(&b))
}

/// Whether the inside of an IP literal is an IPv6 address, with an optional
/// zone after the first `%` ([`valid_zone`]).
fn valid_ipv6_literal(literal: &[u8]) -> bool {
    let (address, zone) = match literal.iter().position(|&b| b == b'%') {
        Some(percent) => (&literal[..percent], Some(&literal[percent + 1..])),
        None => (literal, None),
    };
    std::str::from_utf8(address).is_ok_and(|a| a.parse::<std::net::Ipv6Addr>().is_ok()) && zone.is_none_or(valid_zone)
}

/// Whether `zone`, what follows the `%` of an IPv6 address, is a zone:
/// escaped as RFC 6874 writes it (`25` then letters, digits, `-._~` and
/// percent escapes, as in `fe80::1%25eth0`) or as it is (letters, digits and
/// `-._~`, at least one, as in `fe80::1%eth0`). `fe80::1%25` is the zone `25`
/// written as it is.
fn valid_zone(zone: &[u8]) -> bool {
    let unreserved = |b: &u8| b.is_ascii_alphanumeric() || b"-._~".contains(b);
    match zone.strip_prefix(b"25") {
        Some(escaped) if !escaped.is_empty() => {
            valid_escapes(escaped) && escaped.iter().all(|b| unreserved(b) || *b == b'%')
        }
        _ => !zone.is_empty() && zone.iter().all(unreserved),
    }
}

/// Go's response to a malformed request: `400 Bad Request[: reason]` as the
/// status line and the body, `Connection: close`.
fn go_bad_request(reason: Option<&'static str>) -> Response {
    let text = reason.map_or_else(|| "400 Bad Request".to_owned(), |r| format!("400 Bad Request: {r}"));
    let mut resp = http::Response::new(full(text));
    *resp.status_mut() = http::StatusCode::BAD_REQUEST;
    if let Some(reason) = reason {
        let phrase = format!("Bad Request: {reason}");
        if let Ok(phrase) = hyper::ext::ReasonPhrase::try_from(phrase) {
            resp.extensions_mut().insert(phrase);
        }
    }
    let headers = resp.headers_mut();
    headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("text/plain; charset=utf-8"));
    headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
    resp
}

/// A response body that marks the connection idle once hyper is done with
/// it (the response is complete, so the next bytes start a new request).
struct ResponseBody {
    inner: Body,
    conn: Arc<ConnState>,
    /// Hide the exact size so hyper chunks the body, as Go does (see
    /// [`go_framing`]).
    chunked: bool,
}

impl Drop for ResponseBody {
    fn drop(&mut self) {
        self.conn.response_done();
    }
}

impl hyper::body::Body for ResponseBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, BoxError>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        if self.chunked { hyper::body::SizeHint::default() } else { self.inner.size_hint() }
    }
}

/// A socket holding a `max_conn` slot until it is dropped (also after a
/// WebSocket upgrade, since the upgraded connection owns the socket).
pub(crate) struct Slotted<I> {
    io: I,
    _permit: Option<OwnedSemaphorePermit>,
}

impl<I: AsyncRead + Unpin> AsyncRead for Slotted<I> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for Slotted<I> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

type TlsSocket = tokio_rustls::server::TlsStream<WatchedSocket<tokio::net::TcpStream>>;

/// The socket of an upgraded connection, without what only HTTP needs: the header
/// timeouts and the request state ([`ConnState`]) are released, and reads and writes go
/// straight to the socket. It keeps its `max_conn` slot.
#[expect(clippy::large_enum_variant, reason = "matched at once, and each socket moved into a task of its own type")]
pub(crate) enum UpgradedSocket {
    Plain(Slotted<tokio::net::TcpStream>),
    Tls(Slotted<TlsSocket>),
    /// A stream this server did not accept, as it is.
    Other(TokioIo<hyper::upgrade::Upgraded>),
}

impl UpgradedSocket {
    /// Unwraps the stream hyper hands over. The bytes are what was read past the
    /// request's head: they come before anything read from the socket.
    pub(crate) fn new(upgraded: hyper::upgrade::Upgraded) -> (Self, Bytes) {
        type Served<I> = TokioIo<HeaderTimeout<Slotted<I>>>;

        let upgraded = match upgraded.downcast::<Served<WatchedSocket<tokio::net::TcpStream>>>() {
            Ok(parts) => {
                let Slotted { io, _permit } = parts.io.into_inner().io;
                return (Self::Plain(Slotted { io: io.io, _permit }), parts.read_buf);
            }
            Err(upgraded) => upgraded,
        };
        match upgraded.downcast::<Served<TlsSocket>>() {
            Ok(parts) => {
                let mut socket = parts.io.into_inner().io;
                // The TLS stream cannot be put around another socket.
                socket.io.get_mut().0.state = None;
                (Self::Tls(socket), parts.read_buf)
            }
            // hyper puts the bytes it read in front of this one.
            Err(upgraded) => (Self::Other(TokioIo::new(upgraded)), Bytes::new()),
        }
    }
}

/// A handler for tests: upgrades the connection, waits for a byte, then writes
/// the TCP keep-alive settings of the accepted socket as one line (see
/// `server::tests::support::assert_accepted_sockets_keep_alive`).
#[cfg(test)]
pub(crate) fn socket_options_handler() -> impl Handler {
    use socket2::SockRef;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    fn describe(tcp: &tokio::net::TcpStream) -> String {
        let sock = SockRef::from(tcp);
        let mut line = format!("keepalive={}", sock.keepalive().unwrap());
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        line.push_str(&format!(
            " idle={:?} interval={:?} count={}",
            sock.tcp_keepalive_time().unwrap(),
            sock.tcp_keepalive_interval().unwrap(),
            sock.tcp_keepalive_retries().unwrap()
        ));
        line + "\n"
    }

    async fn reply<I: AsyncRead + AsyncWrite + Unpin>(mut io: I, line: String) {
        let mut byte = [0u8; 1];
        if io.read_exact(&mut byte).await.is_ok() {
            let _ = io.write_all(line.as_bytes()).await;
        }
    }

    |mut req: Request| async move {
        let on_upgrade = hyper::upgrade::on(&mut req);
        tokio::spawn(async move {
            match UpgradedSocket::new(on_upgrade.await.expect("upgraded")).0 {
                UpgradedSocket::Plain(io) => {
                    let line = describe(&io.io);
                    reply(io, line).await;
                }
                UpgradedSocket::Tls(io) => {
                    let watched = io.io.get_ref().0;
                    assert!(watched.state.is_none(), "the request state is released");
                    let line = describe(&watched.io);
                    reply(io, line).await;
                }
                UpgradedSocket::Other(_) => panic!("a TCP or TLS connection"),
            }
        });
        let mut resp = status_response(101);
        resp.headers_mut().insert(http::header::UPGRADE, http::HeaderValue::from_static("socket-options"));
        resp.headers_mut().insert(http::header::CONNECTION, http::HeaderValue::from_static("upgrade"));
        resp
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::tests::support::{dual_stack_available, ipv6_available, on_spare_port, reaches};
    use hyper::body::Frame;

    /// A body of `frames`, read one at a time as from a connection.
    fn framed<E>(frames: Vec<Result<Frame<Bytes>, E>>) -> impl hyper::body::Body<Data = Bytes, Error = E> {
        http_body_util::StreamBody::new(futures_util::stream::iter(frames))
    }

    fn data_frames(parts: &[&'static str]) -> Vec<Result<Frame<Bytes>, Infallible>> {
        parts.iter().map(|p| Ok(Frame::data(Bytes::from_static(p.as_bytes())))).collect()
    }

    #[tokio::test]
    async fn a_body_of_one_frame_is_returned_without_a_copy() {
        let data = Bytes::from(vec![7u8; 1 << 20]);
        for limit in [None, Some(1 << 20)] {
            let read = collect_body(Full::new(data.clone()), limit).await.expect("the body is read");
            assert_eq!(read.as_ptr(), data.as_ptr(), "limit {limit:?}");
            assert_eq!(read.len(), data.len());
        }
    }

    #[tokio::test]
    async fn a_body_of_several_frames_is_read_whole() {
        for limit in [None, Some(7)] {
            let mut frames = data_frames(&["ab", "", "cd", "efg"]);
            frames.push(Ok(Frame::trailers(http::HeaderMap::new())));
            assert_eq!(collect_body(framed(frames), limit).await, Ok(Bytes::from_static(b"abcdefg")));
        }
        assert_eq!(collect_body(framed(data_frames(&[])), Some(7)).await, Ok(Bytes::new()));
    }

    /// A body that declares `len` bytes, whatever its frames hold.
    struct Declared<B>(B, u64);

    impl<B: hyper::body::Body + Unpin> hyper::body::Body for Declared<B> {
        type Data = B::Data;
        type Error = B::Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            Pin::new(&mut self.0).poll_frame(cx)
        }

        fn size_hint(&self) -> hyper::body::SizeHint {
            hyper::body::SizeHint::with_exact(self.1)
        }
    }

    /// The buffer follows what arrives, not the length a body declares: two
    /// small frames of a body that declares 1 MiB take a small buffer, and a
    /// body that arrives in full ends in one buffer of its size.
    #[tokio::test]
    async fn a_body_buffer_grows_with_what_arrives() {
        let declared = 1 << 20;
        let short = Declared(framed(data_frames(&["abcd", "efgh"])), declared);
        let buffer = buffer_body(short, Some(declared)).await.expect("the body is read");
        assert!(buffer.rest.capacity() <= 16, "capacity {}", buffer.rest.capacity());
        assert_eq!(Bytes::from_static(b"abcdefgh"), buffer.into_bytes());

        let chunk = vec![7u8; 64 << 10];
        let frames = (0..16).map(|_| Ok::<_, Infallible>(Frame::data(Bytes::from(chunk.clone())))).collect();
        let buffer = buffer_body(Declared(framed(frames), declared), Some(declared)).await.expect("the body is read");
        assert_eq!((1 << 20, 1 << 20), (buffer.rest.len(), buffer.rest.capacity()));
    }

    #[tokio::test]
    async fn the_body_limit_applies_to_the_bytes_read() {
        assert_eq!(
            collect_body(framed(data_frames(&["abc", "def"])), Some(6)).await,
            Ok(Bytes::from_static(b"abcdef"))
        );
        assert_eq!(collect_body(framed(data_frames(&["abc", "defg"])), Some(6)).await, Err(BodyError::TooLarge(6)));
        assert_eq!(collect_body(framed(data_frames(&["abcdefg"])), Some(6)).await, Err(BodyError::TooLarge(6)));
        assert_eq!(collect_body(Full::new(Bytes::from_static(b"abcdefg")), Some(6)).await, Err(BodyError::TooLarge(6)));
    }

    #[tokio::test]
    async fn a_body_that_fails_reports_the_failure() {
        let frames = vec![Ok(Frame::data(Bytes::from_static(b"ab"))), Err(io::Error::other("reset"))];
        assert_eq!(collect_body(framed(frames), Some(6)).await, Err(BodyError::Read("reset".into())));
    }

    /// Counts its wakes; its `Arc` count shows whether a waker is still kept.
    struct CountingWaker(AtomicUsize);

    impl std::task::Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// `shutdown_graceful`'s wait: the last connection ending after the count
    /// was read and before the wait starts still wakes it.
    #[test]
    fn the_last_connection_ending_before_the_wait_still_wakes_shutdown() {
        let active = Arc::new(Active::default());
        let guard = ActiveGuard::new(&active);
        let idle = active.idle.notified();
        assert_eq!(1, active.count.load(Ordering::Acquire));
        drop(guard);
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        rt.block_on(async { tokio::time::timeout(Duration::from_secs(5), idle).await }).expect("woken");
    }

    /// An upgraded stream that is not unwrapped ([`UpgradedSocket`]) keeps its
    /// `ConnState`, so the upgrade wakes and drops a reader's waker: a waker
    /// kept there would keep the finished connection task's memory (about
    /// 5 KB) for as long as the stream lives.
    #[test]
    fn an_upgrade_keeps_no_reader_waker() {
        let state = ConnState::default();
        let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
        *state.reader.lock().unwrap() = Some(std::task::Waker::from(Arc::clone(&counter)));
        assert_eq!(2, Arc::strong_count(&counter));

        state.upgraded();

        assert!(state.reader.lock().unwrap().is_none(), "the waker is not kept");
        assert_eq!(1, counter.0.load(Ordering::SeqCst), "the reader is woken once");
        assert_eq!(1, Arc::strong_count(&counter), "nothing holds the waker any more");
        assert_eq!(PHASE_UPGRADED, state.phase.load(Ordering::Acquire));
    }

    /// Between requests, the next head's timeout starts once 4 bytes were
    /// read since hyper's buffer was last empty, with a new deadline (the
    /// previous one may have passed while a slow response was written); with
    /// fewer, the connection stays between requests. A response leaves the
    /// connection between requests whatever was read.
    #[test]
    fn the_next_head_starts_with_4_bytes_and_a_new_deadline() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        let _rt = rt.enter();
        for (head_bytes, started) in [(0, false), (3, false), (4, true), (100, true)] {
            let state = Arc::new(ConnState::default());
            let mut reader = HeaderTimeout::new((), Arc::clone(&state), None);
            reader.sleep = Some(Box::pin(tokio::time::sleep_until(tokio::time::Instant::now())));
            state.phase.store(PHASE_REQUEST, Ordering::Release);
            state.head_bytes.store(head_bytes, Ordering::Relaxed);
            state.response_done();
            assert_eq!(PHASE_IDLE, state.phase.load(Ordering::Acquire), "{head_bytes} bytes");

            assert_eq!(started, reader.start_head(), "{head_bytes} bytes");
            let phase = if started { PHASE_HEAD } else { PHASE_IDLE };
            assert_eq!(phase, state.phase.load(Ordering::Acquire), "{head_bytes} bytes");
            let fresh = reader.sleep.as_ref().is_some_and(|s| {
                s.deadline() > tokio::time::Instant::now() + READ_HEADER_TIMEOUT - Duration::from_secs(1)
            });
            assert_eq!(started, fresh, "{head_bytes} bytes: a new deadline");
        }
    }

    /// The listener's queue takes as many connections as the system allows
    /// before the server accepts them, more than 128 where the system allows
    /// that. Linux only: macOS allows 128 by default (`kern.ipc.somaxconn`).
    #[cfg(target_os = "linux")]
    #[test]
    fn the_listen_queue_is_the_systems_longest() {
        // Above 128 (the kernel queues one more than the backlog), within the
        // tests' connection budget.
        const CLIENTS: usize = 140;
        let somaxconn = std::fs::read_to_string("/proc/sys/net/core/somaxconn").unwrap_or_default();
        if somaxconn.trim().parse::<usize>().unwrap_or(0) < CLIENTS {
            return;
        }
        let listener = bind("127.0.0.1", "0").unwrap();
        let addr = listener.local_addr().unwrap();
        // Nothing accepts: every connection waits in the queue. One that does
        // not fit has its SYN dropped and does not connect in time.
        let clients: Vec<_> = (0..CLIENTS)
            .map_while(|_| std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(500)).ok())
            .collect();
        assert_eq!(CLIENTS, clients.len());
    }

    /// Listeners set `SO_REUSEADDR` where the standard library's do (not on
    /// Windows), so a restarted server binds a port with connections of the
    /// previous one still in `TIME_WAIT`.
    #[cfg(not(windows))]
    #[test]
    fn listeners_reuse_the_address() {
        let listener = bind("127.0.0.1", "0").unwrap();
        assert!(socket2::SockRef::from(&listener).reuse_address().unwrap());
    }

    /// An empty host (and `::`) listens on IPv6 and IPv4 with one socket,
    /// also where the system makes IPv6 sockets IPv6-only by default
    /// (`net.ipv6.bindv6only=1` on Linux).
    #[test]
    fn the_ipv6_wildcard_listens_on_ipv4_too() {
        for host in ["", "::", "[::]"] {
            // Without IPv6 on this host, `::` does not bind and an empty host
            // listens on the IPv4 wildcard.
            let Ok(listener) = bind(host, "0") else {
                assert!(!host.is_empty(), "an empty host binds");
                continue;
            };
            let addr = listener.local_addr().unwrap();
            if !addr.is_ipv6() {
                assert!(addr.ip().is_unspecified(), "{host:?}: {addr}");
                continue;
            }
            assert!(!socket2::SockRef::from(&listener).only_v6().unwrap(), "{host:?}");
            let v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), addr.port());
            std::net::TcpStream::connect_timeout(&v4, Duration::from_secs(5)).expect("an IPv4 client connects");
        }
    }

    /// `0.0.0.0` (and an empty host) listens on IPv6 and IPv4 with one
    /// dual-stack socket.
    #[test]
    fn the_ipv4_wildcard_listens_on_ipv6_too() {
        let dual_stack = dual_stack_available("the_ipv4_wildcard_listens_on_ipv6_too");
        for host in ["0.0.0.0", "[0.0.0.0]", ""] {
            let listener = on_spare_port(|port| bind(host, port));
            assert!(reaches(&listener, Ipv4Addr::LOCALHOST), "{host:?}: an IPv4 client connects");
            // Without dual-stack sockets the listener is the IPv4 wildcard, or
            // the IPv6 one where IPv6 is off on the interfaces only: IPv4
            // clients connect to either.
            if dual_stack {
                assert_eq!(IpAddr::V6(Ipv6Addr::UNSPECIFIED), listener.local_addr().unwrap().ip(), "{host:?}");
                assert!(!socket2::SockRef::from(&listener).only_v6().unwrap(), "{host:?}");
                assert!(reaches(&listener, Ipv6Addr::LOCALHOST), "{host:?}: an IPv6 client connects");
            }
        }
    }

    /// Hosts other than `0.0.0.0` and an empty one listen as given: an IPv4
    /// address on IPv4 only, an IPv6 address on IPv6 only (`::` on both, see
    /// above), a name on its first IPv4 address.
    #[test]
    fn explicit_hosts_listen_as_given() {
        let ipv6 = ipv6_available("explicit_hosts_listen_as_given");
        for host in ["127.0.0.1", "localhost"] {
            let listener = bind(host, "0").unwrap();
            assert_eq!(IpAddr::V4(Ipv4Addr::LOCALHOST), listener.local_addr().unwrap().ip(), "{host:?}");
            assert!(reaches(&listener, Ipv4Addr::LOCALHOST), "{host:?}");
            if ipv6 {
                assert!(!reaches(&listener, Ipv6Addr::LOCALHOST), "{host:?}: no IPv6 client connects");
            }
        }
        if ipv6 {
            for host in ["::1", "[::1]"] {
                let listener = bind(host, "0").unwrap();
                assert_eq!(IpAddr::V6(Ipv6Addr::LOCALHOST), listener.local_addr().unwrap().ip(), "{host:?}");
                assert!(reaches(&listener, Ipv6Addr::LOCALHOST), "{host:?}");
                assert!(!reaches(&listener, Ipv4Addr::LOCALHOST), "{host:?}: no IPv4 client connects");
            }
        }
    }

    /// A listening socket on `addr`: IPv6-only for an IPv6 address, as the
    /// server opens it for an IPv4 one.
    fn listen_ipv6_only(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
        use socket2::{Domain, Socket, Type};
        if addr.is_ipv4() {
            return listen(addr);
        }
        let socket = Socket::new(Domain::IPV6, Type::STREAM, None)?;
        socket.set_only_v6(true)?;
        socket.bind(&addr.into())?;
        socket.listen(16)?;
        Ok(socket.into())
    }

    /// Pins D-197: when the IPv6 wildcard cannot be bound for want of IPv6
    /// (no IPv6 sockets, no IPv6 address, or IPv6 sockets that take no IPv4
    /// connections), `0.0.0.0` listens on IPv4 only, logs one line saying
    /// so, and the server starts. Other failures are reported, and explicit
    /// hosts never fall back.
    #[test]
    fn deviation_d197_without_ipv6_the_ipv4_wildcard_listens_on_ipv4_only() {
        let lines = std::cell::RefCell::new(Vec::new());
        let record = |level: Level, msg: &str, attrs: &[Attr]| {
            // Without the time.
            lines.borrow_mut().push(crate::metrics::format_tint(level, msg, attrs)[23..].to_owned());
        };
        let logged = |listener: &std::net::TcpListener, reason: &str| {
            let addr = listener.local_addr().unwrap();
            vec![format!(" INF IPv6 is not available, listening on IPv4 only addr={addr} error={reason:?}\n")]
        };

        let failing =
            |error: fn() -> io::Error| move |addr: SocketAddr| if addr.is_ipv6() { Err(error()) } else { listen(addr) };
        let mut no_ipv6: Vec<fn() -> io::Error> = vec![|| io::Error::from(io::ErrorKind::AddrNotAvailable)];
        #[cfg(unix)]
        no_ipv6.push(|| io::Error::from_raw_os_error(rustix::io::Errno::AFNOSUPPORT.raw_os_error()));
        for error in no_ipv6 {
            for host in ["0.0.0.0", ""] {
                let listener = bind_with(host, "0", failing(error), record).expect("falls back to IPv4");
                assert_eq!(IpAddr::V4(Ipv4Addr::UNSPECIFIED), listener.local_addr().unwrap().ip(), "{host:?}");
                assert_eq!(logged(&listener, &error().to_string()), lines.take(), "{host:?}");
                assert!(reaches(&listener, Ipv4Addr::LOCALHOST), "{host:?}");
            }
            let err = bind_with("::", "0", failing(error), record).expect_err("an explicit host does not fall back");
            assert_eq!(error().kind(), err.kind());
            assert!(lines.take().is_empty());
        }

        // With port 0, the line gives the port the system assigned.
        let listener = bind_with("0.0.0.0", "0", failing(|| io::ErrorKind::AddrNotAvailable.into()), record).unwrap();
        assert_ne!(0, listener.local_addr().unwrap().port());
        assert_eq!(logged(&listener, "address not available"), lines.take());

        if ipv6_available("deviation_d197_without_ipv6_the_ipv4_wildcard_listens_on_ipv4_only") {
            let listener = bind_with("0.0.0.0", "0", listen_ipv6_only, record).expect("falls back to IPv4");
            assert_eq!(logged(&listener, "IPv6 sockets take no IPv4 connections"), lines.take());
            assert_eq!(IpAddr::V4(Ipv4Addr::UNSPECIFIED), listener.local_addr().unwrap().ip());
        }

        let ipv4_tried = std::cell::Cell::new(false);
        let in_use = |addr: SocketAddr| {
            ipv4_tried.set(ipv4_tried.get() || addr.is_ipv4());
            Err(io::Error::from(io::ErrorKind::AddrInUse))
        };
        let err = bind_with("0.0.0.0", "0", in_use, record).expect_err("a port in use is reported");
        assert_eq!(io::ErrorKind::AddrInUse, err.kind());
        assert!(!ipv4_tried.get(), "no IPv4 fallback for a port in use");
        assert!(lines.take().is_empty());

        // Without IPv6, a port in use on IPv4 is reported, and nothing says
        // the server listens.
        let ipv4_in_use = |addr: SocketAddr| {
            Err(io::Error::from(if addr.is_ipv6() {
                io::ErrorKind::AddrNotAvailable
            } else {
                io::ErrorKind::AddrInUse
            }))
        };
        let err = bind_with("0.0.0.0", "0", ipv4_in_use, record).expect_err("a port in use is reported");
        assert_eq!(io::ErrorKind::AddrInUse, err.kind());
        assert!(lines.take().is_empty());
    }

    /// Pins D-197: `0.0.0.0` and an empty host do not start while another
    /// socket listens on the port's IPv4 side (`0.0.0.0` or `127.0.0.1`),
    /// which would get the IPv4 clients: on macOS the IPv6 wildcard address
    /// binds then.
    #[cfg(not(windows))]
    #[test]
    fn deviation_d197_the_ipv4_wildcard_does_not_share_a_port_in_use_on_ipv4() {
        for other in [Ipv4Addr::UNSPECIFIED, Ipv4Addr::LOCALHOST] {
            let other = std::net::TcpListener::bind((other, 0)).unwrap();
            let port = other.local_addr().unwrap().port().to_string();
            for host in ["0.0.0.0", ""] {
                let err = bind(host, &port).expect_err("the port is in use");
                assert_eq!(io::ErrorKind::AddrInUse, err.kind(), "{host:?} with {other:?}: {err}");
            }
        }
    }

    /// Only a port in use on the IPv4 side stops the server: an address that
    /// fails to bind otherwise (on macOS a user other than root may bind a
    /// port below 1024 on the wildcard addresses only) is not held.
    #[cfg(not(windows))]
    #[test]
    fn deviation_d197_only_a_port_in_use_on_ipv4_stops_the_server() {
        let denied = |refused: Ipv4Addr, kind: io::ErrorKind| {
            move |addr: SocketAddr| if addr.ip() == refused { Err(io::Error::from(kind)) } else { bound_socket(addr) }
        };
        let side = hold_ipv4_side(0, denied(Ipv4Addr::LOCALHOST, io::ErrorKind::PermissionDenied)).unwrap();
        assert_ne!(0, side.port);
        assert!(side.any.is_some() && side.loopback.is_none());
        let side = hold_ipv4_side(0, denied(Ipv4Addr::UNSPECIFIED, io::ErrorKind::PermissionDenied)).unwrap();
        assert_eq!(0, side.port, "no port to hold the loopback address with");
        assert!(side.any.is_none() && side.loopback.is_none());
        for refused in [Ipv4Addr::UNSPECIFIED, Ipv4Addr::LOCALHOST] {
            let err = hold_ipv4_side(0, denied(refused, io::ErrorKind::AddrInUse)).err().expect("in use");
            assert_eq!(io::ErrorKind::AddrInUse, err.kind(), "{refused}");
        }
    }

    /// Port 0 tries again while the port the system picked is in use for
    /// IPv6, up to 16 times.
    #[test]
    fn port_0_tries_again_while_the_port_is_in_use_for_ipv6() {
        let tries = std::cell::Cell::new(0);
        let in_use_twice = |addr: SocketAddr| {
            if addr.is_ipv6() {
                tries.set(tries.get() + 1);
                if tries.get() <= 2 {
                    return Err(io::Error::from(io::ErrorKind::AddrInUse));
                }
            }
            listen(addr)
        };
        let listener = bind_with("0.0.0.0", "0", in_use_twice, |_, _, _| {}).unwrap();
        assert_eq!(3, tries.get());
        if dual_stack_available("port_0_tries_again_while_the_port_is_in_use_for_ipv6") {
            assert!(listener.local_addr().unwrap().is_ipv6());
        }

        tries.set(0);
        let always = |addr: SocketAddr| {
            tries.set(tries.get() + usize::from(addr.is_ipv6()));
            Err(io::Error::from(io::ErrorKind::AddrInUse))
        };
        let err = bind_with("0.0.0.0", "0", always, |_, _, _| {}).unwrap_err();
        assert_eq!(io::ErrorKind::AddrInUse, err.kind());
        assert_eq!(16, tries.get());
        // A port whose IPv4 side is free: the IPv6 bind is reached.
        let err = on_spare_port(|port| {
            tries.set(0);
            match bind_with("0.0.0.0", port, always, |_, _, _| {}) {
                Err(e) if tries.get() > 0 => Ok(e),
                other => Err(other),
            }
        });
        assert_eq!(io::ErrorKind::AddrInUse, err.kind());
        assert_eq!(1, tries.get(), "a configured port is tried once");
    }

    /// A restarted server binds its port while connections of the previous
    /// one are in `TIME_WAIT`.
    #[cfg(not(windows))]
    #[test]
    fn a_restart_binds_a_port_with_connections_in_time_wait() {
        use std::io::{Read as _, Write as _};
        for host in ["0.0.0.0", "127.0.0.1"] {
            let first = bind(host, "0").unwrap();
            let port = first.local_addr().unwrap().port();
            let mut client = std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
            first.set_nonblocking(false).unwrap();
            let (mut server_side, _) = first.accept().unwrap();
            server_side.write_all(b"x").unwrap();
            // The server closes first, so its side is in `TIME_WAIT`.
            drop(server_side);
            let mut rest = Vec::new();
            client.read_to_end(&mut rest).unwrap();
            drop((client, first));
            bind(host, &port.to_string()).unwrap_or_else(|e| panic!("{host:?} rebinds {port}: {e}"));
        }
    }

    /// IPv4-mapped peers are reported by their IPv4 address; other peers,
    /// IPv6 ones with a zone included, as they are.
    #[test]
    fn peers_are_reported_by_their_ipv4_address_when_mapped() {
        use std::net::SocketAddrV6;
        let mapped = SocketAddr::V6(SocketAddrV6::new(Ipv4Addr::new(192, 0, 2, 1).to_ipv6_mapped(), 5, 0, 0));
        assert_eq!("192.0.2.1:5".parse::<SocketAddr>().unwrap(), reported_peer(mapped));
        let zoned = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 5, 0, 3));
        assert_eq!(zoned, reported_peer(zoned));
        assert_eq!("[fe80::1%3]:5", reported_peer(zoned).to_string());
        for plain in ["[::1]:5", "192.0.2.1:5"] {
            let plain: SocketAddr = plain.parse().unwrap();
            assert_eq!(plain, reported_peer(plain));
        }
    }

    /// A host given in brackets (`--host=[::]`, which the server binds as
    /// `::`) is written in one pair of brackets.
    #[test]
    fn joins_host_and_port() {
        assert_eq!("localhost:80", join_host_port("localhost", "80"));
        assert_eq!("[::1]:80", join_host_port("::1", "80"));
        assert_eq!("[::]:8080", join_host_port("[::]", "8080"));
        assert_eq!(":8080", join_host_port("", "8080"));
    }

    #[test]
    fn routes_exact_paths_before_wildcards() {
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler("/a/*", |_req: Request| async { status_response(201) });
        server.setup_handler("/a/b", |_req: Request| async { status_response(202) });
        server.setup_handler("/a/b/*", |_req: Request| async { status_response(204) });
        server.setup_handler("/a/b", |_req: Request| async { status_response(203) });
        // The second `/a/b` replaces the first and moves to the end.
        let routes: Vec<(String, bool)> =
            server.inner.routes.load().iter().map(|r| (r.path.clone(), r.prefix)).collect();
        assert_eq!(vec![("/a/".to_owned(), true), ("/a/b/".to_owned(), true), ("/a/b".to_owned(), false)], routes);

        // An exact path wins over every wildcard, then the longest prefix wins.
        let addr = crate::server::tests::support::start(&server);
        for (path, status) in [
            ("/a/b", 203),
            ("/a/b/", 204),
            ("/a/b/c", 204),
            ("/a/c", 201),
            ("/a/", 201),
            ("/a/bc", 201),
            ("/a", 404),
            ("/b", 404),
        ] {
            assert_eq!(status, crate::server::tests::support::get(addr, path).status, "GET {path}");
        }
        server.shutdown();
    }

    impl SendBuffer for tokio::io::DuplexStream {}

    /// The write stall watch of the request a connection serves now.
    fn stall_of(state: &Arc<ConnState>) -> WriteStall {
        WriteStall { state: state.clone(), generation: state.watch().generation() }
    }

    /// A socket that takes at most 64 bytes until they are read, serving a
    /// stream response with `write_timeout` (a stall limit of three), and its
    /// other end.
    fn watched_socket(
        write_timeout: Duration,
    ) -> (WatchedSocket<tokio::io::DuplexStream>, tokio::io::DuplexStream, WriteStall) {
        let state = Arc::new(ConnState::default());
        let (client, server) = tokio::io::duplex(64);
        let stall = stall_of(&state);
        stall.start(write_timeout);
        (WatchedSocket::new(server, state), client, stall)
    }

    /// [`watched_socket`] serving a live stream whose session has a pending
    /// limit or not, on a server with `stream_stall_timeout`.
    fn watched_live_socket(
        stream_stall_timeout: Option<Duration>,
        pending_limit: bool,
    ) -> (WatchedSocket<tokio::io::DuplexStream>, tokio::io::DuplexStream, WriteStall) {
        let state = Arc::new(ConnState { stream_stall_timeout, ..ConnState::default() });
        let (client, server) = tokio::io::duplex(64);
        let stall = stall_of(&state);
        stall.start(WRITE_TIMEOUT);
        stall.live_stream(pending_limit);
        (WatchedSocket::new(server, state), client, stall)
    }

    /// The write timeout of these tests: the stall limit of a finished
    /// response is [`STALL_WRITE_TIMEOUTS`] of them.
    use crate::server::WRITE_TIMEOUT;

    /// Pins D-202: a live stream has no stall limit by default. A write the
    /// socket takes nothing of waits, an hour here, without a timer; once
    /// the response winds down, it has one write timeout.
    #[tokio::test(start_paused = true)]
    async fn deviation_d202_a_live_stream_waits_without_a_timer_until_it_winds_down() {
        use tokio::io::AsyncWriteExt as _;
        let (mut socket, _client, stall) = watched_live_socket(None, true);
        socket.write_all(&[b'a'; 64]).await.expect("the socket takes 64 bytes");
        let blocked = tokio::time::timeout(Duration::from_secs(3600), socket.write_all(b"b")).await;
        assert!(blocked.is_err(), "the write waits for the client");
        assert!(socket.stall.is_none(), "no timer");
        assert!(!stall.stalled());

        let waits = tokio::time::Instant::now();
        let writer = tokio::spawn(async move { socket.write_all(b"b").await });
        tokio::time::sleep(Duration::from_secs(2)).await;
        stall.wind_down();
        writer.await.unwrap().expect_err("the socket takes nothing more");
        assert_eq!(Duration::from_secs(2) + WRITE_TIMEOUT, waits.elapsed());
        assert!(stall.stalled());
    }

    /// Pins D-202: with `stream_stall_timeout`, a write of a live stream the
    /// socket takes nothing of fails when it has waited that long; once the
    /// handler finished the response, a write has the stall limit of a
    /// finished response.
    #[tokio::test(start_paused = true)]
    async fn deviation_d202_a_live_stream_takes_the_stream_stall_timeout() {
        use tokio::io::AsyncWriteExt as _;
        const STREAM_STALL: Duration = Duration::from_secs(60);
        for finished in [false, true] {
            let (mut socket, _client, stall) = watched_live_socket(Some(STREAM_STALL), true);
            if finished {
                stall.finished();
            }
            socket.write_all(&[b'a'; 64]).await.expect("the socket takes 64 bytes");
            let waits = tokio::time::Instant::now();
            socket.write_all(b"b").await.expect_err("the socket takes nothing more");
            let limit = if finished { WRITE_TIMEOUT * STALL_WRITE_TIMEOUTS } else { STREAM_STALL };
            assert_eq!(limit, waits.elapsed(), "finished: {finished}");
            assert!(stall.stalled());
        }
    }

    /// Pins D-202: a live stream whose session has no pending limit has the
    /// stall limit of a finished response, so what waits for a client that
    /// stops reading stays bounded, unless the server sets
    /// `stream_stall_timeout`, which it then takes.
    #[tokio::test(start_paused = true)]
    async fn deviation_d202_a_live_stream_without_a_pending_limit_has_a_stall_limit() {
        use tokio::io::AsyncWriteExt as _;
        const STREAM_STALL: Duration = Duration::from_secs(60);
        for (stream_stall, limit) in [(None, WRITE_TIMEOUT * STALL_WRITE_TIMEOUTS), (Some(STREAM_STALL), STREAM_STALL)]
        {
            let (mut socket, _client, stall) = watched_live_socket(stream_stall, false);
            socket.write_all(&[b'a'; 64]).await.expect("the socket takes 64 bytes");
            let waits = tokio::time::Instant::now();
            socket.write_all(b"b").await.expect_err("the socket takes nothing more");
            assert_eq!(limit, waits.elapsed(), "stream_stall_timeout: {stream_stall:?}");
            assert!(stall.stalled());
        }
    }

    /// D-202: a `stream_stall_timeout` too long to reach as an instant is no
    /// limit; the write waits.
    #[tokio::test(start_paused = true)]
    async fn a_stream_stall_timeout_too_long_to_reach_is_no_limit() {
        use tokio::io::AsyncWriteExt as _;
        let longest = Duration::from_secs(i64::MAX.unsigned_abs());
        let (mut socket, _client, stall) = watched_live_socket(Some(longest), true);
        socket.write_all(&[b'a'; 64]).await.expect("the socket takes 64 bytes");
        let blocked = tokio::time::timeout(Duration::from_secs(3600), socket.write_all(b"b")).await;
        assert!(blocked.is_err(), "the write waits for the client");
        assert!(!stall.stalled());
    }

    /// Pins D-202: a write the socket takes nothing of for the stall limit
    /// fails, which ends the connection, and the connection records the stall
    /// (the response then fails with it). A vectored write is watched the
    /// same way.
    #[tokio::test(start_paused = true)]
    async fn deviation_d202_a_write_the_socket_takes_nothing_of_fails_at_the_stall_limit() {
        use tokio::io::AsyncWriteExt as _;
        for vectored in [false, true] {
            let (mut socket, _client, stall) = watched_socket(WRITE_TIMEOUT);
            socket.write_all(&[b'a'; 64]).await.expect("the socket takes 64 bytes");
            let waits = tokio::time::Instant::now();
            let err = if vectored {
                let bufs = [io::IoSlice::new(b"b"), io::IoSlice::new(b"c")];
                socket.write_vectored(&bufs).await.expect_err("the socket takes nothing more")
            } else {
                socket.write_all(b"b").await.expect_err("the socket takes nothing more")
            };
            assert_eq!((io::ErrorKind::TimedOut, "write timeout"), (err.kind(), err.to_string().as_str()));
            assert_eq!(WRITE_TIMEOUT * STALL_WRITE_TIMEOUTS, waits.elapsed(), "vectored: {vectored}");
            assert!(stall.stalled());
        }
    }

    /// D-202: once the server shut down, a stream response of a request the
    /// connection serves after that winds down too: a write the socket takes
    /// nothing of has one write timeout.
    #[tokio::test(start_paused = true)]
    async fn a_request_after_the_shutdown_winds_down() {
        use tokio::io::AsyncWriteExt as _;
        let state = Arc::new(ConnState::default());
        let (_client, server) = tokio::io::duplex(64);
        state.shut_down();
        let _ = state.next_request(true);
        stall_of(&state).start(WRITE_TIMEOUT);
        let mut socket = WatchedSocket::new(server, state);
        socket.write_all(&[b'a'; 64]).await.expect("the socket takes 64 bytes");
        let waits = tokio::time::Instant::now();
        socket.write_all(b"b").await.expect_err("the socket takes nothing more");
        assert_eq!(WRITE_TIMEOUT, waits.elapsed());
    }

    /// D-202: once the response winds down (its session closes), a write
    /// has one write timeout from then: a write already waiting is woken for
    /// it, and a write that starts to wait later has it from then.
    #[tokio::test(start_paused = true)]
    async fn a_wind_down_gives_one_write_timeout_from_then() {
        use tokio::io::AsyncWriteExt as _;
        let (mut socket, _client, stall) = watched_socket(WRITE_TIMEOUT);
        socket.write_all(&[b'a'; 64]).await.expect("the socket takes 64 bytes");
        let waits = tokio::time::Instant::now();
        let writer = tokio::spawn(async move { socket.write_all(b"b").await });
        tokio::time::sleep(Duration::from_secs(2)).await;
        stall.wind_down();
        writer.await.unwrap().expect_err("the socket takes nothing more");
        assert_eq!(Duration::from_secs(2) + WRITE_TIMEOUT, waits.elapsed());

        let (mut socket, _client, stall) = watched_socket(WRITE_TIMEOUT);
        stall.wind_down();
        tokio::time::sleep(Duration::from_secs(60)).await;
        socket.write_all(&[b'a'; 64]).await.expect("the socket takes 64 bytes");
        let waits = tokio::time::Instant::now();
        socket.write_all(b"b").await.expect_err("the socket takes nothing more");
        assert_eq!(WRITE_TIMEOUT, waits.elapsed());
    }

    /// D-202: a watch kept from a request applies to none after it, however
    /// late it is changed (a session that closes after its response ended).
    #[tokio::test(start_paused = true)]
    async fn a_watch_applies_to_its_request_only() {
        let state = Arc::new(ConnState::default());
        let stall = stall_of(&state);
        stall.start(WRITE_TIMEOUT);
        let _ = state.next_request(true);
        let unwatched = state.watch();
        for change in [WriteStall::wind_down, WriteStall::cap_send_buffer, WriteStall::finished] {
            change(&stall);
        }
        stall.live_stream(false);
        stall.start(WRITE_TIMEOUT);
        assert_eq!(unwatched, state.watch());
        assert_eq!(None, state.watch().write_timeout());
        let current = stall_of(&state);
        current.start(WRITE_TIMEOUT);
        assert_eq!(Some(WRITE_TIMEOUT), state.watch().write_timeout());
    }

    /// Pins D-202: progress is what the socket takes. A client that reads one
    /// byte every 14 s, under the 15 s stall limit, keeps a writer that
    /// always has more to write than it takes; the stall timer stops at each
    /// byte taken, so none is left once the writer is done.
    #[tokio::test(start_paused = true)]
    async fn deviation_d202_a_client_that_takes_a_byte_within_each_stall_limit_is_kept() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let (mut socket, mut client, stall) = watched_socket(WRITE_TIMEOUT);
        let reader = tokio::spawn(async move {
            let mut read = Vec::new();
            let mut byte = [0u8; 1];
            while client.read(&mut byte).await.expect("open") == 1 {
                read.push(byte[0]);
                tokio::time::sleep(WRITE_TIMEOUT * STALL_WRITE_TIMEOUTS - Duration::from_secs(1)).await;
            }
            read
        });
        let data = vec![b'x'; 64 + 8];
        socket.write_all(&data).await.expect("the client keeps reading");
        assert!(socket.stall.is_none(), "no timer once the socket took the last write");
        socket.shutdown().await.unwrap();
        drop(socket);
        assert_eq!(data, reader.await.unwrap());
        assert!(!stall.stalled());
    }

    /// D-202 applies to stream responses only: a connection that serves none
    /// (or no longer does: the next request clears the watch) has no write
    /// timeout and holds no timer.
    #[tokio::test(start_paused = true)]
    async fn writes_of_other_responses_wait_without_a_timer() {
        use tokio::io::AsyncWriteExt as _;
        let state = Arc::new(ConnState::default());
        let (_client, server) = tokio::io::duplex(64);
        stall_of(&state).start(WRITE_TIMEOUT);
        let _ = state.next_request(true);
        let mut socket = WatchedSocket::new(server, state);
        socket.write_all(&[b'a'; 64]).await.unwrap();
        let blocked = tokio::time::timeout(Duration::from_secs(60), socket.write_all(b"b")).await;
        assert!(blocked.is_err(), "the write waits for the client");
        assert!(socket.stall.is_none());
    }

    /// D-202: the send buffer of a socket whose response capped it is
    /// [`STREAM_SEND_BUFFER`] from the next write on, also when the handler
    /// finished the response before that write, and also when it was smaller
    /// (it does not grow while the client takes a bulk of data); the next
    /// request gets a larger size back (on Linux, at most what a size set may
    /// be). Other sockets, those of stream responses not capped included,
    /// keep theirs.
    #[tokio::test]
    async fn a_live_stream_caps_the_socket_send_buffer_until_the_request_ends() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        const SMALL: usize = 16 * 1024;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        for (small, capped, finished) in
            [(false, false, false), (false, true, false), (false, true, true), (true, true, false)]
        {
            let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
            let reader = tokio::spawn(async move {
                let mut buf = vec![0u8; 64 * 1024];
                while client.read(&mut buf).await.is_ok_and(|n| n > 0) {}
            });
            let (tcp, _) = listener.accept().await.unwrap();
            if small {
                tcp.set_send_buffer(SMALL);
            }
            // Smaller than the cap also with a normal MSS on Linux.
            let before = tcp.send_buffer().unwrap();
            assert!(!small || before < STREAM_SEND_BUFFER, "send buffer before: {before}");
            let state = Arc::new(ConnState::default());
            let stall = stall_of(&state);
            stall.start(WRITE_TIMEOUT);
            if capped {
                stall.cap_send_buffer();
            }
            if finished {
                stall.finished();
            }
            let mut socket = WatchedSocket::new(tcp, state.clone());
            socket.write_all(&vec![b'x'; 1024 * 1024]).await.unwrap();
            let after = socket.io.send_buffer().unwrap();
            if capped {
                assert_eq!(STREAM_SEND_BUFFER, after, "small: {small}");
            } else {
                // Linux may have grown it.
                assert!(after >= before, "{after} of {before}");
            }
            let _ = state.next_request(true);
            socket.write_all(b"y").await.unwrap();
            let next = socket.io.send_buffer().unwrap();
            if !capped {
                assert!(next >= before, "{next} of {before}");
            } else if before <= STREAM_SEND_BUFFER {
                assert_eq!(STREAM_SEND_BUFFER, next, "a smaller size is not given back");
            } else if cfg!(target_os = "linux") {
                assert!(next > STREAM_SEND_BUFFER && next <= before, "{next} of {before}");
            } else {
                assert_eq!(before, next);
            }
            drop(socket);
            reader.await.unwrap();
        }
    }
}
