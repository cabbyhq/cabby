//! Reads a client's WebSocket messages (RFC 6455).
//!
//! [`FrameReader`] reads the socket into one buffer, cuts it into frames and puts
//! fragmented messages together. Its checks, and the texts of its errors, are those
//! gorilla/websocket makes while reading (`advanceFrame`): `RSV1 set`, `bad opcode 3`,
//! `len > 125 for control`, `FIN not set on control`, `data before FIN`, `continuation
//! after FIN`, `bad MASK` (joined by `, ` when a header has several), `bad close code
//! N`, `invalid utf8 payload in close frame`. It also refuses, like the tungstenite
//! reader before it, text that is not UTF-8 (D-021), as soon as a fragment shows it, and
//! a message over the limit, as soon as the header that takes it there is read. Frames
//! are judged in the order they come, and nothing is looked at after a close frame.
//!
//! # Memory
//!
//! An idle connection holds a buffer of `ws.read_buffer_size` bytes (1 KiB by default).
//!
//! * A buffer grows only as the bytes of a frame arrive, at most fourfold at a time and
//!   never past the frame's end, so a header that announces a large frame reserves
//!   nothing by itself.
//! * A message that fills a large buffer takes the buffer along, without a copy; the
//!   next read starts with a new one. Otherwise a message is copied out of the buffer,
//!   which stays with the connection.
//! * An empty buffer of more than [`KEPT_SIZES`] times `ws.read_buffer_size` is given
//!   back, so a connection that received a large message once costs no more than
//!   another one.
//!
//! # Cancellation
//!
//! [`FrameReader::poll_next`] keeps everything in the reader: a caller may stop polling
//! at any time and go on later (`select!`, or one look between two batches).

use std::future::Future;
use std::io;
use std::ops::Range;
use std::pin::pin;
use std::str::Utf8Error;
use std::task::{Context, Poll, ready};

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt};

use super::connection::CLOSE_NO_STATUS_RECEIVED;

pub(super) const OP_CONTINUATION: u8 = 0;
pub(super) const OP_TEXT: u8 = 1;
pub(super) const OP_BINARY: u8 = 2;
pub(super) const OP_CLOSE: u8 = 8;
pub(super) const OP_PING: u8 = 9;
pub(super) const OP_PONG: u8 = 10;

/// FIN, in the first byte of a frame.
pub(super) const FIN: u8 = 0x80;

/// MASK, in the second byte of a frame.
const MASK: u8 = 0x80;

/// An empty buffer is kept up to this many times the configured size.
const KEPT_SIZES: usize = 4;

/// How a connection's messages are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadLimits {
    /// The size of an idle connection's buffer.
    pub buffer_size: usize,
    /// The largest message (and frame) accepted; `usize::MAX`: no limit.
    pub max_message_size: usize,
}

/// What a client sent: a message, or a control frame between two of them.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Incoming {
    Text(Bytes),
    Binary(Bytes),
    Ping(Bytes),
    Pong(Bytes),
}

/// Why there is nothing more to read.
#[derive(Debug)]
pub(super) enum ReadEnd {
    /// The client's close frame: its code (1005 without one) and reason.
    Closed {
        code: u16,
        reason: String,
    },
    /// A frame the protocol does not allow, with gorilla's text.
    Protocol(String),
    /// A message over the limit.
    TooLong,
    /// A text message that is not UTF-8.
    InvalidText(Utf8Error),
    /// The stream ended without a close frame.
    Eof,
    Io(io::Error),
}

/// A complete frame in the buffer.
struct Frame {
    opcode: u8,
    fin: bool,
    /// Where its payload is, unmasked.
    payload: Range<usize>,
}

/// A message whose last fragment has not come yet.
#[derive(Default)]
struct Fragments {
    text: bool,
    data: BytesMut,
    /// How many bytes of a text are known to be UTF-8.
    valid: usize,
}

/// The reading side of a connection (see the module docs).
pub(crate) struct FrameReader {
    buf: BytesMut,
    /// Where the next frame starts in `buf`.
    start: usize,
    /// How many bytes of the next frame the reader needs to go on.
    need: usize,
    /// Boxed: most clients never send one.
    fragments: Option<Box<Fragments>>,
    limits: ReadLimits,
}

impl FrameReader {
    /// Reads what follows the handshake; `read` was read with it.
    pub(crate) fn new(read: &[u8], limits: ReadLimits) -> Self {
        // A frame larger than the address space is none, whatever the limit.
        let max_message_size = limits.max_message_size.min(isize::MAX as usize / 2);
        let limits = ReadLimits { buffer_size: limits.buffer_size.max(1), max_message_size };
        Self { buf: BytesMut::from(read), start: 0, need: 2, fragments: None, limits }
    }

    /// The client's next message or control frame, read from `io` if the buffer
    /// does not have it. Nothing may be read after an error.
    pub(super) fn poll_next<R>(&mut self, io: &mut R, cx: &mut Context<'_>) -> Poll<Result<Incoming, ReadEnd>>
    where
        R: AsyncRead + Unpin,
    {
        loop {
            if let Some(incoming) = self.next_buffered()? {
                return Poll::Ready(Ok(incoming));
            }
            self.make_room();
            match ready!(pin!(io.read_buf(&mut self.buf)).poll(cx)) {
                Ok(0) => return Poll::Ready(Err(ReadEnd::Eof)),
                Ok(_) => {}
                Err(e) => return Poll::Ready(Err(ReadEnd::Io(e))),
            }
        }
    }

    /// The next message or control frame in the buffer.
    fn next_buffered(&mut self) -> Result<Option<Incoming>, ReadEnd> {
        while let Some(Frame { opcode, fin, payload }) = self.next_frame()? {
            return Ok(Some(match opcode {
                OP_PING => Incoming::Ping(self.take(payload)),
                OP_PONG => Incoming::Pong(self.take(payload)),
                OP_CLOSE => return Err(check_close(&self.buf[payload])),
                _ if fin && opcode != OP_CONTINUATION => {
                    if opcode == OP_TEXT {
                        std::str::from_utf8(&self.buf[payload.clone()]).map_err(ReadEnd::InvalidText)?;
                        Incoming::Text(self.take(payload))
                    } else {
                        Incoming::Binary(self.take(payload))
                    }
                }
                _ => match self.add_fragment(opcode, fin, payload)? {
                    Some(message) => message,
                    None => continue,
                },
            }));
        }
        Ok(None)
    }

    /// The next frame, once all of it is in the buffer. Until then nothing changes but
    /// `need`: the header, at most 14 bytes, is looked at again after the next read.
    fn next_frame(&mut self) -> Result<Option<Frame>, ReadEnd> {
        let bytes = &self.buf[self.start..];
        self.need = 2;
        let [b0, b1, ..] = *bytes else { return Ok(None) };
        self.check_start(b0, b1)?;

        let extended = match b1 & !MASK {
            126 => 2,
            127 => 8,
            _ => 0,
        };
        let header = 2 + extended + 4;
        self.need = header;
        let Some((head, _)) = bytes.split_at_checked(header) else { return Ok(None) };
        let (len, mask) = head[2..].split_at(extended);
        // Nonminimal extended lengths are accepted, matching gorilla/websocket.
        let len = match extended {
            0 => u64::from(b1 & !MASK),
            _ => len.iter().fold(0, |n, b| n << 8 | u64::from(*b)),
        };
        let mask = [mask[0], mask[1], mask[2], mask[3]];

        let opcode = b0 & 0x0f;
        let len = if matches!(opcode, OP_CLOSE | OP_PING | OP_PONG) {
            // `check_start` already verified `len <= 125` for control frames;
            // `max_message_size` applies to data and continuation frames only.
            len as usize
        } else {
            let before = match &self.fragments {
                Some(fragments) if opcode == OP_CONTINUATION => fragments.data.len(),
                _ => 0,
            };
            let Some(len) = usize::try_from(len).ok().filter(|len| *len <= self.limits.max_message_size - before)
            else {
                return Err(ReadEnd::TooLong);
            };
            len
        };
        self.need = header + len;
        if bytes.len() < self.need {
            return Ok(None);
        }
        let payload = self.start + header..self.start + self.need;
        unmask(&mut self.buf[payload.clone()], mask);
        Ok(Some(Frame { opcode, fin: b0 & FIN != 0, payload }))
    }

    /// gorilla's checks of a frame's first two bytes.
    fn check_start(&self, b0: u8, b1: u8) -> Result<(), ReadEnd> {
        let opcode = b0 & 0x0f;
        let in_message = self.fragments.is_some();
        let mut errors = Vec::new();
        for (bit, name) in [(0x40, "RSV1 set"), (0x20, "RSV2 set"), (0x10, "RSV3 set")] {
            if b0 & bit != 0 {
                errors.push(name.to_owned());
            }
        }
        match opcode {
            OP_CLOSE | OP_PING | OP_PONG => {
                if b1 & !MASK > 125 {
                    errors.push("len > 125 for control".to_owned());
                }
                if b0 & FIN == 0 {
                    errors.push("FIN not set on control".to_owned());
                }
            }
            OP_TEXT | OP_BINARY if in_message => errors.push("data before FIN".to_owned()),
            OP_CONTINUATION if !in_message => errors.push("continuation after FIN".to_owned()),
            OP_TEXT | OP_BINARY | OP_CONTINUATION => {}
            _ => errors.push(format!("bad opcode {opcode}")),
        }
        if b1 & MASK == 0 {
            errors.push("bad MASK".to_owned());
        }
        if errors.is_empty() { Ok(()) } else { Err(ReadEnd::Protocol(errors.join(", "))) }
    }

    /// Adds a fragment to its message, which is returned once it is complete.
    fn add_fragment(&mut self, opcode: u8, fin: bool, payload: Range<usize>) -> Result<Option<Incoming>, ReadEnd> {
        let fragments = self.fragments.get_or_insert_default();
        fragments.text |= opcode == OP_TEXT;
        fragments.data.extend_from_slice(&self.buf[payload.clone()]);
        if fragments.text {
            match std::str::from_utf8(&fragments.data[fragments.valid..]) {
                Ok(_) => fragments.valid = fragments.data.len(),
                // A character cut between two fragments is none in the last one.
                Err(e) if fin || e.error_len().is_some() => return Err(ReadEnd::InvalidText(e)),
                Err(e) => fragments.valid += e.valid_up_to(),
            }
        }
        self.consume(payload.end);
        if !fin {
            return Ok(None);
        }
        Ok(self.fragments.take().map(|message| {
            let data = message.data.freeze();
            if message.text { Incoming::Text(data) } else { Incoming::Binary(data) }
        }))
    }

    /// The bytes at `payload`, the end of a frame, which is consumed.
    fn take(&mut self, payload: Range<usize>) -> Bytes {
        let fills = payload.len() >= self.buf.capacity() / 2;
        if payload.end == self.buf.len() && fills && self.buf.capacity() > self.kept_capacity() {
            let mut buf = std::mem::take(&mut self.buf);
            self.start = 0;
            buf.advance(payload.start);
            return buf.freeze();
        }
        let bytes = Bytes::copy_from_slice(&self.buf[payload.clone()]);
        self.consume(payload.end);
        bytes
    }

    /// What precedes `end` in the buffer has been used.
    fn consume(&mut self, end: usize) {
        self.start = end;
        if end < self.buf.len() {
            return;
        }
        self.start = 0;
        if self.buf.capacity() > self.kept_capacity() {
            self.buf = BytesMut::new();
        } else {
            self.buf.clear();
        }
    }

    fn kept_capacity(&self) -> usize {
        self.limits.buffer_size.saturating_mul(KEPT_SIZES)
    }

    /// Makes room to read more of a frame that needs `need` bytes (see the module
    /// docs).
    fn make_room(&mut self) {
        let have = self.buf.len() - self.start;
        // Read into existing spare room before growing: growing on every read
        // would copy what has arrived of a large frame each time.
        if self.start == 0 && self.buf.len() < self.buf.capacity() && self.buf.capacity() >= self.limits.buffer_size {
            return;
        }
        let size = self.need.min(have.saturating_mul(4)).max(self.limits.buffer_size);
        if self.buf.capacity() - self.start >= size {
            return;
        }
        if self.buf.capacity() >= size {
            self.buf.copy_within(self.start.., 0);
            self.buf.truncate(have);
        } else {
            // Not `reserve`, which may double the buffer and remembers its size.
            let mut buf = BytesMut::with_capacity(size);
            buf.extend_from_slice(&self.buf[self.start..]);
            self.buf = buf;
        }
        self.start = 0;
    }

    /// The bytes allocated for reading.
    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.buf.capacity() + self.fragments.as_ref().map_or(0, |f| f.data.capacity())
    }
}

/// gorilla's checks of a close frame's payload (matches gorilla/websocket 1.5.3:
/// a 1-byte payload is treated as empty and invalid UTF-8 closes with 1002).
fn check_close(payload: &[u8]) -> ReadEnd {
    // A payload of one byte is read as none.
    let [a, b, reason @ ..] = payload else {
        return ReadEnd::Closed { code: CLOSE_NO_STATUS_RECEIVED as u16, reason: String::new() };
    };
    let code = u16::from_be_bytes([*a, *b]);
    if !matches!(code, 1000..=1003 | 1007..=1013 | 3000..=4999) {
        return ReadEnd::Protocol(format!("bad close code {code}"));
    }
    match std::str::from_utf8(reason) {
        Ok(reason) => ReadEnd::Closed { code, reason: reason.to_owned() },
        Err(_) => ReadEnd::Protocol("invalid utf8 payload in close frame".to_owned()),
    }
}

/// Unmasks a payload (masking is its own inverse), eight bytes at a time, which the
/// compiler turns into vector instructions.
fn unmask(payload: &mut [u8], mask: [u8; 4]) {
    let [a, b, c, d] = mask;
    let wide = u64::from_ne_bytes([a, b, c, d, a, b, c, d]);
    let (chunks, rest) = payload.as_chunks_mut::<8>();
    for chunk in chunks {
        *chunk = (u64::from_ne_bytes(*chunk) ^ wide).to_ne_bytes();
    }
    for (byte, key) in rest.iter_mut().zip(mask.into_iter().cycle()) {
        *byte ^= key;
    }
}

/// Reading client bytes without a network, for the fuzz harness.
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) mod fuzzing {
    use std::collections::VecDeque;
    use std::pin::Pin;

    use tokio::io::ReadBuf;

    use super::*;

    /// An in-memory socket: reads hand out the input in the given chunks (cut
    /// further to the reader's buffer).
    pub(crate) struct Chunks(VecDeque<Vec<u8>>);

    impl Chunks {
        pub(crate) fn new(chunks: Vec<Vec<u8>>) -> Self {
            Self(chunks.into_iter().filter(|c| !c.is_empty()).collect())
        }
    }

    impl AsyncRead for Chunks {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            if let Some(front) = self.0.front_mut() {
                let n = front.len().min(buf.remaining());
                buf.put_slice(&front[..n]);
                front.drain(..n);
                if front.is_empty() {
                    self.0.pop_front();
                }
            }
            Poll::Ready(Ok(()))
        }
    }

    /// What cutting bytes into frames gives: the bytes read before the error, the
    /// protocol error and the close frame received.
    pub(crate) type Scanned = (usize, Option<String>, Option<(u16, String)>);

    /// Adds `chunks` to a reader's buffer one after the other and cuts them into frames,
    /// until the end of the input or an error. Messages are not put together: neither
    /// their size nor their text counts.
    pub(crate) fn scan_reads(chunks: Vec<Vec<u8>>) -> Scanned {
        let mut reader = scanner();
        let mut delivered = 0;
        let mut close = None;
        for chunk in chunks {
            delivered += chunk.len();
            if close.is_some() {
                continue;
            }
            reader.buf.extend_from_slice(&chunk);
            match scan_frames(&mut reader) {
                Ok(()) => {}
                Err(ReadEnd::Closed { code, reason }) => close = Some((code, reason)),
                Err(ReadEnd::Protocol(e)) => return (delivered, Some(e), None),
                Err(end) => panic!("not an error of a frame: {end:?}"),
            }
        }
        (delivered, None, close)
    }

    /// [`scan_reads`] of one chunk: the error with the bytes before the offending
    /// frame, and the close frame received.
    pub(crate) type ScannedOnce = (Result<(), (usize, String)>, Option<(u16, String)>);

    /// Cuts `data` into frames in one call.
    pub(crate) fn scan_once(data: &[u8]) -> ScannedOnce {
        let mut reader = scanner();
        reader.buf.extend_from_slice(data);
        match scan_frames(&mut reader) {
            Ok(()) => (Ok(()), None),
            Err(ReadEnd::Closed { code, reason }) => (Ok(()), Some((code, reason))),
            Err(ReadEnd::Protocol(e)) => (Err((reader.start, e)), None),
            Err(end) => panic!("not an error of a frame: {end:?}"),
        }
    }

    fn scanner() -> FrameReader {
        FrameReader::new(&[], ReadLimits { buffer_size: 1024, max_message_size: usize::MAX })
    }

    /// Cuts what the buffer holds into frames.
    fn scan_frames(reader: &mut FrameReader) -> Result<(), ReadEnd> {
        loop {
            let frame = match reader.next_frame() {
                Ok(Some(frame)) => frame,
                // A length no computer has is waited for, as any other.
                Ok(None) | Err(ReadEnd::TooLong) => return Ok(()),
                Err(end) => return Err(end),
            };
            match frame.opcode {
                OP_CLOSE => return Err(check_close(&reader.buf[frame.payload])),
                OP_PING | OP_PONG => {}
                _ if frame.fin => reader.fragments = None,
                _ => {
                    reader.fragments.get_or_insert_default();
                }
            }
            // The start of each frame counts from the start of the input.
            reader.start = frame.payload.end;
        }
    }

    /// A message read: its opcode (1 text, 2 binary, 9 ping, 10 pong) and payload.
    pub(crate) type ReadMessage = (u8, Vec<u8>);

    /// Reads `chunks` as a server with `limits`: the messages up to the end, and how
    /// reading ended (the close frame, the error or `eof`).
    pub(crate) fn read_messages(chunks: Vec<Vec<u8>>, limits: ReadLimits) -> (Vec<ReadMessage>, String) {
        let mut io = Chunks::new(chunks);
        let mut reader = FrameReader::new(&[], limits);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut messages = Vec::new();
        loop {
            let Poll::Ready(next) = reader.poll_next(&mut io, &mut cx) else {
                panic!("a read from memory waited");
            };
            let (opcode, payload) = match next {
                Ok(Incoming::Text(payload)) => (OP_TEXT, payload),
                Ok(Incoming::Binary(payload)) => (OP_BINARY, payload),
                Ok(Incoming::Ping(payload)) => (OP_PING, payload),
                Ok(Incoming::Pong(payload)) => (OP_PONG, payload),
                Err(end) => {
                    let end = match end {
                        ReadEnd::Closed { code, reason } => format!("close {code} {reason:?}"),
                        ReadEnd::Protocol(e) => format!("websocket: {e}"),
                        ReadEnd::TooLong => "read limit exceeded".to_owned(),
                        ReadEnd::InvalidText(_) => "invalid UTF-8 in a text message".to_owned(),
                        ReadEnd::Eof => "eof".to_owned(),
                        ReadEnd::Io(e) => format!("io: {e}"),
                    };
                    return (messages, end);
                }
            };
            messages.push((opcode, payload.to_vec()));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::task::Waker;

    use tokio::io::ReadBuf;
    use tungstenite::protocol::Role;
    use tungstenite::protocol::frame::coding::{CloseCode, Data, OpCode};
    use tungstenite::protocol::frame::{CloseFrame, Frame as ClientFrame};
    use tungstenite::{Message, WebSocket};

    use super::fuzzing::{Chunks, read_messages};
    use super::*;

    const LIMITS: ReadLimits = ReadLimits { buffer_size: 1024, max_message_size: 65536 };

    /// A masked frame: `b0` is FIN, RSV and the opcode.
    fn frame(b0: u8, payload: &[u8]) -> Vec<u8> {
        let mask = [0x11, 0x92, 0x00, 0xff];
        let mut out = header(b0, payload.len() as u64);
        let start = out.len() - 4;
        out[start..].copy_from_slice(&mask);
        out.extend(payload.iter().zip(mask.into_iter().cycle()).map(|(b, m)| b ^ m));
        out
    }

    /// The header of a frame of `len` bytes masked with zeros.
    fn header(b0: u8, len: u64) -> Vec<u8> {
        let mut out = vec![b0];
        match len {
            0..=125 => out.push(MASK | len as u8),
            126..=0xffff => {
                out.push(MASK | 126);
                out.extend((len as u16).to_be_bytes());
            }
            _ => {
                out.push(MASK | 127);
                out.extend(len.to_be_bytes());
            }
        }
        out.extend([0; 4]);
        out
    }

    /// Payload bytes that differ from their neighbours (ASCII).
    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|i| b'a' + (i % 23) as u8).collect()
    }

    /// What is read from `data`, which must not depend on how it arrives.
    fn read_with(data: &[u8], limits: ReadLimits) -> (Vec<(u8, Vec<u8>)>, String) {
        let whole = read_messages(vec![data.to_vec()], limits);
        for size in [1, 2, 3, 7, 1000] {
            let chunks = data.chunks(size).map(<[u8]>::to_vec).collect();
            assert!(whole == read_messages(chunks, limits), "in chunks of {size}");
        }
        whole
    }

    fn read(data: &[u8]) -> (Vec<(u8, Vec<u8>)>, String) {
        read_with(data, LIMITS)
    }

    /// The next message of a reader over a socket that has it.
    fn next(reader: &mut FrameReader, io: &mut Chunks) -> Result<Incoming, ReadEnd> {
        match reader.poll_next(io, &mut Context::from_waker(Waker::noop())) {
            Poll::Ready(next) => next,
            Poll::Pending => panic!("a read from memory waited"),
        }
    }

    /// A connection that received one large message holds no more memory than before it.
    #[test]
    fn the_buffer_shrinks_back_after_a_large_message() {
        let large = payload(65536);
        let half = &large[..32768];
        let fragmented = [frame(OP_BINARY, half), frame(FIN, half)].concat();
        for (name, message) in [
            ("text", frame(FIN | OP_TEXT, &large)),
            ("binary", frame(FIN | OP_BINARY, &large)),
            ("fragments", fragmented),
        ] {
            // Read as from a socket, and with the start of the next message behind it.
            for (chunk, small) in [(1 << 20, 0), (1448, 0), (1 << 20, 3)] {
                let mut reader = FrameReader::new(&[], LIMITS);
                let next_message = frame(FIN | OP_TEXT, b"small");
                let first = [&message[..], &next_message[..small]].concat();
                let chunks = first.chunks(chunk).chain([&next_message[small..]]);
                let mut io = Chunks::new(chunks.map(<[u8]>::to_vec).collect());
                assert_eq!(0, reader.capacity(), "nothing before the first read");

                let Ok(Incoming::Text(got) | Incoming::Binary(got)) = next(&mut reader, &mut io) else {
                    panic!("{name}: a message")
                };
                assert_eq!(65536, got.len());
                assert!(got == if name == "fragments" { [half, half].concat() } else { large.clone() }, "{name}");
                assert!(got.is_unique(), "{name}: the message does not share the reader's buffer");

                assert!(matches!(next(&mut reader, &mut io), Ok(Incoming::Text(text)) if text == "small"), "{name}");
                // Waiting for a message, as an idle connection does.
                let waiting = reader.poll_next(&mut Silent, &mut Context::from_waker(Waker::noop()));
                assert!(waiting.is_pending());
                assert_eq!(LIMITS.buffer_size, reader.capacity(), "{name} in reads of {chunk}, {small} behind it");
            }
        }
    }

    /// A socket with nothing to read.
    struct Silent;

    impl AsyncRead for Silent {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    /// A buffer that is not much larger than configured is kept, so messages of a few
    /// times that size do not allocate it each time.
    #[test]
    fn a_buffer_up_to_four_times_its_size_is_kept() {
        let mut reader = FrameReader::new(&[], LIMITS);
        for (len, kept) in [(10, 1024), (2000, 2008), (100, 2008), (4088, 4096), (4089, 1024), (10, 1024)] {
            let mut io = Chunks::new(vec![frame(FIN | OP_BINARY, &payload(len))]);
            assert!(matches!(next(&mut reader, &mut io), Ok(Incoming::Binary(got)) if got.len() == len));
            assert!(reader.poll_next(&mut Silent, &mut Context::from_waker(Waker::noop())).is_pending());
            assert_eq!(kept, reader.capacity(), "after {len} bytes");
        }
    }

    /// Memory follows the bytes a client sends, not the length it announces.
    #[test]
    fn an_announced_length_reserves_nothing() {
        let limits = ReadLimits { max_message_size: usize::MAX, ..LIMITS };
        let lengths: &[u64] = &[
            1 << 20,
            #[cfg(target_pointer_width = "64")]
            (1 << 40),
        ];
        for &len in lengths {
            let mut reader = FrameReader::new(&[], limits);
            let mut sent = header(FIN | OP_BINARY, len);
            let mut waiting = |bytes: Vec<u8>| {
                let mut io = tokio::io::join(Chunks::new(vec![bytes]).chain(Silent), tokio::io::sink());
                assert!(reader.poll_next(&mut io, &mut Context::from_waker(Waker::noop())).is_pending());
                reader.capacity()
            };
            assert_eq!(1024, waiting(sent.clone()));
            for _ in 0..20 {
                sent.extend([0; 1000]);
                let capacity = waiting(vec![0; 1000]);
                assert!(capacity <= 4 * sent.len(), "{capacity} bytes for {} sent", sent.len());
            }
        }
    }

    /// Reading a large frame in small TCP segments (or single bytes) grows the
    /// buffer geometrically instead of reallocating on every read.
    #[test]
    fn large_frame_in_small_chunks_reallocates_logarithmically() {
        let data = payload(64 * 1024);
        let wire = frame(FIN | OP_BINARY, &data);
        for chunk_size in [1, 1448] {
            let mut reader = FrameReader::new(&[], LIMITS);
            let mut io = Chunks::new(wire.chunks(chunk_size).map(|c| c.to_vec()).collect());
            let mut last_ptr = reader.buf.as_ptr();
            let mut reallocs = 0usize;
            let mut cx = Context::from_waker(Waker::noop());
            loop {
                match reader.poll_next(&mut io, &mut cx) {
                    Poll::Pending => {
                        let ptr = reader.buf.as_ptr();
                        if ptr != last_ptr {
                            reallocs += 1;
                            last_ptr = ptr;
                        }
                    }
                    Poll::Ready(Ok(Incoming::Binary(got))) => {
                        assert_eq!(data, got);
                        break;
                    }
                    Poll::Ready(other) => panic!("unexpected result: {other:?}"),
                }
            }
            assert!(reallocs <= 8, "chunk_size={chunk_size} triggered {reallocs} reallocations");
        }
    }

    /// The limit applies to a frame, and to the fragments of a message together, control
    /// frames between them aside. It is found in the header.
    #[test]
    fn messages_over_the_limit_are_refused_at_their_header() {
        let limits = ReadLimits { max_message_size: 1000, ..LIMITS };
        let too_long = "read limit exceeded".to_owned();
        let full = payload(1000);
        let ping = frame(FIN | OP_PING, b"p");
        let fragments = [frame(OP_BINARY, &full[..600]), ping.clone(), frame(FIN, &full[600..])].concat();

        assert_eq!((vec![(2, full.clone())], "eof".into()), read_with(&frame(FIN | OP_BINARY, &full), limits));
        assert_eq!((vec![(9, b"p".to_vec()), (2, full.clone())], "eof".into()), read_with(&fragments, limits));
        // Control frames keep their independent 125-byte RFC limit even under a tiny max_message_size.
        let tiny = ReadLimits { max_message_size: 2, ..LIMITS };
        assert_eq!((vec![(9, b"ping".to_vec())], "eof".into()), read_with(&frame(FIN | OP_PING, b"ping"), tiny));
        for over in [1001, 65535, 65536, 1 << 32, 1 << 63, u64::MAX] {
            assert_eq!((vec![], too_long.clone()), read_with(&header(FIN | OP_BINARY, over), limits), "{over}");
        }
        let over = [frame(OP_BINARY, &full[..600]), ping, header(0, 401)].concat();
        assert_eq!((vec![(9, b"p".to_vec())], too_long.clone()), read_with(&over, limits));

        // Without a limit, a length that no computer has is still none.
        let unlimited = ReadLimits { max_message_size: usize::MAX, ..LIMITS };
        assert_eq!((vec![], too_long.clone()), read_with(&header(FIN | OP_BINARY, u64::MAX), unlimited));
        let wrapping = [frame(OP_BINARY, b"abc"), header(FIN, u64::MAX - 1)].concat();
        assert_eq!((vec![], too_long), read_with(&wrapping, unlimited));
        let large = payload(200_000);
        assert!((vec![(2, large.clone())], "eof".into()) == read_with(&frame(FIN | OP_BINARY, &large), unlimited));
    }

    /// Control frames come between the fragments of a message; every fragment may be
    /// empty.
    #[test]
    fn fragments_are_put_together_around_control_frames() {
        let data = [
            frame(OP_TEXT, b"one "),
            frame(FIN | OP_PING, b"ping"),
            frame(OP_CONTINUATION, b""),
            frame(OP_CONTINUATION, b"two "),
            frame(FIN | OP_PONG, b""),
            frame(FIN | OP_CONTINUATION, b"three"),
            frame(OP_BINARY, b""),
            frame(FIN | OP_CONTINUATION, b""),
            frame(FIN | OP_TEXT, b"whole"),
            frame(FIN | OP_CLOSE, b"\x03\xe9going"),
            frame(FIN | OP_TEXT, b"after the close frame"),
        ]
        .concat();
        let messages = vec![
            (9, b"ping".to_vec()),
            (10, vec![]),
            (1, b"one two three".to_vec()),
            (2, vec![]),
            (1, b"whole".to_vec()),
        ];
        assert_eq!((messages, "close 1001 \"going\"".into()), read(&data));
    }

    /// Text must be UTF-8 as a whole: a character may be cut between fragments. What can
    /// no longer be UTF-8 fails with the fragment that shows it.
    #[test]
    fn text_is_checked_across_fragments() {
        let text = "κόσμε 🦀".as_bytes();
        let invalid = "invalid UTF-8 in a text message";
        for at in 0..=text.len() {
            let data = [frame(OP_TEXT, &text[..at]), frame(FIN, &text[at..])].concat();
            assert_eq!((vec![(1, text.to_vec())], "eof".to_owned()), read(&data), "cut at {at}");
        }
        for (name, data) in [
            ("a bad byte", frame(FIN | OP_TEXT, b"\xce\xba\xff")),
            ("a surrogate", frame(FIN | OP_TEXT, b"\xed\xa0\x80")),
            ("a cut character", frame(FIN | OP_TEXT, b"ab\xf0\x9f")),
            ("a cut character, in fragments", [frame(OP_TEXT, b"ab\xf0"), frame(FIN, b"\x9f")].concat()),
            ("a character not continued", [frame(OP_TEXT, b"ab\xf0"), frame(0, b"ab")].concat()),
            ("a bad fragment that is not the last", frame(OP_TEXT, b"ab\xff")),
        ] {
            assert_eq!((vec![], invalid.to_owned()), read(&data), "{name}");
        }
        assert_eq!((vec![], "eof".to_owned()), read(&frame(OP_TEXT, b"ab\xf0")), "it may go on");
        assert_eq!((vec![(2, vec![0xff])], "eof".to_owned()), read(&frame(FIN | OP_BINARY, b"\xff")));
    }

    /// The first two bytes of a frame decide, before its length and payload arrive.
    #[test]
    fn protocol_errors_are_gorillas() {
        for (data, error) in [
            (vec![0xc1, 0x80], "RSV1 set"),
            (vec![0xf1, 0x00], "RSV1 set, RSV2 set, RSV3 set, bad MASK"),
            (vec![0x83, 0x80], "bad opcode 3"),
            (vec![0x8b, 0x80], "bad opcode 11"),
            (vec![0x80, 0x80], "continuation after FIN"),
            (vec![0x89, 0xfe], "len > 125 for control"),
            (vec![0x08, 0x80], "FIN not set on control"),
            ([frame(OP_TEXT, b"a"), vec![0x82, 0x80]].concat(), "data before FIN"),
            (frame(FIN | OP_CLOSE, b"\x03\xec"), "bad close code 1004"),
            (frame(FIN | OP_CLOSE, b"\x0b\xb7\xff"), "bad close code 2999"),
            (frame(FIN | OP_CLOSE, b"\x03\xe8\xff"), "invalid utf8 payload in close frame"),
        ] {
            assert_eq!((vec![], format!("websocket: {error}")), read(&data));
        }
        assert_eq!((vec![], "close 1005 \"\"".to_owned()), read(&frame(FIN | OP_CLOSE, b"")));
        assert_eq!((vec![], "close 1005 \"\"".to_owned()), read(&frame(FIN | OP_CLOSE, b"\x03")), "half a code");
    }

    /// Every length around the steps of eight bytes and of the length's encoding.
    #[test]
    fn payloads_are_unmasked_whatever_their_length() {
        for len in (0..40).chain([125, 126, 127, 1023, 65535, 65536]) {
            let payload = payload(len);
            assert!((vec![(2, payload.clone())], "eof".into()) == read(&frame(FIN | OP_BINARY, &payload)), "{len}");
        }
    }

    /// Frames a client sends with its handshake are read first.
    #[test]
    fn bytes_read_with_the_handshake_come_first() {
        let data = [frame(FIN | OP_TEXT, b"one"), frame(FIN | OP_TEXT, b"two")].concat();
        for at in 0..=data.len() {
            let mut reader = FrameReader::new(&data[..at], LIMITS);
            let mut io = Chunks::new(vec![data[at..].to_vec()]);
            for text in ["one", "two"] {
                assert!(matches!(next(&mut reader, &mut io), Ok(Incoming::Text(got)) if got == text), "{at} bytes");
            }
            assert!(matches!(next(&mut reader, &mut io), Err(ReadEnd::Eof)));
        }
    }

    /// The frames of a tungstenite client, in random order and cut at random, are read as
    /// it meant them.
    #[test]
    fn a_tungstenite_client_is_understood() {
        let mut random = 11u64;
        let mut below = |n: u64| {
            random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            ((random >> 33) % n) as usize
        };
        for _ in 0..300 {
            // It masks each frame with a random key.
            let mut client = WebSocket::from_raw_socket(io::Cursor::new(Vec::new()), Role::Client, None);
            let mut send = |frame: ClientFrame| client.send(Message::Frame(frame)).unwrap();
            let mut expected = Vec::new();
            for _ in 0..below(6) {
                let message = payload([0, 5, 125, 126, 2000, 9000][below(6)]);
                let (data, opcode) = if below(2) == 0 { (Data::Text, OP_TEXT) } else { (Data::Binary, OP_BINARY) };
                let cut = below(message.len() as u64 + 1);
                if below(2) == 0 {
                    send(ClientFrame::message(message[..cut].to_vec(), OpCode::Data(data), false));
                    if below(2) == 0 {
                        send(ClientFrame::ping(vec![7; 3]));
                        expected.push((OP_PING, vec![7; 3]));
                    }
                    let last = OpCode::Data(Data::Continue);
                    send(ClientFrame::message(message[cut..].to_vec(), last, true));
                } else {
                    send(ClientFrame::message(message.clone(), OpCode::Data(data), true));
                }
                expected.push((opcode, message));
            }
            let close = CloseFrame { code: CloseCode::Away, reason: "bye".into() };
            send(ClientFrame::close(Some(close)));
            let bytes = client.into_inner().into_inner();

            let mut chunks = Vec::new();
            let mut rest = &bytes[..];
            while !rest.is_empty() {
                let (chunk, after) = rest.split_at((1 + below(3000)).min(rest.len()));
                chunks.push(chunk.to_vec());
                rest = after;
            }
            assert!((expected, "close 1001 \"bye\"".to_owned()) == read_messages(chunks, LIMITS));
        }
    }

    #[test]
    fn an_idle_reader_is_small() {
        assert!(size_of::<FrameReader>() <= 80, "{}", size_of::<FrameReader>());
    }
}
