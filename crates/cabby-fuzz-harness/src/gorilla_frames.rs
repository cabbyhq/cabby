//! `fuzz_gorilla_frames`: the input is what a client sends after the
//! handshake (masked frames). It is read whole, one byte at a time and cut in
//! chunks of 1 to 23 bytes (sizes taken from the input): the frame checks and
//! the messages read must not depend on how the bytes arrive.

use cabby_server::fuzzing::{read_websocket, scan_frames, scan_frames_once};

/// The `[ws] max_message_size` default.
const MAX_MESSAGE_SIZE: usize = 65536;

/// Above this, reading one byte at a time is left to the scanner alone.
const BYTEWISE_WEBSOCKET_LIMIT: usize = 16 * 1024;

/// The close codes gorilla/websocket accepts from a client.
fn valid_close_code(code: u16) -> bool {
    matches!(code, 1000..=1003 | 1007..=1013 | 3000..=4999)
}

pub(crate) fn run(data: &[u8]) {
    if data.is_empty() {
        return;
    }
    let whole = vec![data.to_vec()];
    let bytewise: Vec<Vec<u8>> = data.chunks(1).map(<[u8]>::to_vec).collect();
    let split = split(data);

    // The scanner alone.
    let (once, once_close) = scan_frames_once(data);
    let once_error = once.as_ref().err().map(|(_, e)| e.clone());
    for (name, chunks) in [("whole", &whole), ("bytewise", &bytewise), ("split", &split)] {
        let scan = scan_frames(chunks.clone());
        assert_eq!(once_error, scan.error, "{name}: the protocol error depends on the chunks");
        assert_eq!(once_close, scan.close, "{name}: the close frame depends on the chunks");
        match &once {
            Ok(()) => assert_eq!(data.len(), scan.delivered, "{name}: bytes held back without an error"),
            Err((keep, _)) => assert!(
                *keep <= scan.delivered && scan.delivered <= data.len(),
                "{name}: {} bytes passed on, the offending frame starts at {keep}",
                scan.delivered
            ),
        }
    }
    if let Some((code, text)) = &once_close {
        assert!(*code == 1005 && text.is_empty() || valid_close_code(*code), "close code {code} accepted");
        assert!(text.len() <= 123, "a close text of {} bytes", text.len());
    }
    if let Some(code) = once_error.as_deref().and_then(|e| e.strip_prefix("bad close code ")) {
        let code: u16 = code.parse().expect("a close code");
        assert!(!valid_close_code(code), "close code {code} refused");
    }

    // The scanner under tungstenite, as the WebSocket endpoint reads.
    let max = i64::try_from(MAX_MESSAGE_SIZE).expect("fits");
    let read = read_websocket(whole, max);
    for (opcode, payload) in &read.messages {
        let limit = if *opcode >= 8 { 125 } else { MAX_MESSAGE_SIZE };
        assert!(payload.len() <= limit, "opcode {opcode}: a payload of {} bytes", payload.len());
    }
    assert_eq!(read, read_websocket(split, max), "the messages read depend on the chunks");
    if data.len() <= BYTEWISE_WEBSOCKET_LIMIT {
        assert_eq!(read, read_websocket(bytewise, max), "the messages read byte by byte differ");
    }
}

/// `data` cut in chunks of 1 to 23 bytes, the sizes taken from the data.
fn split(data: &[u8]) -> Vec<Vec<u8>> {
    let mut chunks = Vec::new();
    let mut at = 0;
    let mut i = 0;
    while at < data.len() {
        let size = usize::from(data[i % data.len()] % 23) + 1;
        let end = (at + size).min(data.len());
        chunks.push(data[at..end].to_vec());
        at = end;
        i += 1;
    }
    chunks
}
