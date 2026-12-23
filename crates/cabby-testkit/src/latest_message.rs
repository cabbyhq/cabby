//! The last message of a stream (`Broker::latest_message`, D-252): the same
//! cases on every broker whose history several nodes share (Cabby only).

use std::time::{Duration, Instant};

use cabby_core::broker::Broker;
use cabby_core::common::{StreamMessage, StreamMessageMetadata};

fn message(stream: &str, data: &str) -> StreamMessage {
    StreamMessage { stream: stream.into(), data: data.into(), ..Default::default() }
}

/// `reader`, another node on the store of `writer` that has not subscribed to
/// `stream`, reads the newest message stored, alone, with its position: not a
/// transient one, nor one of another stream. It is the last one of the history
/// a subscriber gets.
pub fn newest_without_a_subscription(writer: &dyn Broker, reader: &dyn Broker, stream: &str) {
    assert_eq!(Ok(None), reader.latest_message(stream), "nothing was ever sent");
    let other = format!("{stream}-other");
    for (stream, data) in [(stream, "a"), (stream, "b"), (stream, "c"), (&other, "x")] {
        writer.handle_broadcast(&message(stream, data)).expect("broadcast");
    }
    let meta = Some(StreamMessageMetadata { transient: true, ..Default::default() });
    writer.handle_broadcast(&StreamMessage { meta, ..message(stream, "whisper") }).expect("broadcast");

    let latest = reader.latest_message(stream).expect("latest").expect("a message");
    assert!(!latest.epoch.is_empty(), "{latest:?}");
    let expected = StreamMessage { offset: 3, epoch: latest.epoch.clone(), ..message(stream, "c") };
    assert_eq!(expected, latest);
    assert_eq!(Ok(Some(latest.clone())), writer.latest_message(stream));
    assert_eq!("x", reader.latest_message(&other).expect("latest").expect("a message").data);

    reader.subscribe(stream);
    let history = reader.history_since(stream, 1).expect("history").expect("messages");
    assert_eq!(Some(&latest), history.last());
    assert_eq!(Ok(Some(latest)), reader.latest_message(stream), "once subscribed");
    reader.unsubscribe(stream);
}

/// The last message of a stream is gone once it is older than the broker's
/// `history_ttl` (a few seconds: the store's clock runs).
pub fn gone_once_expired(broker: &dyn Broker, stream: &str, history_ttl: Duration) {
    broker.handle_broadcast(&message(stream, "a")).expect("broadcast");
    let sent = Instant::now();
    assert!(broker.latest_message(stream).expect("latest").is_some());
    while broker.latest_message(stream).expect("latest").is_some() {
        assert!(sent.elapsed() < history_ttl + Duration::from_secs(10), "not expired");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(sent.elapsed() + Duration::from_secs(1) >= history_ttl, "expired after {:?}", sent.elapsed());
}
