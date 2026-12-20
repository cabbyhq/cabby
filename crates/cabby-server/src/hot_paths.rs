//! Manual microbenchmarks. Run optimized and serially with
//! cargo test --release -p cabby-server --lib hot_path -- --ignored --nocapture --test-threads=1
use crate::{
    ds,
    node::Connection,
    server::{ResponseWriter, channel_response},
    sse,
};
use bytes::Bytes;
use cabby_core::common::{Reply, StreamMessage};
use cabby_core::encoders::Encoder;
use std::hint::black_box;
use std::time::Instant;

pub fn measure<T>(name: &str, iterations: u32, mut op: impl FnMut() -> T) {
    let mut times = [0; 9];
    black_box(op());
    for ns in &mut times {
        let start = Instant::now();
        for _ in 0..iterations {
            black_box(op());
        }
        *ns = start.elapsed().as_nanos() / u128::from(iterations);
    }
    times.sort_unstable();
    eprintln!("{name}: {} ns/op (median of 9 x {iterations})", times[4]);
}

#[test]
#[ignore = "manual timing"]
fn hot_path_ds_catch_up() {
    let batch = vec![StreamMessage { data: format!(r#""{}""#, "x".repeat(10238)), ..Default::default() }; 1024];
    measure("DS SSE catch-up 10 MiB", 4, || {
        let (mut w, _done, _response) = channel_response();
        w.flush();
        w.write_bytes(ds::history_events(black_box(&batch), "1024_epoch", "123456")).unwrap()
    });
}

#[derive(Default)]
struct Sink(http::HeaderMap);
impl ResponseWriter for Sink {
    fn headers_mut(&mut self) -> &mut http::HeaderMap {
        &mut self.0
    }
    fn write_header(&mut self, _: u16) {}
    fn flush(&mut self) {}
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        Ok(black_box(data).len())
    }
    fn nonblocking(&self) -> bool {
        true
    }
    fn try_write(&mut self, parts: &[Bytes]) -> std::io::Result<bool> {
        black_box(parts);
        Ok(true)
    }
}

#[test]
#[ignore = "manual timing"]
fn hot_path_sse_fanout() {
    let conns: Vec<_> = (0..1000)
        .map(|_| {
            let c = sse::Connection::streaming(crate::server::shared_writer(Box::<Sink>::default()));
            c.established();
            c
        })
        .collect();
    let reply = Reply { message: Some("x".repeat(1024).into()), ..Default::default() };
    let enc = sse::EventEncoder::<true>::default();
    measure("SSE encode + fanout 1000", 300, || {
        let frame = std::sync::Arc::new(enc.encode(black_box(&reply)).unwrap());
        for c in &conns {
            assert!(c.try_write_frame(&frame, std::time::Duration::ZERO).unwrap());
        }
    });
}
