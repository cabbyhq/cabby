# Fuzz targets

[cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) targets for the parsers
that read bytes from clients and HTTP callers. Each target in
`fuzz_targets/` is one line that calls a `run_*` function of
[`crates/cabby-fuzz-harness`](../crates/cabby-fuzz-harness), where the inputs
are decoded and the properties are checked.

This directory is a Cargo workspace of its own, excluded from the main one:
`libfuzzer-sys` needs nightly Rust and stays out of the main `Cargo.lock`.

## Targets

| Target | `-max_len` | What it reads |
| --- | ---: | --- |
| `fuzz_gourl` | 8192 | URL parsing and formatting, query and path unescaping, the restore credential in the session URL, and the `allowed_origins` matcher |
| `fuzz_gojson_deep` | 65536 | JSON nesting: the syntax check, client messages, replies and identifier fields, on ordinary threads and on the 64 MiB deep-nesting thread |
| `fuzz_gorilla_frames` | 131072 | WebSocket client frames after the handshake, read whole, one byte at a time and in chunks |
| `fuzz_jwt` | 140000 | HMAC JWT verification and the JWT identifier |
| `fuzz_message_verifier` | 65536 | The Rails-compatible signed message verifier |
| `fuzz_msgpack_decode` | 65536 | MessagePack command maps and value round trips |
| `fuzz_protobuf_decode` | 65536 | Action Cable Protobuf commands and both reply layouts with embedded MessagePack |
| `fuzz_pusher` | 131072 | Pusher protocol messages, presence data, signatures and the REST API |
| `fuzz_sse_ds` | 65536 | SSE subscribe requests and output, and Durable Streams parameters, offsets, cursors and frames |

Inputs with several fields separate them with NUL bytes. A target with modes
reads the mode from the first byte: an ASCII digit selects its mode directly
(other bytes map modulo the number of modes), and an empty input is skipped.
The module comment of each target in `crates/cabby-fuzz-harness/src/`
describes its fields and modes.

## Corpora and regressions

- `corpus/<target>/` holds the seed inputs.
- `regressions/<target>/` holds the minimized inputs of bugs the fuzzers
  found, after the fix.

`cargo test -p cabby-fuzz-harness --test corpus_replay` runs every file of
both directories through the same `run_*` function on stable Rust. CI runs
this test on every change.

When a fuzzer finds a bug, fix it and copy the minimized input
(`cargo +nightly fuzz tmin <target> <artifact>`) to
`regressions/<target>/` with a name that says what it covers.

## Running

You need nightly Rust and cargo-fuzz:

```sh
rustup toolchain install nightly --profile minimal
cargo install cargo-fuzz --locked
```

`compat/scripts/fuzz-smoke.sh` runs every target, or the ones you name, for
a bounded time with memory, time and length limits:

```sh
compat/scripts/fuzz-smoke.sh                     # every target, 30 seconds each
FUZZ_SECONDS=120 compat/scripts/fuzz-smoke.sh fuzz_jwt
```

New corpus entries go to `target/fuzz-corpus/<target>/`, and crashes go to
`fuzz/artifacts/<target>/`. Both directories are ignored by Git.

To run a target by hand, always pass limits, for example:

```sh
mkdir -p target/fuzz-corpus/fuzz_gourl
cargo +nightly fuzz run fuzz_gourl target/fuzz-corpus/fuzz_gourl fuzz/corpus/fuzz_gourl -- \
  -max_total_time=60 -timeout=5 -rss_limit_mb=512 -max_len=8192
```

A scheduled workflow (`.github/workflows/fuzz.yml`) runs the smoke script
every week.
