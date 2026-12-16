//! Replays every committed fuzz input on stable Rust: the seed corpora
//! (`fuzz/corpus/<target>/`) and the minimized inputs of fixed bugs
//! (`fuzz/regressions/<target>/`) go through the same `run_*` function the
//! cargo-fuzz targets call, in the order of their file names.

use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};

use cabby_fuzz_harness::TARGETS;

fn fuzz_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz")
}

/// The files of `dir`, sorted (none when it does not exist).
fn inputs(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else { return Vec::new() };
    let mut files: Vec<PathBuf> = entries
        .map(|e| e.expect("a directory entry").path())
        .filter(|p| p.is_file() && !p.file_name().is_some_and(|n| n.to_string_lossy().starts_with('.')))
        .collect();
    files.sort();
    files
}

/// Runs `target` on each input; panics naming every input that failed.
fn replay(name: &str, target: fn(&[u8]), max_len: usize, files: &[PathBuf]) {
    let mut failed = Vec::new();
    for file in files {
        let data = std::fs::read(file).unwrap_or_else(|e| panic!("reading {}: {e}", file.display()));
        assert!(data.len() <= max_len, "{} is longer than {name}'s -max_len={max_len}", file.display());
        if panic::catch_unwind(AssertUnwindSafe(|| target(&data))).is_err() {
            failed.push(file.display().to_string());
        }
    }
    assert!(failed.is_empty(), "{name} failed on:\n{}", failed.join("\n"));
}

fn replay_target(name: &str) {
    let &(_, target, max_len) = TARGETS.iter().find(|(n, _, _)| *n == name).expect("a known target");
    let corpus = inputs(&fuzz_dir().join("corpus").join(name));
    assert!(!corpus.is_empty(), "fuzz/corpus/{name} has no seeds");
    replay(name, target, max_len, &corpus);
    replay(name, target, max_len, &inputs(&fuzz_dir().join("regressions").join(name)));
}

#[test]
fn every_target_has_a_fuzz_target_file_and_a_corpus() {
    for (name, _, _) in TARGETS {
        let file = fuzz_dir().join("fuzz_targets").join(format!("{name}.rs"));
        assert!(file.is_file(), "{} is missing", file.display());
        assert!(fuzz_dir().join("corpus").join(name).is_dir(), "fuzz/corpus/{name} is missing");
    }
}

#[test]
fn fuzz_gourl() {
    replay_target("fuzz_gourl");
}

#[test]
fn fuzz_gojson_deep() {
    replay_target("fuzz_gojson_deep");
}

#[test]
fn fuzz_gorilla_frames() {
    replay_target("fuzz_gorilla_frames");
}

#[test]
fn fuzz_jwt() {
    replay_target("fuzz_jwt");
}

#[test]
fn fuzz_message_verifier() {
    replay_target("fuzz_message_verifier");
}

#[test]
fn fuzz_pusher() {
    replay_target("fuzz_pusher");
}

#[test]
fn fuzz_sse_ds() {
    replay_target("fuzz_sse_ds");
}

#[test]
fn fuzz_msgpack_decode() {
    replay_target("fuzz_msgpack_decode");
}

#[test]
fn fuzz_protobuf_decode() {
    replay_target("fuzz_protobuf_decode");
}
