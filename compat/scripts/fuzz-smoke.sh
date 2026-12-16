#!/usr/bin/env bash
# Runs the cargo-fuzz targets (fuzz/README.md) for a bounded time each, with
# memory, per-input time and input length limits, starting from the seed
# corpus and the committed regressions.
#   compat/scripts/fuzz-smoke.sh [target...]
#   FUZZ_SECONDS=120 compat/scripts/fuzz-smoke.sh fuzz_jwt
# FUZZ_SECONDS (else SECONDS, when exported) is the time per target: 30 by
# default, at most 3600. New corpus entries go to target/fuzz-corpus/<target>/
# and crashes to fuzz/artifacts/<target>/. Needs nightly Rust and cargo-fuzz
# (`cargo install cargo-fuzz --locked`). Exits non-zero when a target fails.
set -euo pipefail
cd "$(dirname "$0")/../.."

all_targets=(fuzz_gourl fuzz_gojson_deep fuzz_gorilla_frames fuzz_jwt fuzz_message_verifier fuzz_msgpack_decode fuzz_protobuf_decode fuzz_pusher fuzz_sse_ds)

# The longest input each target reads (TARGETS in crates/cabby-fuzz-harness).
max_len() {
  case "$1" in
    fuzz_gourl) echo 8192 ;;
    fuzz_gojson_deep) echo 65536 ;;
    fuzz_gorilla_frames) echo 131072 ;;
    fuzz_jwt) echo 140000 ;;
    fuzz_message_verifier) echo 65536 ;;
    fuzz_msgpack_decode|fuzz_protobuf_decode) echo 65536 ;;
    fuzz_pusher) echo 131072 ;;
    fuzz_sse_ds) echo 65536 ;;
    *) return 1 ;;
  esac
}

# Bash counts SECONDS up from the start of the script, so it is read only when
# it comes from the environment. Zero would mean no time limit: never pass it.
budget="${FUZZ_SECONDS:-}"
if [ -z "$budget" ]; then
  budget="$(printenv SECONDS || true)"
fi
case "$budget" in
  '' | *[!0-9]*) budget=30 ;;
  ?????*) budget=3600 ;;
esac
budget=$((10#$budget))
if [ "$budget" -lt 1 ]; then
  budget=30
elif [ "$budget" -gt 3600 ]; then
  budget=3600
fi

if [ "$#" -gt 0 ]; then
  targets=("$@")
else
  targets=("${all_targets[@]}")
fi
for target in "${targets[@]}"; do
  if ! max_len "$target" >/dev/null; then
    echo "unknown fuzz target: $target (known: ${all_targets[*]})" >&2
    exit 2
  fi
done

# Without the toolchain, `cargo +nightly` could install it: check first.
if ! rustup toolchain list 2>/dev/null | grep '^nightly' >/dev/null ||
  ! RUSTUP_AUTO_INSTALL=0 cargo +nightly fuzz --version >/dev/null 2>&1; then
  echo "cargo-fuzz on nightly Rust is needed:" >&2
  echo "  rustup toolchain install nightly --profile minimal" >&2
  echo "  cargo install cargo-fuzz --locked" >&2
  exit 1
fi

failed=""
for target in "${targets[@]}"; do
  len="$(max_len "$target")"
  corpus="target/fuzz-corpus/$target"
  artifacts="fuzz/artifacts/$target"
  mkdir -p "$corpus" "$artifacts"
  dirs=("$corpus" "fuzz/corpus/$target")
  if [ -d "fuzz/regressions/$target" ]; then
    dirs+=("fuzz/regressions/$target")
  fi
  echo "== $target: ${budget}s, -max_len=$len"
  if ! cargo +nightly fuzz run --debug-assertions "$target" "${dirs[@]}" -- \
    -max_total_time="$budget" -timeout=5 -rss_limit_mb=512 -max_len="$len" \
    -artifact_prefix="$artifacts/" -print_final_stats=1; then
    failed="$failed $target"
    for artifact in "$artifacts"/*; do
      [ -f "$artifact" ] || continue
      echo "-- $artifact (base64):"
      head -c 3072 <"$artifact" | base64
      echo
    done
  fi
done

if [ -n "$failed" ]; then
  echo "fuzz targets failed:$failed" >&2
  exit 1
fi
echo "fuzz smoke passed: ${targets[*]}"
