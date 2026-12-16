#![no_main]
libfuzzer_sys::fuzz_target!(|data: &[u8]| cabby_fuzz_harness::run_protobuf_decode(data));
