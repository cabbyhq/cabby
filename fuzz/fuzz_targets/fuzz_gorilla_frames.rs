#![no_main]
libfuzzer_sys::fuzz_target!(|data: &[u8]| cabby_fuzz_harness::run_gorilla_frames(data));
