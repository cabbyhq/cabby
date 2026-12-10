//! Where the main server and the HTTP broadcast endpoint listen, observed
//! through the server binary and its start-up lines (D-211): presets that pick
//! the host, and an `--http_broadcast_host` on the main port.

use std::time::{Duration, Instant};

use cabby_testkit::sut::{Sut, SutOptions};
use cabby_testkit::{Backend, backend};

const IO_DEADLINE: Duration = Duration::from_secs(5);

/// The variables Heroku sets on every dyno, which select the `heroku` preset.
const HEROKU_ENV: [(&str, &str); 2] = [("HEROKU_APP_ID", "app"), ("HEROKU_DYNO_ID", "dyno")];

/// The warning Cabby logs when `--http_broadcast_host` is ignored.
const IGNORED: &str = "--http_broadcast_host is ignored: port ";

fn start(args: &[&str], env: &[(&str, &str)], options: SutOptions) -> Sut {
    Sut::try_start_with(args, env, options).unwrap_or_else(|e| panic!("{e:#}"))
}

/// The output once the server has announced its WebSocket handler, the last
/// start-up line both servers write (bounded wait).
fn started_output(sut: &Sut) -> String {
    let until = Instant::now() + IO_DEADLINE;
    loop {
        let out = sut.process.output();
        if out.contains("Handle WebSocket connections at") || Instant::now() >= until {
            return out;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn assert_announced(out: &str, what: &str, host: &str, port: u16) {
    let want = format!("{what} at http://{host}:{port}/");
    assert!(out.contains(&want), "{want:?} missing. Output:\n{out}");
}

fn cabby_only() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: --http_broadcast_host is a Cabby setting (D-211)");
    }
}

/// Pins D-211 with a preset: the Heroku preset sets the host to `0.0.0.0`,
/// and with a secret the main server, which the broadcast endpoint shares,
/// listens there, as in Go; a broadcast endpoint on its own port listens there
/// too.
/// external-for: config/presets_test.go#TestHerokuPresets
#[test]
fn deviation_d211_a_preset_with_a_secret_keeps_its_host() {
    let shared = SutOptions { host: "", separate_broadcast_port: false, ..SutOptions::default() };
    let sut = start(&["--noauth", "--secret=s"], &HEROKU_ENV, shared);
    let out = started_output(&sut);
    assert_announced(&out, "Handle WebSocket connections", "0.0.0.0", sut.port);
    assert_announced(&out, "Accept broadcast requests", "0.0.0.0", sut.port);

    let separate = SutOptions { host: "", ..SutOptions::default() };
    let sut = start(&["--noauth", "--secret=s"], &HEROKU_ENV, separate);
    let out = started_output(&sut);
    assert_announced(&out, "Handle WebSocket connections", "0.0.0.0", sut.port);
    assert_announced(&out, "Accept broadcast requests", "0.0.0.0", sut.broadcast_port);
}

/// Pins D-211: on the main port the broadcast endpoint shares the main
/// server on `127.0.0.1`, which an `--http_broadcast_host` that would widen
/// it (`0.0.0.0`, never bound) or move it does not change; Cabby logs one
/// warning that the setting is ignored.
/// regression-for: broadcast/http_test.go#TestHttpHandler
#[test]
fn deviation_d211_the_main_port_keeps_the_main_host() {
    cabby_only();
    for broadcast_host in ["0.0.0.0", "127.0.0.2"] {
        let host = "127.0.0.1";
        let options = SutOptions { host, separate_broadcast_port: false, ..SutOptions::default() };
        let flag = format!("--http_broadcast_host={broadcast_host}");
        let sut = start(&["--noauth", "--secret=s", &flag], &[], options);
        let out = started_output(&sut);
        assert_announced(&out, "Handle WebSocket connections", host, sut.port);
        assert_announced(&out, "Accept broadcast requests", host, sut.port);
        let warnings: Vec<&str> = out.lines().filter(|l| l.contains(IGNORED)).collect();
        assert_eq!(1, warnings.len(), "one warning expected. Output:\n{out}");
        assert!(warnings[0].contains(" WRN "), "{}", warnings[0]);
    }
}
