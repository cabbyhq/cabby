//! The `cabby` executable on configuration errors: status 1 and a message, no panic.

use std::process::Command;

/// Runs `cabby --ignore-config-path --print-config <args>` with only `env`
/// set; returns its exit code and standard error. `--print-config` makes a
/// configuration that is accepted exit 0 at once instead of starting the server.
fn cabby(args: &[&str], env: &[(&str, &str)]) -> (Option<i32>, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_cabby"))
        .env_clear()
        .envs(env.iter().copied())
        .args(["--ignore-config-path", "--print-config"])
        .args(args)
        .output()
        .expect("running cabby");
    (out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
}

/// Pins D-018: a metrics tag without a value, from the flag or a variable.
#[test]
fn deviation_d018_malformed_metrics_tag_exits_1() {
    for (args, env) in [(&["--metrics_tags=env"][..], &[][..]), (&[], &[("CABBY_METRICS_TAGS", "env")])] {
        let (code, stderr) = cabby(args, env);
        assert_eq!(code, Some(1), "{stderr}");
        assert!(stderr.contains("invalid metrics tag \"env\" in --metrics_tags: expected key:value"), "{stderr}");
        assert!(!stderr.contains("panicked"), "{stderr}");
    }
}

/// Pins D-209: an `http://` RPC host with TLS on (`--rpc_enable_tls`, or a
/// root CA) stops the server, which would send the calls without TLS.
#[test]
fn deviation_d209_an_http_rpc_host_with_tls_exits_1() {
    let host = "--rpc_host=http://localhost:3000/_anycable";
    for (args, env) in [
        (&[host, "--rpc_enable_tls"][..], &[][..]),
        (&[host], &[("CABBY_RPC_ENABLE_TLS", "true")][..]),
        (&[host, "--rpc_tls_root_ca=/etc/ssl/ca.pem"][..], &[][..]),
    ] {
        let (code, stderr) = cabby(args, env);
        assert_eq!(code, Some(1), "{args:?} {env:?}: {stderr}");
        assert!(
            stderr.contains(
                "--rpc_host is an http:// URL, but RPC TLS is on (--rpc_enable_tls or --rpc_tls_root_ca): \
                 the calls would be sent without TLS. Use an https:// URL, or turn RPC TLS off"
            ),
            "{args:?} {env:?}: {stderr}"
        );
        assert!(!stderr.contains("panicked"), "{stderr}");
    }
    for args in [&[host][..], &["--rpc_host=https://localhost:3000/_anycable", "--rpc_enable_tls"]] {
        assert_eq!(Some(0), cabby(args, &[]).0, "{args:?}");
    }
}

/// Pins D-221: `doctor` comes first: after a flag it is an error (the
/// server would otherwise start), and in doctor mode an argument after the
/// flags is one too (the flags after it would otherwise be ignored).
#[test]
fn deviation_d221_a_misplaced_doctor_or_an_argument_after_it_exits_1() {
    for args in [&["doctor"][..], &["--help", "doctor"], &["--version", "doctor"]] {
        let out = Command::new(env!("CARGO_BIN_EXE_cabby"))
            .env_clear()
            .args([&["--ignore-config-path"][..], args].concat())
            .output()
            .expect("running cabby");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(stderr.contains("put doctor first: cabby doctor [global options]"), "{args:?}: {stderr}");
        assert!(out.stdout.is_empty(), "{args:?}: nothing printed: {}", String::from_utf8_lossy(&out.stdout));
    }

    let out = Command::new(env!("CARGO_BIN_EXE_cabby"))
        .env_clear()
        .args(["doctor", "--ignore-config-path", "--rpc_impl=none", "extra", "--broker=bogus"])
        .output()
        .expect("running cabby");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("unexpected argument \"extra\": cabby doctor [global options]"), "{stderr}");
    assert!(out.stdout.is_empty(), "no checks run: {}", String::from_utf8_lossy(&out.stdout));
}

/// Pins D-222: settings the server refuses when it builds its parts stop it
/// before it starts anything: the error comes first, without the start-up
/// lines.
#[test]
fn deviation_d222_settings_the_server_refuses_stop_it_before_the_start_up_lines() {
    for (args, error) in [
        (
            &["--broker=bogus"][..],
            "failed to initialize broker, cause: common.illegal_argument: Unsupported broker adapter: bogus",
        ),
        (
            &["--pubsub=bogus"],
            "couldn't configure pub/sub, cause: common.illegal_argument: Unsupported subscriber adapter: bogus",
        ),
        (
            &["--broadcast_adapter=http,bogus"],
            "couldn't configure broadcasters, cause: common.illegal_argument: Unsupported broadcast adapter: bogus",
        ),
        (&["--broker=sqlite"], "failed to initialize broker, cause: --broker=sqlite needs a database path"),
        (
            &["--disconnect_rate=0"],
            "failed to initialize disconnector, cause: disconnect rate must be between 1 and 1000000000, got 0",
        ),
        (
            &["--broker=postgres", "--postgres_schema=a-b"],
            "failed to initialize broker, cause: invalid --postgres_schema \"a-b\"",
        ),
        (
            &["--broadcast_adapter=postgres", "--postgres_table_prefix=a-b"],
            "couldn't configure broadcasters, cause: invalid --postgres_table_prefix \"a-b\"",
        ),
        (
            &["--ssl_cert=/nonexistent/cert.pem", "--ssl_key=/nonexistent/key.pem"],
            "failed to initialize WebSocket server at localhost:8080, cause: failed to load SSL certificate:",
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_cabby"))
            .env_clear()
            .args([&["--ignore-config-path", "--rpc_impl=none", "--pubsub=none"][..], args].concat())
            .output()
            .expect("running cabby");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {stdout}");
        assert!(stdout.starts_with(error), "{args:?}: the error comes first:\n{stdout}");
        assert_eq!(1, stdout.lines().count(), "{args:?}: no other line:\n{stdout}");
        assert!(out.stderr.is_empty(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
    }
}
