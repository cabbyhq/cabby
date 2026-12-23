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

fn broadcast_config(doctor: bool, args: &[&str]) -> (Option<i32>, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_cabby"));
    if doctor {
        cmd.arg("doctor");
    } else {
        // A later check prevents a regression from starting a public server.
        cmd.arg("--disconnect_rate=0");
    }
    let out = cmd
        .env_clear()
        .args([
            "--ignore-config-path",
            "--rpc_impl=none",
            "--pubsub=none",
            "--broadcast_adapter=http",
            "--host=0.0.0.0",
        ])
        .args(args)
        .output()
        .expect("running cabby");
    assert!(out.stderr.is_empty(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
    (out.status.code(), String::from_utf8(out.stdout).unwrap())
}

#[test]
fn server_and_doctor_refuse_conflicting_broadcast_hosts() {
    for (args, endpoint) in [
        (&["--metrics_http=/metrics", "--metrics_port=8090"][..], "the metrics endpoint"),
        (&["--api_port=8090", "--api_secret=s"], "the API"),
        (&["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s", "--pusher_api_port=8090"], "the Pusher API"),
        (&["--port=8090"], "the main server"),
        (&["--port=8090", "--secret=s", "--http_broadcast_host=127.0.0.1"], "the main server"),
    ] {
        for doctor in [false, true] {
            let (code, out) = broadcast_config(doctor, args);
            assert_eq!(code, Some(1), "{args:?}: {out}");
            let prefix = if doctor { "fail  config: flags and environment: " } else { "" };
            assert!(out.starts_with(&format!(
                "{prefix}HTTP broadcast endpoint on 127.0.0.1:8090 cannot share port 8090 with {endpoint} on 0.0.0.0:8090"
            )), "{args:?}: {out}");
            assert!(out.contains("--http_broadcast_host") && out.contains("--http_broadcast_port"), "{out}");
            if !doctor {
                assert_eq!(out.lines().count(), 1, "{out}");
            }
        }
    }
}

#[test]
fn doctor_accepts_compatible_broadcast_hosts() {
    for args in [
        &["--secret=s"][..],
        &["--host=localhost", "--http_broadcast_port=8080"],
        &["--host=127.0.0.1", "--port=8090"],
        &["--metrics_http=/metrics", "--metrics_port=8090", "--http_broadcast_host=0.0.0.0"],
        &["--metrics_http=/metrics", "--metrics_port=8090", "--http_broadcast_port=8091"],
        &["--api_port=8090"],
    ] {
        let (code, out) = broadcast_config(true, args);
        assert_eq!(code, Some(0), "{args:?}: {out}");
        assert!(out.starts_with("ok    config:"), "{out}");
    }
}

#[test]
fn server_and_doctor_refuse_invalid_dynamic_rpc_bounds() {
    for (flags, expected) in [
        (&["--rpc_min_concurrency=0"][..], "--rpc_min_concurrency must be at least 1"),
        (
            &["--rpc_min_concurrency=4", "--rpc_max_concurrency=3"],
            "--rpc_max_concurrency (3) must be at least --rpc_min_concurrency (4)",
        ),
        (
            &["--rpc_min_concurrency=200", "--rpc_max_concurrency=0"],
            "automatic --rpc_max_concurrency (100) must be at least --rpc_min_concurrency (200)",
        ),
        (&["--rpc_concurrency=0", "--rpc_max_concurrency=27"], "--rpc_concurrency (28) must be between 2 and 27"),
    ] {
        for doctor in [false, true] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_cabby"));
            if doctor {
                cmd.arg("doctor");
            }
            // A later check prevents a regression from starting a server.
            let out = cmd
                .env_clear()
                .args(["--ignore-config-path", "--rpc_dynamic_concurrency", "--disconnect_rate=0"])
                .args(flags)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&out.stdout);
            let prefix = if doctor { "fail  config: flags and environment: " } else { "" };
            assert_eq!(out.status.code(), Some(1), "{out:?}");
            assert!(stdout.starts_with(&format!("{prefix}{expected}")), "{out:?}");
        }
    }
}

#[test]
fn server_and_doctor_refuse_invalid_poll_settings_only_when_enabled() {
    for flag in [
        "--poll_path=",
        "--poll_path=relative",
        "--poll_path=/lp/*",
        "--poll_path=/cable",
        "--poll_path=/health",
        "--poll_interval=0",
        "--poll_session_ttl=0",
        "--poll_max_body_size=-1",
    ] {
        for doctor in [false, true] {
            for enabled in [true, false] {
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_cabby"));
                if doctor {
                    cmd.arg("doctor");
                }
                // Fail later even with polling off, so no listener can start.
                let out = cmd
                    .env_clear()
                    .args(["--ignore-config-path", "--disconnect_rate=0", flag])
                    .arg(format!("--poll={enabled}"))
                    .output()
                    .unwrap();
                let stdout = String::from_utf8_lossy(&out.stdout);
                let expected = if enabled { flag.split_once('=').unwrap().0 } else { "disconnect rate" };
                assert_eq!(out.status.code(), Some(1), "{out:?}");
                assert!(stdout.contains(expected), "{flag} {enabled} {out:?}");
            }
        }
    }
}

#[test]
fn deviation_d247_server_and_doctor_validate_enabled_webhooks() {
    for flag in [
        "--pusher_webhook_url=ftp://example.org",
        "--pusher_webhook_url=http:///path",
        "--pusher_webhook_url=http://user:do-not-log@example.org",
        "--pusher_webhook_url=https://example.org/?do-not-log#fragment",
        "--pusher_webhook_url=https://example.org:99999/",
        "--pusher_webhook_events=member_added,",
        "--pusher_webhook_events=unknown",
        "--pusher_webhook_timeout=0",
        "--pusher_webhook_batch_window=-1",
        "--pusher_webhook_max_queue=0",
        "--pusher_webhook_max_retries=-1",
        "--pusher_webhook_max_rate=-1",
        "--pusher_webhook_max_client_event_size=0",
    ] {
        for doctor in [false, true] {
            for enabled in [true, false] {
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_cabby"));
                if doctor {
                    cmd.arg("doctor");
                }
                cmd.env_clear().args(["--ignore-config-path", "--disconnect_rate=0", flag]);
                let invalid_url = flag.starts_with("--pusher_webhook_url=");
                if enabled || !invalid_url {
                    cmd.args(["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s"]);
                }
                if enabled && !invalid_url {
                    cmd.arg("--pusher_webhook_url=https://example.org/");
                }
                let out = cmd.output().unwrap();
                let stdout = String::from_utf8_lossy(&out.stdout);
                let expected = if enabled { flag.split_once('=').unwrap().0 } else { "disconnect rate" };
                assert_eq!(out.status.code(), Some(1), "{out:?}");
                assert!(stdout.contains(expected), "{flag} {enabled} {out:?}");
                assert!(!stdout.contains("do-not-log") && !String::from_utf8_lossy(&out.stderr).contains("do-not-log"));
            }
        }
    }
}

/// Pins D-252: cache channels need a broker that keeps history, checked only
/// when Pusher and cache channels are on.
#[test]
fn deviation_d252_server_and_doctor_require_history_for_cache_channels() {
    const PUSHER: &[&str] = &["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s"];
    const CACHE: &str = "--pusher_cache_channels";
    const BROKER: &str = "--pusher_cache_channels requires a broker that keeps history";
    let run = |doctor: bool, args: &[&[&str]]| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_cabby"));
        if doctor {
            cmd.arg("doctor");
        }
        // A later check prevents a regression from starting a server.
        let common = ["--ignore-config-path", "--rpc_impl=none", "--pubsub=none", "--broadcast_adapter=http"];
        let out = cmd.env_clear().args(common).arg("--disconnect_rate=0").args(args.concat()).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    for doctor in [false, true] {
        let prefix = if doctor { "fail  config: flags and environment: " } else { "" };
        for (args, expected) in [
            (&[][..], BROKER),
            (&["--broker=none"], BROKER),
            (
                &["--broker=memory", "--history_limit=0"],
                "--pusher_cache_channels requires --history_limit of at least 1",
            ),
            (
                &["--broker=memory", "--history_limit=-1"],
                "--pusher_cache_channels requires --history_limit of at least 1",
            ),
            (
                &["--broker=memory", "--history_ttl=0"],
                "--pusher_cache_channels requires --history_ttl of at least 1 second",
            ),
        ] {
            let out = run(doctor, &[PUSHER, &[CACHE], args]);
            assert!(out.starts_with(&format!("{prefix}{expected}")), "{args:?}: {out}");
            for ignored in [&[PUSHER, args][..], &[&[CACHE], args]] {
                let out = run(doctor, ignored);
                assert!(out.contains("disconnect rate") && !out.contains(CACHE), "{ignored:?}: {out}");
            }
        }
        let out = run(doctor, &[PUSHER, &[CACHE, "--broker=memory"]]);
        assert!(out.contains("disconnect rate") && !out.contains(CACHE), "{out}");
    }
}

#[test]
fn deviation_d249_server_and_doctor_validate_graphql() {
    for flag in [
        "--graphql_path=relative",
        "--graphql_path=/g/*",
        "--graphql_path=/cable",
        "--graphql_path=/lp",
        "--graphql_channel=",
        "--graphql_init_timeout=0",
        "--graphql_init_timeout=301",
        "--graphql_max_subscriptions=0",
        "--graphql_max_subscriptions=10001",
    ] {
        for doctor in [false, true] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_cabby"));
            if doctor {
                cmd.arg("doctor");
            }
            let out = cmd
                .env_clear()
                .args(["--ignore-config-path", "--disconnect_rate=0", "--poll", "--graphql", flag])
                .output()
                .unwrap();
            assert_eq!(out.status.code(), Some(1), "{out:?}");
            assert!(String::from_utf8_lossy(&out.stdout).contains(flag.split_once('=').unwrap().0), "{out:?}");
        }
    }
    let out = Command::new(env!("CARGO_BIN_EXE_cabby"))
        .env_clear()
        .args([
            "doctor",
            "--ignore-config-path",
            "--norpc",
            "--noauth",
            "--graphql",
            "--pubsub=none",
            "--broadcast_adapter=http",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("GraphQL connections allow anonymous clients"), "{out:?}");
}

/// Runs the server, or `doctor`, with the debug console on and `args`. The
/// server fails at the disconnect rate, checked last, when `args` are accepted.
fn debug_console(doctor: bool, args: &[&str]) -> (Option<i32>, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_cabby"));
    cmd.arg(if doctor { "doctor" } else { "--disconnect_rate=0" });
    let out = cmd
        .env_clear()
        .args(["--ignore-config-path", "--rpc_impl=none", "--pubsub=none", "--broadcast_adapter=http"])
        .arg("--debug_console")
        .args(args)
        .output()
        .expect("running cabby");
    assert!(out.stderr.is_empty(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
    (out.status.code(), String::from_utf8(out.stdout).unwrap())
}

/// Pins D-248: the console needs a secret of its own, whatever else is open
/// or configured.
#[test]
fn deviation_d248_server_and_doctor_refuse_a_debug_console_without_a_secret() {
    for args in [
        &[][..],
        &["--public"],
        &["--noauth"],
        &["--secret=application-secret"],
        &["--debug_console_secret="],
        &["--debug_console_secret=none"],
        &["--public", "--noauth", "--secret=application-secret", "--debug_console_port=0"],
    ] {
        for doctor in [false, true] {
            let (code, out) = debug_console(doctor, args);
            assert_eq!(code, Some(1), "{args:?}: {out}");
            let prefix = if doctor { "fail  config: flags and environment: " } else { "" };
            assert!(
                out.starts_with(&format!("{prefix}--debug_console requires --debug_console_secret")),
                "{args:?}: {out}"
            );
        }
    }
}

#[test]
fn deviation_d248_server_and_doctor_check_the_debug_console_settings() {
    const SECRET: &str = "--debug_console_secret=do-not-log";
    for (args, expected) in [
        (&["--debug_console_path=debug"][..], "--debug_console_path must start with /"),
        (&["--debug_console_max_events=0"], "--debug_console_max_events must be between 1 and 10000"),
        (&["--debug_console_max_events=-1"], "--debug_console_max_events must be between 1 and 10000"),
        (&["--debug_console_max_events=10001"], "--debug_console_max_events must be between 1 and 10000"),
        (&["--debug_console_allowed_hosts=a,*"], "--debug_console_allowed_hosts contains \"*\""),
        (&["--debug_console_port=8080"], "The debug console cannot share port 8080 with the main server"),
        (&["--debug_console_port=8090"], "cannot share port 8090 with the HTTP broadcast endpoint"),
        (&["--api_port=8091"], "cannot share port 8091 with the API"),
        (&["--metrics_http=/metrics", "--metrics_port=8091"], "cannot share port 8091 with the metrics endpoint"),
        (
            &["--metrics_http=/metrics", "--metrics_port=8091", "--metrics_host=127.0.0.2"],
            "cannot share port 8091 with the metrics endpoint",
        ),
        (
            &["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s", "--pusher_api_port=8091"],
            "cannot share port 8091 with the Pusher API",
        ),
        (
            &["--debug_console_port=0", "--debug_console_path=/cable"],
            "--debug_console_path (/cable) conflicts with the WebSocket path (/cable)",
        ),
        (
            &["--debug_console_port=0", "--debug_console_path=/lp", "--poll"],
            "--debug_console_path (/lp) conflicts with the HTTP long-polling path (/lp)",
        ),
        (
            &["--debug_console_port=0", "--debug_console_path=/graphql", "--graphql"],
            "--debug_console_path (/graphql) conflicts with the GraphQL path (/graphql)",
        ),
        (
            &["--debug_console_port=0", "--debug_console_path=/ops", "--metrics_http=/ops/metrics"],
            "--debug_console_path (/ops) conflicts with the metrics path (/ops/metrics)",
        ),
        (
            &["--debug_console_port=0", "--debug_console_path=/api/debug", "--secret=s"],
            "--debug_console_path (/api/debug) conflicts with the API path (/api/*)",
        ),
    ] {
        for doctor in [false, true] {
            let (code, out) = debug_console(doctor, &[&[SECRET], args].concat());
            assert_eq!(code, Some(1), "{args:?}: {out}");
            assert!(out.contains(expected) && !out.contains("do-not-log"), "{args:?}: {out}");
        }
    }

    for (args, warned) in [
        (&[][..], false),
        (&["--debug_console_host=0.0.0.0"], true),
        (&["--debug_console_port=0", "--host=0.0.0.0"], true),
        (&["--debug_console_port=0", "--debug_console_path=/debugger", "--health-path=/debug"], false),
    ] {
        let (code, out) = debug_console(true, &[&[SECRET], args].concat());
        assert_eq!(code, Some(0), "{args:?}: {out}");
        let warning = out.lines().any(|l| l.starts_with("warn  config: The debug console listens on"));
        assert_eq!(warned, warning, "{args:?}: {out}");
        assert!(!out.contains("do-not-log"), "{out}");
    }
}
