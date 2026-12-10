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

/// Pins D-205: an `http://` RPC host with TLS on (`--rpc_enable_tls`, or a
/// root CA) stops the server, which would send the calls without TLS.
#[test]
fn deviation_d205_an_http_rpc_host_with_tls_exits_1() {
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
