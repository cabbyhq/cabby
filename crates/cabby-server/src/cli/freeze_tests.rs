//! Cabby 0.9 contract snapshots. For deliberate additions, run
//! `CABBY_UPDATE_FREEZE=1 cargo test freeze_` and review the fixture changes.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use cabby_core::broker;

use super::flags::{self, Flag, Val};
use super::{metrics_docs_tests as metrics, new_config_from_cli_to, options};
use crate::config::{Config, EnvMap};
use crate::{ds, postgres, sse};

fn snapshot(name: &str, mut lines: Vec<String>) {
    assert!(!lines.is_empty(), "empty {name} snapshot");
    lines.sort();
    let actual = lines.join("\n") + "\n";
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/freeze");
    let path = dir.join(format!("{name}.txt"));
    if std::env::var("CABBY_UPDATE_FREEZE").as_deref() == Ok("1") {
        fs::create_dir_all(dir).unwrap();
        fs::write(path, actual).unwrap();
    } else {
        let expected = fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        assert_eq!(expected, actual, "{} changed", path.display());
    }
}

fn server_flags() -> Vec<Flag> {
    let mut config = Config::new();
    // Each run generates a fresh node ID.
    config.id = "<generated>".into();
    let mut flags = options::definitions(&config);
    options::append_info_flags(&mut flags, true);
    flags
}

#[test]
fn freeze_cli_flags() {
    let flags = server_flags();
    let mut lines = Vec::new();
    for flag in &flags {
        let mut line = format!("--{} {:?}", flag.name, flag.default);
        if flag.usage.to_ascii_lowercase().contains("deprecated") {
            line.push_str(" deprecated");
        }
        if flag.hidden {
            line.push_str(" hidden");
        }
        for alias in &flag.aliases {
            line.push_str(&format!(" alias=-{alias}"));
        }
        // Probe the parser. A flag named no_* is distinct from a generated --no-* form.
        if matches!(flag.default, Val::Bool(_)) {
            let mut state = options::State::default();
            let mut parsed = flags::apply_env(&flags, &EnvMap::new(), &mut state).unwrap();
            let negative = format!("--no-{}", flag.name);
            if flags::parse_args(&flags, &[&negative], &mut parsed, &mut state).is_ok() {
                line.push_str(&format!(" {negative}"));
            } else {
                line.push_str(" no-form=none");
            }
        }
        lines.push(line);
    }
    snapshot("cli_flags", lines);
}

#[test]
fn freeze_env_vars() {
    let mut lines = Vec::new();
    let mut bound = BTreeSet::new();
    for flag in server_flags() {
        if !flag.env_vars.is_empty() {
            lines.push(format!("--{} {}", flag.name, flag.env_vars.join(" ")));
            bound.extend(flag.env_vars);
        }
    }

    // The logger, presets, image and embedded NATS also read variables
    // directly. Collect literal names from the server and core sources.
    let mut files = Vec::new();
    for dir in ["crates/cabby-core/src", "crates/cabby-server/src"] {
        metrics::rust_files(&metrics::workspace_path(dir), &mut files);
    }
    let mut direct = BTreeSet::new();
    for file in files {
        let name = file.file_name().unwrap().to_str().unwrap();
        if name.ends_with("tests.rs") || name == "test_support.rs" {
            continue;
        }
        let src = fs::read_to_string(file).unwrap();
        for var in metrics::non_test_code(&src).split('"') {
            if (var.starts_with("CABBY_") || var.starts_with("ANYCABLE_"))
                && !var.ends_with('_')
                && var.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                && !var.starts_with("CABBY_TEST_")
                && var != "CABBY_UPDATE_FREEZE"
                && !bound.contains(var)
            {
                direct.insert(format!("non-flag {var}"));
            }
        }
    }
    assert!(direct.contains("non-flag CABBY_NATS_SERVER"));
    lines.extend(direct);
    snapshot("env_vars", lines);
}

#[test]
fn freeze_toml_keys() {
    fn keys(table: &toml::Table, prefix: &str, lines: &mut Vec<String>) {
        for (key, value) in table {
            let path = format!("{prefix}{key}");
            lines.push(format!("{path} {}", value.type_str()));
            if let Some(children) = value.as_table() {
                keys(children, &format!("{path}."), lines);
            }
        }
    }

    let mut out = Vec::new();
    new_config_from_cli_to(&["cabby", "--ignore-config-path", "--print-config"], &EnvMap::new(), vec![], &mut out)
        .unwrap();
    let printed = String::from_utf8(out).unwrap();
    // Include optional keys printed as commented assignments. Empty string
    // placeholders (e.g. ssl.cert_path) have no example value.
    let mut document = String::new();
    for line in printed.lines() {
        if let Some(comment) = line.strip_prefix("# ") {
            // The native ping example shares a line with its description.
            let assignment = comment.rsplit(')').next().unwrap();
            let Some((key, value)) = assignment.split_once(" =") else { continue };
            if key.contains(' ') {
                continue;
            }
            document.push_str(assignment);
            if value.trim().is_empty() {
                document.push_str(" \"\"");
            }
        } else {
            document.push_str(line);
        }
        document.push('\n');
    }
    let mut lines = Vec::new();
    keys(&document.parse().unwrap(), "", &mut lines);
    snapshot("toml_keys", lines);
}

#[test]
fn freeze_toml_reserves_apps() {
    let path = std::env::temp_dir().join(format!("cabby-apps-{}.toml", std::process::id()));
    for input in ["[apps]", "[[apps]]", "[apps.x]", "apps = {}", "apps = 1", "apps.x = true", "[Apps]"] {
        fs::write(&path, input).unwrap();
        for strict in [false, true] {
            let mut args = vec!["cabby", "--config-path", path.to_str().unwrap()];
            if strict {
                args.push("--strict-config");
            }
            let error = new_config_from_cli_to(&args, &EnvMap::new(), vec![], &mut Vec::new()).unwrap_err();
            assert_eq!(error.0, r#"top-level key "apps" is reserved for future multi-app configuration"#, "{input}");
        }
    }
    fs::remove_file(path).unwrap();
}

#[test]
fn freeze_metrics() {
    let text = metrics::prometheus();
    let lines = text.lines().filter_map(|l| l.strip_prefix("# TYPE ").map(str::to_owned)).collect();
    snapshot("metrics", lines);
}

#[test]
fn no_metric_has_an_app_label_yet() {
    let text = metrics::prometheus();
    assert!(text.contains("{reason="));
    for sample in text.lines().filter(|l| !l.starts_with('#')) {
        if let Some((_, labels)) = sample.split_once('{') {
            assert!(!labels.split(',').any(|l| l.trim_start().starts_with("app=")), "{sample}");
        }
    }
}

#[test]
fn freeze_metrics_documents_future_app_label() {
    assert!(metrics::read_doc("metrics.md").contains("An `app` label may be added for multi-app deployments"));
}

#[test]
fn freeze_wire_protocols() {
    // The server accepts Pusher connections without a version check. Pin
    // the protocol requested by the workspace's Pusher client.
    let target = cabby_bench::pusher::PusherApp::default().websocket_path();
    let version = crate::server::query_param(&target, "protocol");
    assert!(!version.is_empty());
    let mut lines = vec![
        format!("WebSocket (server preference) {}", super::action_cable_protocols().join(" ")),
        format!("Pusher protocol {version}"),
        format!("GraphQL WebSocket {} {}", crate::graphql::Config::default().path, crate::graphql::PROTOCOL),
        format!("HTTP long-polling POST {} NDJSON {}", crate::poll::Config::default().path, crate::poll::POLL_HEADERS),
    ];
    for name in [
        sse::CHANNEL_PARAM,
        sse::HISTORY_SINCE_PARAM,
        sse::IDENTIFIER_PARAM,
        sse::PUBLIC_STREAM_PARAM,
        sse::RAW_PARAM,
        sse::SIGNED_STREAM_PARAM,
        sse::TURBO_STREAMS_PARAM,
    ] {
        lines.push(format!("SSE query {name}"));
    }
    for name in [ds::OFFSET_QUERY_PARAM, ds::LIVE_QUERY_PARAM, ds::CURSOR_QUERY_PARAM, ds::SIGNED_STREAM_PARAM] {
        lines.push(format!("Durable Streams query {name}"));
    }
    snapshot("wire_protocols", lines);
}

#[test]
fn freeze_storage_schemas() {
    let names = postgres::Names::from_config(&postgres::PostgresConfig::new()).unwrap();
    let mut lines = vec![format!("Postgres schema_version = {}", postgres::schema::SCHEMA_VERSION)];
    for sql in postgres::schema::ddl(&names) {
        let Some(table) = sql.split_once("TABLE IF NOT EXISTS ").map(|(_, body)| body) else { continue };
        let (name, definition) = table.split_once(" (\n").unwrap();
        let columns: Vec<_> = definition
            .lines()
            .filter_map(|line| line.split_whitespace().next())
            .filter(|word| !matches!(*word, ")" | "PRIMARY"))
            .collect();
        lines.push(format!("Postgres {name} {}", columns.join(" ")));
    }

    // Inspect a new database after all migrations and additions have run.
    let db = crate::node::test_support::TestDatabase::new();
    let broker = broker::SqliteBroker::open(
        None,
        None,
        &broker::Config::new(),
        &broker::SqliteOptions::new(db.path()),
        Arc::new(broker::SystemClock),
        Arc::new(broker::NoopObserver),
    )
    .unwrap();
    assert!(broker.shutdown_within(broker::SHUTDOWN_BUDGET));
    let conn = rusqlite::Connection::open(db.path()).unwrap();
    let version: String =
        conn.query_row("SELECT value FROM meta WHERE key = 'schema_version'", [], |r| r.get(0)).unwrap();
    lines.push(format!("SQLite schema_version = {version}"));
    let mut stmt = conn
        .prepare(
            "SELECT m.name, group_concat(p.name, ' ' ORDER BY p.cid)
             FROM sqlite_schema m, pragma_table_info(m.name) p
             WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%' GROUP BY m.name",
        )
        .unwrap();
    let rows = stmt
        .query_map([], |row| Ok(format!("SQLite {} {}", row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        .unwrap();
    lines.extend(rows.map(Result::unwrap));
    snapshot("storage_schemas", lines);
}
