//! `docs/metrics.md` lists every metric the server exports, with its type, and
//! the Grafana dashboard and the Prometheus alert rules in `docs/monitoring`
//! use only those (the dashboard's `${namespace}` taken as the default
//! namespace).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use crate::metrics::{CABBY_NAMESPACE, Instrumenter, Metrics, PROMETHEUS_NAMESPACE};
use crate::node::{self, DisconnectReason, Node, NodeOption};

/// The source files whose non-test code registers metrics: the parts
/// [`prometheus`] registers, one each.
const REGISTERING_FILES: [&str; 9] = [
    "cabby-server/src/broker/redis.rs",
    "cabby-server/src/cli/sqlite.rs",
    "cabby-server/src/ds.rs",
    "cabby-server/src/metrics/mod.rs",
    "cabby-server/src/node/app.rs",
    "cabby-server/src/postgres/mod.rs",
    "cabby-server/src/redis/mod.rs",
    "cabby-server/src/rpc/mod.rs",
    "cabby-server/src/sse.rs",
];

pub(super) fn workspace_path(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(path)
}

pub(super) fn read_doc(path: &str) -> String {
    let full = workspace_path(&format!("docs/{path}"));
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("{}: {e}", full.display()))
}

/// The Prometheus output of every metric a server can export, using
/// each part's own registration ([`REGISTERING_FILES`]), with every optional
/// part (SSE, Durable Streams, gRPC, dynamic RPC concurrency, each broker
/// that has metrics) turned on. `anycable_go_rpc_capacity_num` is conditional
/// on `--rpc_dynamic_concurrency` and omitted in default fixed mode.
pub(super) fn prometheus() -> String {
    let registry = Arc::new(Metrics::new(Vec::new(), 0));
    let m: Arc<dyn Instrumenter> = registry.clone();
    let node = Node::new(node::Config::new(), vec![NodeOption::Instrumenter(m.clone())]);

    let rpc =
        crate::rpc::Config { implementation: "grpc".into(), dynamic_concurrency: true, ..crate::rpc::Config::new() };
    crate::rpc::Controller::new(m.clone(), rpc).expect("an RPC controller");
    let _ =
        crate::sse::handler(node.clone(), Some(m.clone()), CancellationToken::new(), None, &crate::sse::Config::new());
    let broker = Arc::new(cabby_core::broker::Memory::new(
        None,
        None,
        &cabby_core::broker::Config::new(),
        Arc::new(cabby_core::broker::SystemClock),
    ));
    let streams = Arc::new(cabby_core::streams::StreamsController::for_config(&cabby_core::streams::Config::new()));
    crate::ds::ds_handler(
        node,
        broker,
        Some(streams),
        Some(m.clone()),
        CancellationToken::new(),
        None,
        &crate::ds::Config::new(),
    )
    .expect("a Durable Streams handler");
    crate::broker::RedisBroker::new(
        None,
        None,
        &cabby_core::broker::Config::new(),
        &crate::redis::RedisConfig::new(),
        &crate::broker::RedisBrokerConfig::new(),
        Some(m.clone()),
    )
    .expect("a Redis broker");
    crate::postgres::Metrics::register(m.clone());
    crate::redis::DroppedMessages::register(m.clone());
    super::sqlite::MetricsObserver::new(m);

    registry.register_pusher_webhooks();
    registry.prometheus()
}

fn exported() -> BTreeMap<String, String> {
    let prefix = format!("{PROMETHEUS_NAMESPACE}_");
    prometheus()
        .lines()
        .filter_map(|l| {
            let mut words = l.strip_prefix("# TYPE ")?.split_whitespace();
            let name = words.next()?.strip_prefix(&prefix)?;
            Some((name.to_owned(), words.next()?.to_owned()))
        })
        .collect()
}

/// The metrics `docs/metrics.md` lists and their types: the first column of
/// its tables, in backticks, without labels (`disconnects_total{reason}`), and
/// the second.
fn documented(doc: &str) -> BTreeMap<String, String> {
    let rows: Vec<(String, String)> = doc
        .lines()
        .filter_map(|l| {
            let mut cells = l.strip_prefix("| `")?.split('|');
            let name = cells.next()?.split('`').next()?;
            let name = name.split('{').next().unwrap_or(name);
            Some((name.to_owned(), cells.next()?.trim().to_owned()))
        })
        .collect();
    let documented: BTreeMap<String, String> = rows.iter().cloned().collect();
    assert_eq!(rows.len(), documented.len(), "a metric has two rows in docs/metrics.md");
    documented
}

/// The reasons the `reason` paragraph of `docs/metrics.md` lists: the names
/// in backticks after its colon, up to its first parenthesis.
fn documented_reasons(doc: &str) -> BTreeSet<String> {
    let start = doc.find("`reason` is always one of").expect("the reason paragraph");
    let list = &doc[start..];
    let list = &list[list.find(':').unwrap()..list.find('(').unwrap()];
    list.split('`').skip(1).step_by(2).map(str::to_owned).collect()
}

/// The metric names in `text` (PromQL expressions, or any text around them)
/// in `namespace`, without it: every `<namespace>_<name>` that is not part of
/// a longer word, so `rate(...)`, `increase(...)` and label matchers around it
/// do not matter. The dashboard's `${namespace}` is the default namespace.
fn metric_names(text: &str, namespace: &str) -> BTreeSet<String> {
    let text = text.replace("${namespace}", PROMETHEUS_NAMESPACE);
    let prefix = format!("{namespace}_");
    let ident = |c: char| c == '_' || c.is_ascii_alphanumeric();
    text.match_indices(&prefix)
        .filter(|(i, _)| !text[..*i].ends_with(ident))
        .map(|(i, _)| text[i + prefix.len()..].chars().take_while(|c| ident(*c)).collect::<String>())
        .filter(|name| !name.is_empty())
        .collect()
}

/// The `reason` label values `text` matches on, with any matcher
/// (`reason="a"`, `reason!="a"`, `reason=~"a|b"`, `reason!~"a|b"`).
fn reason_values(text: &str) -> BTreeSet<String> {
    ["reason=\"", "reason!=\"", "reason=~\"", "reason!~\""]
        .into_iter()
        .flat_map(|matcher| text.match_indices(matcher).map(move |(i, _)| &text[i + matcher.len()..]))
        .filter_map(|rest| rest.split('"').next())
        .flat_map(|values| values.split('|').map(str::to_owned))
        .collect()
}

/// Every string in the dashboard, one per line: the expressions and variable
/// queries unescaped, so their quotes read as PromQL's.
fn dashboard_strings(json: &str) -> String {
    fn walk(value: &serde_json::Value, out: &mut String) {
        match value {
            serde_json::Value::String(s) => {
                out.push_str(s);
                out.push('\n');
            }
            serde_json::Value::Array(items) => items.iter().for_each(|v| walk(v, out)),
            serde_json::Value::Object(fields) => fields.values().for_each(|v| walk(v, out)),
            _ => {}
        }
    }
    let mut out = String::new();
    walk(&serde_json::from_str(json).expect("the dashboard is JSON"), &mut out);
    out
}

/// The `.rs` files under `dir`, recursively.
pub(super) fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn every_exported_metric_is_documented_with_its_type_and_every_documented_one_exported() {
    let doc = read_doc("metrics.md");
    let (exported, documented) = (exported(), documented(&doc));
    let undocumented: Vec<_> = exported.keys().filter(|n| !documented.contains_key(*n)).collect();
    let not_exported: Vec<_> = documented.keys().filter(|n| !exported.contains_key(*n)).collect();
    assert!(undocumented.is_empty(), "missing from docs/metrics.md: {undocumented:?}");
    assert!(not_exported.is_empty(), "in docs/metrics.md but not exported: {not_exported:?}");
    let wrong_type: Vec<_> = exported.iter().filter(|(n, t)| documented[*n] != **t).collect();
    assert!(wrong_type.is_empty(), "documented with another type: {wrong_type:?}");
    let labels: BTreeSet<String> = DisconnectReason::LABELS.iter().map(|r| (*r).to_owned()).collect();
    assert_eq!(labels, documented_reasons(&doc), "the reasons docs/metrics.md lists");
}

#[test]
fn the_dashboard_and_the_alert_rules_use_exported_metrics_only() {
    let exported = exported();
    for path in ["monitoring/cabby-dashboard.json", "monitoring/alerts.yml", "monitoring/alerts.test.yml"] {
        let mut text = read_doc(path);
        if path.ends_with(".json") {
            text = dashboard_strings(&text);
        }
        let names = metric_names(&text, PROMETHEUS_NAMESPACE);
        assert!(!names.is_empty(), "{path} names no metric");
        let other = metric_names(&text, CABBY_NAMESPACE);
        assert!(other.is_empty(), "{path} names metrics in the cabby namespace: {other:?}");
        let unknown: Vec<_> = names.iter().filter(|n| !exported.contains_key(*n)).collect();
        assert!(unknown.is_empty(), "{path} uses metrics the server does not export: {unknown:?}");
        let reasons: Vec<_> =
            reason_values(&text).into_iter().filter(|r| !DisconnectReason::LABELS.contains(&r.as_str())).collect();
        assert!(reasons.is_empty(), "{path} matches reasons that do not exist: {reasons:?}");
    }
}

/// The non-test code of a Rust source file: up to its first inline test
/// module (`#[cfg(test)]`, then `mod name {` with any visibility); an
/// out-of-line `mod name;` declaration does not end it.
pub(super) fn non_test_code(source: &str) -> &str {
    let marker = "\n#[cfg(test)]\n";
    let inline_module = |line: &str| {
        let item = line.trim_end();
        let item = item.strip_prefix("pub").map_or(item, |rest| {
            let rest = rest.trim_start();
            rest.strip_prefix('(').and_then(|r| r.split_once(')')).map_or(rest, |(_, r)| r).trim_start()
        });
        item.starts_with("mod ") && item.ends_with('{')
    };
    let end = source
        .match_indices(marker)
        .map(|(i, _)| i)
        .find(|i| source[i + marker.len()..].lines().next().is_some_and(inline_module))
        .unwrap_or(source.len());
    &source[..end]
}

/// The lines of `code` that call a registration (not the ones defining it).
fn registration_lines(code: &str) -> usize {
    let calls = ["register_counter(", "register_gauge(", "register_labeled_counter("];
    code.lines().filter(|l| !l.contains("fn register_") && calls.iter().any(|c| l.contains(c))).count()
}

/// A new part that registers metrics must be added to [`exported`] (and to
/// [`REGISTERING_FILES`]), or the checks above would not see its metrics.
#[test]
fn every_file_that_registers_metrics_is_covered() {
    let crates = workspace_path("crates");
    let mut files = Vec::new();
    rust_files(&crates, &mut files);
    let registering: BTreeMap<String, usize> = files
        .iter()
        .map(|path| path.strip_prefix(&crates).unwrap().to_string_lossy().replace('\\', "/"))
        // The test kit and test files.
        .filter(|rel| {
            !rel.starts_with("cabby-testkit/") && !rel.ends_with("tests.rs") && !rel.ends_with("test_support.rs")
        })
        .map(|rel| {
            let source = std::fs::read_to_string(crates.join(&rel)).unwrap();
            let lines = registration_lines(non_test_code(&source));
            (rel, lines)
        })
        .filter(|(_, lines)| *lines > 0)
        .collect();
    let found: BTreeSet<&str> = registering.keys().map(String::as_str).collect();
    assert_eq!(BTreeSet::from(REGISTERING_FILES), found);
    // One registration per exported metric.
    assert_eq!(exported().len(), registering.values().sum::<usize>(), "{registering:?}");
}

#[test]
fn test_modules_end_the_non_test_code() {
    let source = "a\n#[cfg(test)]\nmod x_tests;\nb\n#[cfg(test)]\nmod tests {\nc\n}\n";
    assert_eq!("a\n#[cfg(test)]\nmod x_tests;\nb", non_test_code(source));
    let source = "a\n#[cfg(test)]\npub(crate) mod x_tests;\nb\n#[cfg(test)]\npub(crate) mod support {\nc\n}\n";
    assert_eq!("a\n#[cfg(test)]\npub(crate) mod x_tests;\nb", non_test_code(source));
    assert_eq!("a", non_test_code("a\n#[cfg(test)]\npub mod tests {\n}\n"));
    assert_eq!("a", non_test_code("a"));
}

#[test]
fn metric_names_are_read_from_expressions() {
    let text = r#"sum(rate(${namespace}_rpc_call_total{instance=~"$instance"}[$__rate_interval]))
        increase(anycable_go_failed_revocation_writes_total[10m]) > 0
        anycable_go_rpc_error_total / anycable_go_rpc_call_total
        not_anycable_go_this the `anycable_go_` prefix"#;
    let want = ["failed_revocation_writes_total", "rpc_call_total", "rpc_error_total"];
    assert_eq!(BTreeSet::from(want.map(str::to_owned)), metric_names(text, PROMETHEUS_NAMESPACE));
    let typo = "rate(cabby_rpc_call_total[5m]) with --metrics_namespace=cabby, or `cabby_`";
    assert_eq!(BTreeSet::from(["rpc_call_total".to_owned()]), metric_names(typo, CABBY_NAMESPACE));

    let reasons = reason_values(r#"x{reason="no_pong"} y{reason=~"origin|too_slow"} z{reason!="a", reason!~"b|c"}"#);
    let want = ["a", "b", "c", "no_pong", "origin", "too_slow"];
    assert_eq!(BTreeSet::from(want.map(str::to_owned)), reasons);

    let json = r#"{"targets": [{"expr": "rate(${namespace}_disconnects_total{reason=\"no_pong\"}[5m])"}]}"#;
    let strings = dashboard_strings(json);
    assert_eq!(BTreeSet::from(["disconnects_total".to_owned()]), metric_names(&strings, PROMETHEUS_NAMESPACE));
    assert_eq!(BTreeSet::from(["no_pong".to_owned()]), reason_values(&strings));
}
