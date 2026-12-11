//! `docs/metrics.md` lists every metric the server exports, and the Grafana
//! dashboard and the Prometheus alert rules in `docs/monitoring` use only
//! those (the dashboard's `${namespace}` taken as the default namespace).

use std::collections::BTreeSet;
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use crate::metrics::{Instrumenter, Metrics, PROMETHEUS_NAMESPACE};
use crate::node::{self, DisconnectReason, Node, NodeOption};

fn read_doc(path: &str) -> String {
    let full = format!("{}/../../docs/{path}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("{full}: {e}"))
}

/// Every metric a server can export, without the namespace: each part's own
/// registration, with every optional part (SSE, Durable Streams, gRPC, each
/// broker that has metrics) turned on.
fn exported() -> BTreeSet<String> {
    let registry = Arc::new(Metrics::new(Vec::new(), 0));
    let m: Arc<dyn Instrumenter> = registry.clone();
    let node = Node::new(node::Config::new(), vec![NodeOption::Instrumenter(m.clone())]);

    let rpc = crate::rpc::Config { implementation: "grpc".into(), ..crate::rpc::Config::new() };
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
    super::sqlite::MetricsObserver::new(m);

    let prefix = format!("{PROMETHEUS_NAMESPACE}_");
    registry
        .prometheus()
        .lines()
        .filter_map(|l| l.strip_prefix("# TYPE ")?.split_whitespace().next()?.strip_prefix(&prefix).map(str::to_owned))
        .collect()
}

/// The metrics `docs/metrics.md` lists: the first column of its tables, in
/// backticks, without labels (`disconnects_total{reason}`).
fn documented() -> BTreeSet<String> {
    read_doc("metrics.md")
        .lines()
        .filter_map(|l| l.strip_prefix("| `")?.split('`').next())
        .map(|name| name.split('{').next().unwrap_or(name).to_owned())
        .collect()
}

/// The metric names in `text` (PromQL expressions, or any text around them),
/// without the namespace: every `anycable_go_<name>` that is not part of a
/// longer word, so `rate(...)`, `increase(...)` and label matchers around it
/// do not matter.
fn metric_names(text: &str) -> BTreeSet<String> {
    let text = text.replace("${namespace}", PROMETHEUS_NAMESPACE);
    let prefix = format!("{PROMETHEUS_NAMESPACE}_");
    let ident = |c: char| c == '_' || c.is_ascii_alphanumeric();
    text.match_indices(&prefix)
        .filter(|(i, _)| !text[..*i].ends_with(ident))
        .map(|(i, _)| text[i + prefix.len()..].chars().take_while(|c| ident(*c)).collect::<String>())
        .filter(|name| !name.is_empty())
        .collect()
}

/// The exported metric `name` reads: itself, or for a histogram's or
/// summary's series (`_bucket`, `_sum`, `_count`) the metric they belong to.
fn resolve<'a>(name: &'a str, exported: &BTreeSet<String>) -> Option<&'a str> {
    if exported.contains(name) {
        return Some(name);
    }
    ["_bucket", "_sum", "_count"].into_iter().filter_map(|s| name.strip_suffix(s)).find(|base| exported.contains(*base))
}

/// The `reason` label values `text` matches on (`reason="a"`, `reason=~"a|b"`).
fn reason_values(text: &str) -> BTreeSet<String> {
    ["reason=\"", "reason=~\""]
        .into_iter()
        .flat_map(|matcher| text.match_indices(matcher).map(move |(i, _)| &text[i + matcher.len()..]))
        .filter_map(|rest| rest.split('"').next())
        .flat_map(|values| values.split('|').map(str::to_owned))
        .collect()
}

#[test]
fn every_exported_metric_is_documented_and_every_documented_one_exported() {
    let (exported, documented) = (exported(), documented());
    let undocumented: Vec<_> = exported.difference(&documented).collect();
    let not_exported: Vec<_> = documented.difference(&exported).collect();
    assert!(undocumented.is_empty(), "missing from docs/metrics.md: {undocumented:?}");
    assert!(not_exported.is_empty(), "in docs/metrics.md but not exported: {not_exported:?}");
}

#[test]
fn the_dashboard_and_the_alert_rules_use_exported_metrics_only() {
    let exported = exported();
    for path in ["monitoring/cabby-dashboard.json", "monitoring/alerts.yml", "monitoring/alerts.test.yml"] {
        let text = read_doc(path);
        let names = metric_names(&text);
        assert!(!names.is_empty(), "{path} names no metric");
        let unknown: Vec<_> = names.iter().filter(|n| resolve(n, &exported).is_none()).collect();
        assert!(unknown.is_empty(), "{path} uses metrics the server does not export: {unknown:?}");
        let reasons: Vec<_> =
            reason_values(&text).into_iter().filter(|r| !DisconnectReason::LABELS.contains(&r.as_str())).collect();
        assert!(reasons.is_empty(), "{path} matches reasons that do not exist: {reasons:?}");
    }
}

#[test]
fn metric_names_are_read_from_expressions() {
    let text = r#"sum(rate(${namespace}_rpc_call_total{instance=~"$instance"}[$__rate_interval]))
        increase(anycable_go_failed_revocation_writes_total[10m]) > 0
        histogram_quantile(0.99, sum by (le) (rate(anycable_go_rpc_latency_ms_bucket[5m])))
        anycable_go_rpc_latency_ms_sum / anycable_go_rpc_latency_ms_count
        not_anycable_go_this the `anycable_go_` prefix"#;
    let names = metric_names(text);
    let want = [
        "failed_revocation_writes_total",
        "rpc_call_total",
        "rpc_latency_ms_bucket",
        "rpc_latency_ms_count",
        "rpc_latency_ms_sum",
    ];
    assert_eq!(want.map(str::to_owned).into_iter().collect::<BTreeSet<_>>(), names);

    let exported: BTreeSet<String> = ["rpc_latency_ms", "rpc_call_total"].map(str::to_owned).into();
    let resolved: BTreeSet<_> = names.iter().filter_map(|n| resolve(n, &exported)).collect();
    assert_eq!(BTreeSet::from(["rpc_call_total", "rpc_latency_ms"]), resolved);

    let reasons = reason_values(r#"x{reason="no_pong"} y{reason=~"origin|too_slow"}"#);
    assert_eq!(["no_pong", "origin", "too_slow"].map(str::to_owned).into_iter().collect::<BTreeSet<_>>(), reasons);
}
