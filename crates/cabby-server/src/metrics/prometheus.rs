//! Prometheus text exposition (upstream `metrics/prometheus.go`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use cabby_core::common::StringMap;

use super::{Counter, Gauge, LabeledCounter, sorted};

/// Escapes a Prometheus label value per the text exposition format (`\`, `"`, `\n`).
fn escape_label_value(v: &str) -> String {
    if !v.contains(['\\', '"', '\n']) {
        return v.to_owned();
    }
    let mut out = String::with_capacity(v.len() + 4);
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// A tag key as a Prometheus label name (`[a-zA-Z_][a-zA-Z0-9_]*`): any
/// other character is written as `_`, and a name that would start with a
/// digit (or be empty) gets a leading `_` (D-067).
fn label_name(key: &str) -> String {
    let mut out = String::with_capacity(key.len() + 1);
    if !key.starts_with(|c: char| c == '_' || c.is_ascii_alphabetic()) {
        out.push('_');
    }
    out.extend(key.chars().map(|c| if c == '_' || c.is_ascii_alphanumeric() { c } else { '_' }));
    out
}

/// The default tags as label names and values, sorted by key. Of keys that
/// give the same label name, the first is kept: a sample with a label twice
/// is invalid.
fn tag_labels(tags: &StringMap) -> Vec<(String, &str)> {
    // Upstream iterates a Go map (random order); sorted here.
    let mut sorted: Vec<_> = tags.iter().collect();
    sorted.sort();
    let mut names = std::collections::HashSet::new();
    sorted
        .into_iter()
        .map(|(k, v)| (label_name(k), v.as_str()))
        .filter(|(name, _)| names.insert(name.clone()))
        .collect()
}

/// `{name="value", ...}`.
fn label_set<'a>(labels: impl IntoIterator<Item = (&'a str, &'a str)>) -> String {
    let parts: Vec<String> =
        labels.into_iter().map(|(name, v)| format!("{name}=\"{}\"", escape_label_value(v))).collect();
    format!("{{{}}}", parts.join(", "))
}

fn prom_tags(tags: Option<&StringMap>) -> String {
    tags.map(|tags| label_set(tag_labels(tags).iter().map(|(name, v)| (name.as_str(), *v)))).unwrap_or_default()
}

/// The label set of one series of a labeled counter: the default tags and
/// the counter's label, sorted by name; the counter's label replaces a tag
/// of the same name.
fn series_labels(tags: Option<&StringMap>, label: &str, value: &str) -> String {
    let tags = tags.map(tag_labels).unwrap_or_default();
    let mut labels: Vec<(&str, &str)> =
        tags.iter().map(|(name, v)| (name.as_str(), *v)).filter(|(name, _)| *name != label).collect();
    labels.push((label, value));
    labels.sort_unstable();
    label_set(labels)
}

/// The Prometheus text: counters, then labeled counters (one sample per
/// series, in the order of their values), then gauges (each in name order),
/// named `<namespace>_<name>`.
pub(super) fn render(
    namespace: &str,
    counters: &HashMap<String, Arc<Counter>>,
    labeled: &HashMap<String, Arc<LabeledCounter>>,
    gauges: &HashMap<String, Arc<Gauge>>,
    tags: Option<&StringMap>,
) -> String {
    let plain_tags = prom_tags(tags);
    let series: usize = labeled.values().map(|c| c.series().count()).sum();
    let mut buf = String::with_capacity(128 * (counters.len() + gauges.len()) + 48 * series);
    let header = |buf: &mut String, name: &str, desc: &str, kind: &str| {
        let _ = write!(buf, "\n# HELP {namespace}_{name} {desc}\n# TYPE {namespace}_{name} {kind}\n");
    };
    for c in sorted(counters) {
        let counts = c.current();
        header(&mut buf, c.name(), counts.desc(), "counter");
        let _ = writeln!(buf, "{namespace}_{}{plain_tags} {}", c.name(), counts.value());
    }
    for c in sorted(labeled) {
        header(&mut buf, c.name(), c.desc(), "counter");
        for (value, s) in c.series() {
            let _ = writeln!(buf, "{namespace}_{}{} {}", c.name(), series_labels(tags, c.label(), value), s.value());
        }
    }
    for g in sorted(gauges) {
        header(&mut buf, g.name(), g.desc(), "gauge");
        let _ = writeln!(buf, "{namespace}_{}{plain_tags} {}", g.name(), g.value());
    }
    buf
}

/// The handler's response: 200 with the exposition text (Go `fmt.Fprint`, whose
/// content type is sniffed as plain text).
pub(super) fn response(body: String) -> http::Response<String> {
    http::Response::builder()
        .status(200)
        .header(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(body)
        .expect("a valid response")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_prometheus_label_values() {
        let tags = StringMap::from([("env".into(), "prod".into()), ("note".into(), "a\"b\\c\nd".into())]);
        assert_eq!(r#"{env="prod", note="a\"b\\c\nd"}"#, prom_tags(Some(&tags)));
    }

    /// Tag keys that are not label names (`-`, `.`, a space, a leading digit,
    /// another script) are written as label names, so the exposition stays
    /// valid; of keys that give the same name the first in order is kept.
    /// Valid keys and an empty tag map are written as before.
    #[test]
    fn tag_keys_are_written_as_label_names() {
        let tags = StringMap::from([
            ("app.name".into(), "a".into()),
            ("app-name".into(), "b".into()),
            ("1st".into(), "c".into()),
            ("my key".into(), "d".into()),
            ("régión".into(), "e".into()),
            ("_ok".into(), "f".into()),
            ("Ok_2".into(), "g".into()),
        ]);
        assert_eq!(r#"{_1st="c", Ok_2="g", _ok="f", app_name="b", my_key="d", r_gi_n="e"}"#, prom_tags(Some(&tags)));
        assert_eq!("{}", prom_tags(Some(&StringMap::new())));
        assert_eq!("", prom_tags(None));
    }
}
