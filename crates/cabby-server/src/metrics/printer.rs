//! Structured-log interval writer (upstream `metrics/printer.go`).

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::{OnceLock, RwLock};

use cabby_core::logger::{Attr, Level, LogValue, format_json, format_text};
use cabby_core::utils::LocalTime;

use super::{IntervalWriter, Metrics, MetricsError};

/// Logs the interval snapshot with sorted keys, optionally filtered.
#[derive(Debug)]
pub struct BasePrinter {
    filter: Option<HashSet<String>>,
}

impl BasePrinter {
    pub fn new(filter: Option<Vec<String>>) -> Self {
        Self { filter: filter.map(|f| f.into_iter().collect()) }
    }

    /// The attributes of one printed snapshot: sorted by name, filtered. The
    /// series `<name>.<value>` of a labeled counter pass a filter that names
    /// the counter or the series.
    pub fn snapshot_attrs(&self, metrics: &Metrics) -> Vec<Attr> {
        let mut snapshot: Vec<(String, u64)> = metrics.interval_snapshot().into_iter().collect();
        snapshot.sort();
        let kept =
            |f: &HashSet<String>, k: &str| f.contains(k) || k.split_once('.').is_some_and(|(name, _)| f.contains(name));
        snapshot
            .into_iter()
            .filter(|(k, _)| self.filter.as_ref().is_none_or(|f| kept(f, k)))
            .map(|(k, v)| Attr::new(&k, LogValue::Uint(v)))
            .collect()
    }
}

/// Log output format (upstream `logger.InitLogger` formats).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    /// `text`: tint's format (`2006-01-02 15:04:05.000 INF msg key=value`), no colors.
    Text,
    /// `json`: slog's JSON handler.
    Json,
}

/// The process logger: where every component's records go.
struct Logger {
    /// `None` until [`init_logger`]: slog's default logger (stderr, text
    /// handler format, info and above).
    format: Option<LogFormat>,
    min: Level,
    /// Attributes prepended to every record (upstream `slog.With("nodeid", id)`).
    base: Vec<Attr>,
    discard: bool,
}

fn logger() -> &'static RwLock<Logger> {
    static LOGGER: OnceLock<RwLock<Logger>> = OnceLock::new();
    LOGGER.get_or_init(|| {
        // Every component (cabby-core's included) logs through this logger.
        cabby_core::logger::set_sink(write_record);
        cabby_core::logger::set_min_level(Some(Level::Info));
        RwLock::new(Logger { format: None, min: Level::Info, base: Vec::new(), discard: false })
    })
}

/// Installs the process logger (slog's default until [`init_logger`]), so
/// records written before any other logging call are not dropped.
pub fn install_logger() {
    let _ = logger();
}

fn rank(level: Level) -> u8 {
    level.rank()
}

/// Mirrors the configuration into cabby-core's level gate.
fn sync_level(l: &Logger) {
    cabby_core::logger::set_min_level(if l.discard { None } else { Some(l.min) });
}

/// Upstream `logger.InitLogger(format, level)`: records at `level` and above
/// go to stdout in `format` (`text` or `json`), with the same error texts for
/// unknown values.
pub fn init_logger(format: &str, level: &str) -> Result<(), MetricsError> {
    let (format, min) = log_settings(format, level)?;
    let mut l = logger().write().unwrap_or_else(|e| e.into_inner());
    l.format = Some(format);
    l.min = min;
    l.discard = false;
    sync_level(&l);
    Ok(())
}

/// The log format and the least level logged, as [`init_logger`] reads them.
pub(crate) fn log_settings(format: &str, level: &str) -> Result<(LogFormat, Level), MetricsError> {
    let min = match level {
        "debug" => Level::Debug,
        "info" => Level::Info,
        "warn" => Level::Warn,
        "error" => Level::Error,
        _ => {
            return Err(MetricsError(format!(
                "unknown log level: {level}.\nAvailable levels are: debug, info, warn, error"
            )));
        }
    };
    let format = match format {
        "text" => LogFormat::Text,
        "json" => LogFormat::Json,
        _ => {
            return Err(MetricsError(format!("unknown log format: {format}.\nAvaialable formats are: text, json")));
        }
    };
    Ok((format, min))
}

/// Sets the attributes prepended to every record (upstream `slog.With(...)` on
/// the default logger).
pub fn set_log_attrs(attrs: Vec<Attr>) {
    logger().write().unwrap_or_else(|e| e.into_inner()).base = attrs;
}

/// Drops every record from now on (upstream `slog.New(slog.DiscardHandler)`).
pub fn discard_logs() {
    let mut l = logger().write().unwrap_or_else(|e| e.into_inner());
    l.discard = true;
    sync_level(&l);
}

/// Whether records at `level` are written.
pub fn log_enabled(level: Level) -> bool {
    let _ = logger();
    cabby_core::logger::enabled(level)
}

/// Writes one record to the process log.
pub(crate) fn log(level: Level, msg: &str, attrs: &[Attr]) {
    let _ = logger();
    cabby_core::logger::log(level, msg, attrs);
}

/// The sink of cabby-core's logger: the process-wide attributes (unless the
/// record opts out), the logger's context, then the record's attributes.
fn write_record(r: &cabby_core::logger::Record<'_>) {
    let l = logger().read().unwrap_or_else(|e| e.into_inner());
    if l.discard || rank(r.level) < rank(l.min) {
        return;
    }
    let base: &[Attr] = if r.with_base { &l.base } else { &[] };
    let all: Vec<Attr>;
    let attrs = if base.is_empty() && r.context.is_empty() {
        r.attrs
    } else {
        all = base.iter().chain(r.context).chain(r.attrs).cloned().collect();
        &all
    };
    let (level, msg) = (r.level, r.msg);
    #[cfg(test)]
    if level == Level::Warn {
        WARNINGS.lock().unwrap_or_else(|e| e.into_inner()).push(format_tint(level, msg, attrs));
    }
    match l.format {
        None => eprint!("{}", format_text(level, msg, attrs)),
        Some(LogFormat::Json) => write_stdout(&format_json(level, msg, attrs)),
        Some(LogFormat::Text) => write_stdout(&format_tint(level, msg, attrs)),
    }
}

/// The warnings this test process has written, of every test.
#[cfg(test)]
static WARNINGS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn written_warnings() -> Vec<String> {
    WARNINGS.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

fn write_stdout(line: &str) {
    use std::io::Write;
    // One write per record, so lines of concurrent records do not interleave.
    let _ = std::io::stdout().lock().write_all(line.as_bytes());
}

/// tint's text format without colors: `<time> <LVL> <msg> <key=value>...`, the
/// time as `2006-01-02 15:04:05.000` in the local time zone.
pub fn format_tint(level: Level, msg: &str, attrs: &[Attr]) -> String {
    format_tint_at(&LocalTime::now(), level, msg, attrs)
}

fn format_tint_at(t: &LocalTime, level: Level, msg: &str, attrs: &[Attr]) -> String {
    let mut out = String::with_capacity(96);
    let _ = write!(
        out,
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03} ",
        t.year, t.month, t.day, t.hour, t.minute, t.second, t.millis
    );
    out.push_str(match level {
        Level::Debug => "DBG",
        Level::Info => "INF",
        Level::Warn => "WRN",
        Level::Error => "ERR",
    });
    out.push(' ');
    // tint writes the message and a space even when the message is empty (the
    // metrics snapshot line reads `INF  nodeid=...`).
    out.push_str(msg);
    out.push(' ');
    for a in attrs {
        tint_attr(&mut out, "", a);
    }
    out.pop();
    out.push('\n');
    out
}

fn tint_attr(out: &mut String, prefix: &str, a: &Attr) {
    if let LogValue::Group(attrs) = &a.value {
        let prefix = if a.key.is_empty() { prefix.to_owned() } else { format!("{prefix}{}.", a.key) };
        for inner in attrs {
            tint_attr(out, &prefix, inner);
        }
        return;
    }
    tint_string(out, &format!("{prefix}{}", a.key));
    out.push('=');
    match &a.value {
        LogValue::String(s) => tint_string(out, s),
        other => tint_string(out, &other.to_string()),
    }
    out.push(' ');
}

/// tint `appendString` with quoting: Go `strconv.Quote` when the value is empty
/// or holds spaces, `"`, `=` or unprintable characters.
fn tint_string(out: &mut String, s: &str) {
    let quote = s.is_empty() || s.chars().any(|c| c.is_whitespace() || c == '"' || c == '=' || c.is_control());
    if quote {
        let _ = write!(out, "{s:?}");
    } else {
        out.push_str(s);
    }
}

impl IntervalWriter for BasePrinter {
    fn run(&self, interval: u64) -> Result<(), MetricsError> {
        // Upstream gives printers the runner's logger (no `context=metrics`).
        let mut attrs = Vec::with_capacity(2);
        attrs.push(Attr::new("interval", LogValue::Uint(interval)));
        if let Some(filter) = &self.filter {
            let mut fields: Vec<&str> = filter.iter().map(String::as_str).collect();
            fields.sort_unstable();
            attrs.push(Attr::new("fields", LogValue::String(fields.join(","))));
        }
        log(Level::Info, "log metrics", &attrs);
        Ok(())
    }

    fn stop(&self) {}

    fn write(&self, metrics: &Metrics) -> Result<(), MetricsError> {
        log(Level::Info, "", &self.snapshot_attrs(metrics));
        Ok(())
    }
}

#[cfg(test)]
mod logger_tests {
    use super::*;

    /// Pins D-028: tint's text format without colors.
    #[test]
    fn deviation_d028_text_logs_have_no_colors() {
        let line = format_tint(
            Level::Info,
            "Starting AnyCable",
            &[
                Attr::new("nodeid", LogValue::String("abc".into())),
                Attr::new("x", LogValue::String("a b".into())),
                Attr::new("n", LogValue::Uint(2)),
            ],
        );
        let (time, rest) = line.split_at(23);
        assert_eq!(b' ', time.as_bytes()[10]);
        assert_eq!(" INF Starting AnyCable nodeid=abc x=\"a b\" n=2\n", rest);
        assert_eq!(" WRN  k=v\n", &format_tint(Level::Warn, "", &[Attr::new("k", LogValue::String("v".into()))])[23..]);
    }

    /// tint prints the time in the local zone (Go's `time.Local`).
    #[test]
    fn text_log_times_are_local() {
        // 2026-11-18T11:06:40Z in Bangkok.
        let t = LocalTime::at(1_795_000_000, 42, 7 * 3600);
        let line = format_tint_at(&t, Level::Info, "m", &[]);
        assert_eq!(line, "2026-11-18 18:06:40.042 INF m\n");
    }

    #[test]
    fn unknown_levels_and_formats_fail_like_upstream() {
        assert_eq!(
            "unknown log level: trace.\nAvailable levels are: debug, info, warn, error",
            init_logger("text", "trace").unwrap_err().0
        );
        assert_eq!(
            "unknown log format: xml.\nAvaialable formats are: text, json",
            init_logger("xml", "info").unwrap_err().0
        );
    }
}
