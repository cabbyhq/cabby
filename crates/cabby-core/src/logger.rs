//! Log value helpers and logging configuration (upstream package `logger`).
//!
//! Upstream builds on Go's `log/slog`: values implement `slog.LogValuer` and are
//! rendered by slog handlers. Cabby models the resolved value tree ([`LogValue`])
//! and the two handler formats used upstream ([`format_text`], [`format_json`]).
//! `Display` of a [`LogValue`] corresponds to Go's `slog.Value.String()`.
//!
//! Sensitive data filtering is a value ([`LogFilter`]) rather than a mutable package
//! global: [`LogFilter::global`] reads `CABBY_FILTER_LOGS` or `ANYCABLE_FILTER_LOGS`
//! once per process (and never writes the environment), and everything else takes the
//! policy explicitly, so tests can exercise both policies in parallel.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};

mod config;
mod format;
mod gofmt;
mod values;

pub use config::{Config, TomlError};
pub use format::{format_json, format_text};
pub use values::{
    AnyValue, CompactAny, CompactValue, FilteredMap, FilteredUrl, compact_any, compact_value, compact_value_bytes,
    compact_values, compact_values_bytes,
};

/// Go `fmt.Sprintf("%+v", v)` (slog's text rendering of a value without a
/// `LogValue` method).
pub fn plus_v(v: &AnyValue) -> String {
    let mut out = String::new();
    gofmt::write_plus_v(&mut out, v);
    out
}

/// Values longer than this are truncated by the compact wrappers (upstream `maxValueLength`).
pub const MAX_VALUE_LENGTH: usize = 100;

/// Environment variable that disables sensitive data filtering when set to a false value.
pub const FILTER_LOGS_ENV: &str = "ANYCABLE_FILTER_LOGS";

/// Cabby's name for [`FILTER_LOGS_ENV`], read first (D-061).
pub const CABBY_FILTER_LOGS_ENV: &str = "CABBY_FILTER_LOGS";

/// The filtering setting from the environment: `CABBY_FILTER_LOGS`, then
/// `ANYCABLE_FILTER_LOGS` (D-061); empty when neither is set.
pub fn filter_logs_setting(get: impl Fn(&str) -> Option<String>) -> String {
    get(CABBY_FILTER_LOGS_ENV).or_else(|| get(FILTER_LOGS_ENV)).unwrap_or_default()
}

/// A resolved log value (Go `slog.Value` after resolving `LogValuer`s).
#[derive(Debug, Clone, PartialEq)]
pub enum LogValue {
    String(String),
    Bool(bool),
    Int(i64),
    Uint(u64),
    /// A list of values (Go slices passed to `slog.Any`).
    List(Vec<LogValue>),
    /// A string-keyed map (Go maps passed to `slog.Any`).
    Map(BTreeMap<String, LogValue>),
    /// A nested group of attributes (Go `slog.GroupValue`).
    Group(Vec<Attr>),
}

impl fmt::Display for LogValue {
    /// Go `slog.Value.String()`: scalars as is, slices as `[a b]`, maps as
    /// `map[k:v]` (sorted keys), groups as `[k=v k2=v2]`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogValue::String(s) => f.write_str(s),
            LogValue::Bool(b) => write!(f, "{b}"),
            LogValue::Int(i) => write!(f, "{i}"),
            LogValue::Uint(u) => write!(f, "{u}"),
            LogValue::List(items) => {
                f.write_str("[")?;
                for (i, v) in items.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" ")?;
                    }
                    write!(f, "{v}")?;
                }
                f.write_str("]")
            }
            LogValue::Map(m) => {
                f.write_str("map[")?;
                for (i, (k, v)) in m.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" ")?;
                    }
                    write!(f, "{k}:{v}")?;
                }
                f.write_str("]")
            }
            LogValue::Group(attrs) => {
                f.write_str("[")?;
                for (i, a) in attrs.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" ")?;
                    }
                    write!(f, "{a}")?;
                }
                f.write_str("]")
            }
        }
    }
}

/// A key/value log attribute (Go `slog.Attr`).
#[derive(Debug, Clone, PartialEq)]
pub struct Attr {
    pub key: String,
    pub value: LogValue,
}

impl Attr {
    pub fn new(key: &str, value: LogValue) -> Self {
        Attr { key: key.to_owned(), value }
    }
}

impl fmt::Display for Attr {
    /// Go `slog.Attr.String()`: `key=value`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.key, self.value)
    }
}

/// Something that renders itself as a log value (Go `slog.LogValuer`).
pub trait LogValuer {
    fn log_value(&self) -> LogValue;
}

/// Log record level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    /// Go `slog.Level.String()`.
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        }
    }
}

/// Upstream `filteringEnabledFromEnv`: parses the `ANYCABLE_FILTER_LOGS` value
/// (anything unparsable keeps filtering enabled).
pub fn filtering_enabled_from_env(val: &str) -> bool {
    // Go strconv.ParseBool
    match val {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => true,
        "0" | "f" | "F" | "FALSE" | "false" | "False" => false,
        _ => true,
    }
}

const FILTERED_MASK: &str = "***";
/// Values up to this length are masked completely.
const FULL_MASK_MAX_LENGTH: usize = 5;
/// Values up to this length keep only the first and the last characters visible.
const SHORT_MASK_MAX_LENGTH: usize = 8;

/// Sensitive data filtering policy. Upstream keeps it in a package global read from
/// `ANYCABLE_FILTER_LOGS` at start; Cabby passes it explicitly so tests do not mutate
/// process state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogFilter {
    pub enabled: bool,
}

impl LogFilter {
    /// The process-wide policy (upstream `FilteringEnabled()`), read from
    /// `CABBY_FILTER_LOGS` or `ANYCABLE_FILTER_LOGS` on first use.
    pub fn global() -> LogFilter {
        static GLOBAL: OnceLock<LogFilter> = OnceLock::new();
        *GLOBAL.get_or_init(|| {
            let val = filter_logs_setting(|k| std::env::var(k).ok());
            LogFilter { enabled: filtering_enabled_from_env(&val) }
        })
    }

    /// Upstream `FilteredURL` under this policy.
    pub fn filtered_url(&self, val: &str) -> FilteredUrl {
        FilteredUrl { val: val.to_owned(), filter: *self }
    }

    /// Upstream `MaskValue` under this policy: hides the value, keeping only the first
    /// and the last characters visible if the value is long enough. Lengths count
    /// bytes, as upstream.
    pub fn mask_value(&self, val: &str) -> String {
        if val.is_empty() || !self.enabled {
            return val.to_owned();
        }
        let b = val.as_bytes();
        if b.len() <= FULL_MASK_MAX_LENGTH {
            return FILTERED_MASK.to_owned();
        }
        let visible = if b.len() <= SHORT_MASK_MAX_LENGTH { 1 } else { 2 };
        let mut out = String::from_utf8_lossy(&b[..visible]).into_owned();
        out.push_str(FILTERED_MASK);
        out.push_str(&String::from_utf8_lossy(&b[b.len() - visible..]));
        out
    }

    /// Upstream `FilteredMap` under this policy (`None`: a nil map).
    pub fn filtered_map(&self, val: Option<&BTreeMap<String, String>>) -> FilteredMap {
        FilteredMap { val: val.cloned(), filter: *self }
    }
}

/// Upstream `FilteredURL` (process-wide policy).
pub fn filtered_url(val: &str) -> FilteredUrl {
    LogFilter::global().filtered_url(val)
}

/// Upstream `MaskValue` (process-wide policy).
pub fn mask_value(val: &str) -> String {
    LogFilter::global().mask_value(val)
}

/// Upstream `FilteredMap` (process-wide policy).
pub fn filtered_map(val: Option<&BTreeMap<String, String>>) -> FilteredMap {
    LogFilter::global().filtered_map(val)
}

/// One record handed to the process logger.
#[derive(Debug, Clone, Copy)]
pub struct Record<'a> {
    pub level: Level,
    pub msg: &'a str,
    /// The logger's context attributes (upstream `logger.With(...)`), before `attrs`.
    pub context: &'a [Attr],
    /// The call's own attributes.
    pub attrs: &'a [Attr],
    /// Whether the process-wide attributes (upstream `slog.With("nodeid", id)`,
    /// which the runner passes to most components) come first. Upstream
    /// components that log through `slog.With(...)` directly do not get them.
    pub with_base: bool,
}

/// Where records go (upstream's default `slog` logger). The process logger
/// installs itself with [`set_sink`]; until then records are dropped.
pub type Sink = fn(&Record<'_>);

static SINK: OnceLock<Sink> = OnceLock::new();

/// Lowest level written ([`Level::rank`]); [`LEVEL_OFF`] discards everything.
static MIN_LEVEL: AtomicU8 = AtomicU8::new(1);
const LEVEL_OFF: u8 = 4;

impl Level {
    /// Ordering of levels (slog: debug < info < warn < error).
    pub fn rank(self) -> u8 {
        match self {
            Level::Debug => 0,
            Level::Info => 1,
            Level::Warn => 2,
            Level::Error => 3,
        }
    }
}

/// Installs the process logger (the first call wins).
pub fn set_sink(sink: Sink) {
    let _ = SINK.set(sink);
}

/// Sets the lowest level that is written (`None`: nothing is). The process
/// logger keeps it in sync with its configuration.
pub fn set_min_level(level: Option<Level>) {
    MIN_LEVEL.store(level.map_or(LEVEL_OFF, Level::rank), Ordering::Relaxed);
}

/// Whether a record at `level` would be written: an atomic load and a
/// comparison, so callers check it before building attributes (debug records
/// on hot paths cost next to nothing when debug is off).
#[inline]
pub fn enabled(level: Level) -> bool {
    level.rank() >= MIN_LEVEL.load(Ordering::Relaxed) && SINK.get().is_some()
}

/// Writes a record without context to the process logger.
pub fn log(level: Level, msg: &str, attrs: &[Attr]) {
    Logger::default().log(level, msg, attrs);
}

/// A logger with context attributes (upstream `*slog.Logger` values built with
/// `With(...)`). Cloning is cheap; [`Logger::with`] allocates the new context.
#[derive(Debug, Clone)]
pub struct Logger {
    /// `None`: no context (a logger without one allocates nothing).
    context: Option<Arc<[Attr]>>,
    with_base: bool,
}

impl Default for Logger {
    /// The runner's logger (upstream `slog.With("nodeid", id)`).
    fn default() -> Self {
        Logger { context: None, with_base: true }
    }
}

impl Logger {
    /// A logger without the process-wide attributes (upstream `slog.With(...)`
    /// on the default logger, bypassing the runner's).
    pub fn root() -> Self {
        Logger { with_base: false, ..Logger::default() }
    }

    /// A logger with one more context attribute (upstream `With(key, value)`).
    pub fn with(&self, key: &str, value: impl Into<LogValue>) -> Logger {
        let mut context = Vec::with_capacity(self.context().len() + 1);
        context.extend_from_slice(self.context());
        context.push(Attr::new(key, value.into()));
        Logger { context: Some(Arc::from(context)), with_base: self.with_base }
    }

    /// The context attributes.
    pub fn context(&self) -> &[Attr] {
        self.context.as_deref().unwrap_or_default()
    }

    /// See [`enabled`].
    #[inline]
    pub fn enabled(&self, level: Level) -> bool {
        enabled(level)
    }

    /// Writes a record (context attributes first). Prefer the `log_*!` macros,
    /// which skip building the attributes of disabled records.
    pub fn log(&self, level: Level, msg: &str, attrs: &[Attr]) {
        if !enabled(level) {
            return;
        }
        if let Some(sink) = SINK.get() {
            sink(&Record { level, msg, context: self.context(), attrs, with_base: self.with_base });
        }
    }
}

/// Logs through a [`Logger`] at a level, building the attributes only when the
/// level is enabled: `log_at!(logger, Level::Debug, "msg", "key" => value, ...)`.
/// Values are anything `Into<LogValue>`.
#[macro_export]
macro_rules! log_at {
    ($logger:expr, $level:expr, $msg:expr $(, $key:expr => $value:expr)* $(,)?) => {{
        let level = $level;
        if $crate::logger::enabled(level) {
            $logger.log(level, $msg, &[$($crate::logger::Attr::new($key, $crate::logger::LogValue::from($value))),*]);
        }
    }};
}

/// [`log_at!`] at debug level.
#[macro_export]
macro_rules! log_debug {
    ($logger:expr, $($rest:tt)*) => { $crate::log_at!($logger, $crate::logger::Level::Debug, $($rest)*) };
}

/// [`log_at!`] at info level.
#[macro_export]
macro_rules! log_info {
    ($logger:expr, $($rest:tt)*) => { $crate::log_at!($logger, $crate::logger::Level::Info, $($rest)*) };
}

/// [`log_at!`] at warn level.
#[macro_export]
macro_rules! log_warn {
    ($logger:expr, $($rest:tt)*) => { $crate::log_at!($logger, $crate::logger::Level::Warn, $($rest)*) };
}

/// [`log_at!`] at error level.
#[macro_export]
macro_rules! log_error {
    ($logger:expr, $($rest:tt)*) => { $crate::log_at!($logger, $crate::logger::Level::Error, $($rest)*) };
}

impl From<&str> for LogValue {
    fn from(v: &str) -> Self {
        LogValue::String(v.to_owned())
    }
}

impl From<String> for LogValue {
    fn from(v: String) -> Self {
        LogValue::String(v)
    }
}

impl From<&String> for LogValue {
    fn from(v: &String) -> Self {
        LogValue::String(v.clone())
    }
}

impl From<bool> for LogValue {
    fn from(v: bool) -> Self {
        LogValue::Bool(v)
    }
}

impl From<i32> for LogValue {
    fn from(v: i32) -> Self {
        LogValue::Int(v.into())
    }
}

impl From<i64> for LogValue {
    fn from(v: i64) -> Self {
        LogValue::Int(v)
    }
}

impl From<u32> for LogValue {
    fn from(v: u32) -> Self {
        LogValue::Uint(v.into())
    }
}

impl From<u64> for LogValue {
    fn from(v: u64) -> Self {
        LogValue::Uint(v)
    }
}

impl From<usize> for LogValue {
    fn from(v: usize) -> Self {
        LogValue::Uint(v as u64)
    }
}

/// Go's `slog.Any(key, err)` for an `error` that may be nil: its message, or `<nil>`.
pub fn error_value<E: fmt::Display + ?Sized>(err: Option<&E>) -> LogValue {
    match err {
        Some(e) => LogValue::String(e.to_string()),
        None => LogValue::String("<nil>".to_owned()),
    }
}

/// Go's `slog.Any(key, v)` for a nil-able pointer to a `LogValuer`: its value,
/// or `<nil>`.
pub fn optional_value<T: LogValuer>(v: Option<&T>) -> LogValue {
    match v {
        Some(v) => v.log_value(),
        None => LogValue::String("<nil>".to_owned()),
    }
}

/// The records of this crate's tests: the sink is global and set once, so
/// every test that reads records shares this one.
#[cfg(test)]
pub(crate) mod captured {
    use std::sync::{Mutex, PoisonError};

    use super::{Attr, Level, Record, set_min_level, set_sink};

    /// A record written: its level, message and attributes (context first) as
    /// `key=value`.
    #[derive(Debug, Clone, PartialEq)]
    pub(crate) struct Captured {
        pub level: Level,
        pub msg: String,
        pub attrs: Vec<String>,
    }

    static RECORDS: Mutex<Vec<Captured>> = Mutex::new(Vec::new());

    fn sink(r: &Record<'_>) {
        let attrs = r.context.iter().chain(r.attrs).map(Attr::to_string).collect();
        let record = Captured { level: r.level, msg: r.msg.to_owned(), attrs };
        RECORDS.lock().unwrap_or_else(PoisonError::into_inner).push(record);
    }

    /// Captures the records at info level and above, from now on.
    pub(crate) fn install() {
        set_sink(sink);
        set_min_level(Some(Level::Info));
    }

    /// The records captured that `pick` picks (other tests log too).
    pub(crate) fn records(pick: impl Fn(&Captured) -> bool) -> Vec<Captured> {
        RECORDS.lock().unwrap_or_else(PoisonError::into_inner).iter().filter(|r| pick(r)).cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins D-061: `CABBY_FILTER_LOGS` first, then `ANYCABLE_FILTER_LOGS`.
    #[test]
    fn deviation_d061_filter_logs_setting() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| (*v).to_owned())
        };
        assert_eq!(filter_logs_setting(env(&[("CABBY_FILTER_LOGS", "0"), ("ANYCABLE_FILTER_LOGS", "1")])), "0");
        assert_eq!(filter_logs_setting(env(&[("ANYCABLE_FILTER_LOGS", "1")])), "1");
        assert_eq!(filter_logs_setting(env(&[])), "");
    }

    #[test]
    fn displays_like_slog_values() {
        let v = LogValue::Group(vec![
            Attr::new("a", LogValue::Int(-1)),
            Attr::new("l", LogValue::List(vec![LogValue::String("x".into()), LogValue::Bool(true)])),
            Attr::new("m", LogValue::Map([("k".to_owned(), LogValue::Uint(2))].into())),
        ]);
        assert_eq!("[a=-1 l=[x true] m=map[k:2]]", v.to_string());
    }

    /// Records below the level are dropped before their attributes are built,
    /// so debug records on hot paths cost a level check.
    #[test]
    fn disabled_records_build_no_attributes() {
        captured::install();
        let written = || {
            captured::records(|r| r.msg.starts_with("logger-test ") && r.attrs == ["context=node", "sid=s1", "k=2"])
                .len()
        };
        let log = Logger::default().with("context", "node").with("sid", "s1");

        let mut built = 0;
        crate::log_debug!(log, "logger-test skipped", "k" => { built += 1; 2 });
        assert_eq!(0, built);
        assert_eq!(0, written());

        crate::log_info!(log, "logger-test written", "k" => { built += 1; 2 });
        assert_eq!(1, built);
        assert_eq!(1, written());
    }

    #[test]
    fn masks_by_length() {
        let f = LogFilter { enabled: true };
        assert_eq!("", f.mask_value(""));
        assert_eq!("***", f.mask_value("12345"));
        assert_eq!("1***6", f.mask_value("123456"));
        assert_eq!("12***89", f.mask_value("123456789"));
    }
}
