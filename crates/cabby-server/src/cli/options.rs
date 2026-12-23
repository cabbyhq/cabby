//! `NewConfigFromCLI` (upstream `cli/options.go`): flags, environment variables,
//! configuration files and the computed settings that depend on them.
//!
//! Precedence, as upstream gets it from urfave/cli:
//!
//! 1. defaults (`config.NewConfig`), then every flag's own default written to its
//!    destination when the flag is defined (flags without a default reset the
//!    setting to its zero value, as upstream's `withDefaults` does);
//! 2. the configuration file (`--config-path`, else the first of `./cabby.toml`,
//!    `/etc/cabby/cabby.toml`, `./anycable.toml` and `/etc/anycable/anycable.toml`,
//!    D-060), loaded in the `Before` hook;
//! 3. flags set on the command line or through their environment variables
//!    (`CABBY_<NAME>`, then `ANYCABLE_<NAME>`, then `PORT` or `REDIS_URL`, D-061;
//!    Cabby-only flags have no `ANYCABLE_*` name), applied by flag actions after
//!    the file; the command line wins over the environment.
//!
//! Presets are applied later, by the runner (`Config::load_presets`).

use std::io::Write;
use std::path::PathBuf;

use cabby_core::toml_config::go_quote;

use super::flags::{self, App, Binding, Flag, Setter, Val, env_conflict, env_var_names};
use super::{CliError, CliOption};
use crate::config::{Config, EnvMap, StartupNote};

/// Where configuration files are looked for when `--config-path` isn't given
/// (D-060). Tests point it at temporary directories.
#[derive(Debug, Clone)]
pub struct ConfigSearch {
    /// The working directory: `./cabby.toml`, `./anycable.toml`.
    pub cwd: PathBuf,
    /// The system configuration directory: `/etc/cabby/cabby.toml`,
    /// `/etc/anycable/anycable.toml`.
    pub etc: PathBuf,
}

impl Default for ConfigSearch {
    fn default() -> Self {
        Self { cwd: PathBuf::from("."), etc: PathBuf::from("/etc") }
    }
}

impl ConfigSearch {
    /// The candidates, highest rank first: Cabby's names, wherever they are,
    /// before AnyCable's.
    pub fn candidates(&self) -> [PathBuf; 4] {
        [
            self.cwd.join("cabby.toml"),
            self.etc.join("cabby").join("cabby.toml"),
            self.cwd.join("anycable.toml"),
            self.etc.join("anycable").join("anycable.toml"),
        ]
    }

    /// The first existing candidate, and the existing candidates ranked below it.
    pub fn find(&self) -> (Option<PathBuf>, Vec<PathBuf>) {
        let mut existing = self.candidates().into_iter().filter(|p| std::fs::metadata(p).is_ok());
        (existing.next(), existing.collect())
    }
}

/// Settings read from the environment outside flags, as `CABBY_<X>` then
/// `ANYCABLE_<X>` (D-061).
const NON_FLAG_ENV: &[&str] = &["FILTER_LOGS", "FLY_RPC_APP_NAME"];

/// The last line of `--help` (D-061). Cabby-only settings (D-065) have no
/// `ANYCABLE_*` name; a test checks that each one is named here.
const ENV_FOOTER: &str = "Every CABBY_* variable can also be set as ANYCABLE_* (CABBY_* takes precedence), except the Cabby-only CABBY_REQUEST_ID_AS_SESSION_ID, CABBY_IDLE_TIMEOUT, CABBY_STREAM_STALL_TIMEOUT, CABBY_SHUTDOWN_DRAIN_WINDOW, CABBY_WHISPER_COMPAT_0_5, CABBY_MAX_SUBSCRIPTIONS_PER_SESSION, CABBY_CLIENT_COMMAND_RATE, CABBY_CLIENT_COMMAND_BURST, CABBY_WHISPER_RATE, CABBY_WHISPER_BURST, CABBY_SQLITE_PATH, CABBY_REDIS_BROKER_KEY_PREFIX, CABBY_REDIS_BROKER_TIMEOUT, CABBY_REDIS_PUBSUB_CHANNEL_PREFIX, CABBY_REDIS_SENTINEL_TLS, CABBY_HTTP_BROADCAST_HOST, CABBY_RPC_DYNAMIC_CONCURRENCY, CABBY_RPC_MIN_CONCURRENCY, CABBY_RPC_MAX_CONCURRENCY, CABBY_API_HOST, CABBY_METRICS_NAMESPACE, CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX, CABBY_PUSHER_CACHE_CHANNELS, CABBY_PUSHER_WEBHOOK_*, CABBY_POLL, CABBY_POLL_PATH, CABBY_POLL_INTERVAL, CABBY_POLL_SESSION_TTL, CABBY_POLL_MAX_BODY_SIZE, CABBY_GRAPHQL, CABBY_GRAPHQL_PATH, CABBY_GRAPHQL_CHANNEL, CABBY_GRAPHQL_INIT_TIMEOUT, CABBY_GRAPHQL_PING_INTERVAL, CABBY_GRAPHQL_MAX_SUBSCRIPTIONS, CABBY_DEBUG_CONSOLE, CABBY_DEBUG_CONSOLE_* and CABBY_POSTGRES_*.";

/// The `doctor` subcommand in `--help` (run by the `cabby` executable).
const DOCTOR_USAGE: &str = "check the configuration and the services it uses, print the startup warnings, and exit \
(cabby doctor [global options]); exits 1 if a check fails";

const SERVER: &str = "SERVER:";
const SSL: &str = "SSL:";
const BROADCAST: &str = "BROADCASTING:";
const REDIS: &str = "REDIS:";
const REDISX: &str = "REDIS X BROADCAST:";
const HTTP_BROADCAST: &str = "HTTP BROADCAST:";
const NATS: &str = "NATS:";
const RPC: &str = "RPC:";
const DISCONNECTOR: &str = "DISCONNECTOR:";
const LOG: &str = "LOG:";
const METRICS: &str = "METRICS:";
const WS: &str = "WEBSOCKETS:";
const PING: &str = "PING:";
const JWT: &str = "JWT:";
const SIGNED_STREAMS: &str = "SIGNED STREAMS:";
const STATSD: &str = "STATSD:";
const EMBEDDED_NATS: &str = "EMBEDDED NATS:";
const MISC: &str = "MISC:";
const BROKER: &str = "BROKER:";
const SSE: &str = "SERVER-SENT EVENTS:";
const POLL: &str = "HTTP LONG POLLING:";
const PUSHER: &str = "PUSHER:";
const DS: &str = "DURABLE STREAMS:";
const API: &str = "API:";
const DEBUG_CONSOLE: &str = "DEBUG CONSOLE:";
const SQLITE: &str = "SQLITE:";
const REDIS_BROKER: &str = "REDIS BROKER:";
const POSTGRES: &str = "POSTGRES:";
const LIMITS: &str = "CONNECTION LIMITS:";

/// The configuration being built plus upstream's local flag destinations.
#[derive(Default)]
pub(crate) struct State {
    pub c: Config,
    cookie_filter: String,
    mtags: String,
    broadcast_adapters: String,
    metrics_filter: String,
    enats_routes: String,
    enats_gateways: String,
    presets: String,
    turbo_rails_key: String,
    cable_ready_key: String,
    turbo_rails_clear_text: bool,
    cable_ready_clear_text: bool,
    jwt_id_key: String,
    jwt_id_param: String,
    jwt_id_enforce: bool,
    no_rpc: bool,
    print_config: bool,
}

/// Parses `--metrics_tags` (`key:value,key:value`; upstream unexported `parseTags`).
/// Text after a second `:` in an entry is dropped, as upstream drops it.
///
/// # Errors
///
/// An entry without a `:` (D-018; upstream panics on an index out of range).
pub fn parse_tags(s: &str) -> Result<std::collections::HashMap<String, String>, CliError> {
    s.split(',')
        .map(|tag| {
            let mut parts = tag.split(':');
            match (parts.next(), parts.next()) {
                (Some(key), Some(value)) => Ok((key.to_owned(), value.to_owned())),
                _ => Err(CliError(format!(
                    "invalid metrics tag {} in --metrics_tags: expected key:value",
                    go_quote(tag)
                ))),
            }
        })
        .collect()
}

/// The error for an argument after the flags: a subcommand takes none, and
/// comes before the flags (other arguments are ignored, as upstream ignores
/// them).
fn misplaced_argument(app: &App, command: Option<&str>, rest: &[&str]) -> Option<String> {
    let first = *rest.first()?;
    match command {
        Some(name) => Some(format!("unexpected argument {}: {} {name} [global options]", go_quote(first), app.name)),
        None if app.commands.iter().any(|(name, _)| name == first) => {
            Some(format!("put {first} first: {} {first} [global options]", app.name))
        }
        None => None,
    }
}

/// Builds the configuration from command-line `args` (`args[0]` is the program
/// name), configuration files and `env` (upstream `NewConfigFromCLI`). Usage,
/// version, `--print-config` output and deprecation warnings go to stdout.
///
/// `Ok((config, true))` means the run was interrupted (usage, version or the
/// configuration shown) and no further action is required; upstream returns an
/// empty config for usage and version.
pub fn new_config_from_cli(args: &[&str], env: &EnvMap, opts: Vec<CliOption>) -> Result<(Config, bool), CliError> {
    new_config_from_cli_to(args, env, opts, &mut std::io::stdout().lock())
}

/// [`new_config_from_cli`] writing its output to `out`.
pub fn new_config_from_cli_to(
    args: &[&str],
    env: &EnvMap,
    opts: Vec<CliOption>,
    out: &mut dyn Write,
) -> Result<(Config, bool), CliError> {
    new_config_from_cli_with(args, env, opts, out, &ConfigSearch::default())
}

/// [`new_config_from_cli_to`] looking for configuration files where `search` says.
pub fn new_config_from_cli_with(
    args: &[&str],
    env: &EnvMap,
    opts: Vec<CliOption>,
    out: &mut dyn Write,
    search: &ConfigSearch,
) -> Result<(Config, bool), CliError> {
    let program = args.first().copied().unwrap_or_default();

    // A discovered configuration file comes first, so `--config-path` on the
    // command line (the last occurrence wins) overrides it.
    let (discovered, ranked_below) = search.find();
    let discovered = discovered.map(|p| p.display().to_string());
    let mut flag_args: Vec<&str> = Vec::with_capacity(args.len() + 2);
    if let Some(path) = &discovered {
        flag_args.extend(["--config-path", path.as_str()]);
    }

    let mut state = State { c: Config::new(), ..Default::default() };
    let mut flags = definitions(&state.c);
    flags::init_destinations(&flags, &mut state);

    let mut app = App {
        name: "cabby".to_owned(),
        version: crate::version::label(),
        usage: "Cabby, a real-time server for Rails and beyond".to_owned(),
        footer: ENV_FOOTER.to_owned(),
        commands: vec![("doctor".to_owned(), DOCTOR_USAGE.to_owned())],
    };

    for opt in opts {
        match opt {
            // An embedding application's executable runs no `cabby` subcommand.
            CliOption::Name(name) => {
                app.name = name;
                app.commands.clear();
            }
            CliOption::Version(version) => app.version = version,
            CliOption::UsageHeader(usage) => app.usage = usage,
            CliOption::CustomOptions(custom) => flags.extend(custom.into_iter().map(|f| Flag {
                required: f.required,
                ..Flag::new(&f.name, Val::Str(f.value), "", Binding::Custom(f.destination))
            })),
        }
    }

    // A subcommand comes first (`cabby doctor [global options]`).
    let command = args.get(1).copied().filter(|a| app.commands.iter().any(|(name, _)| name == a));
    flag_args.extend(args.iter().skip(if command.is_some() { 2 } else { 1 }));

    // urfave App.Setup
    if app.name.is_empty() {
        app.name = program.rsplit('/').next().unwrap_or_default().to_owned();
    }
    append_info_flags(&mut flags, !app.version.is_empty());

    let mut emit = |text: &str| {
        // Upstream ignores write errors on its output too.
        let _ = out.write_all(text.as_bytes());
    };

    let usage_error = |emit: &mut dyn FnMut(&str), err: String| {
        emit(&format!("Incorrect Usage: {err}\n\n"));
        emit(&app.help(&flags));
        Err(CliError(err))
    };

    let mut parsed = match flags::apply_env(&flags, env, &mut state) {
        Ok(parsed) => parsed,
        Err(err) => return usage_error(&mut emit, err),
    };
    let rest = match flags::parse_args(&flags, &flag_args, &mut parsed, &mut state) {
        Ok(rest) => rest,
        Err(err) => return usage_error(&mut emit, err),
    };
    if let Some(err) = misplaced_argument(&app, command, &rest) {
        return Err(CliError(err));
    }
    let non_flag_conflicts = NON_FLAG_ENV
        .iter()
        .filter_map(|name| env_conflict(&[format!("CABBY_{name}"), format!("ANYCABLE_{name}")], env));
    // A flag on the command line overrides both variables: no conflict to note.
    let env_notes: Vec<StartupNote> = parsed
        .env_conflicts
        .iter()
        .filter(|(i, _, _)| !parsed.on_cli[*i])
        .map(|(_, cabby, anycable)| (cabby.clone(), anycable.clone()))
        .chain(non_flag_conflicts)
        .map(|(cabby, anycable)| StartupNote::EnvConflict { cabby, anycable })
        .collect();

    if parsed.bool(&flags, "help") {
        emit(&app.help(&flags));
        return Ok((Config::default(), true));
    }
    if !app.version.is_empty() && parsed.bool(&flags, "version") {
        // `cabby 0.7.2 (AnyCable 1.6.23 compatible)` (D-059): the program name,
        // then the version (an embedder's `CliOption::Version` keeps its text).
        emit(&format!("{} {}\n", app.name, app.version));
        return Ok((Config::default(), true));
    }

    if let Err(err) = flags::check_required(&flags, &parsed) {
        emit(&app.help(&flags));
        return Err(CliError(err));
    }

    // Before: the configuration file.
    let mut file_notes: Vec<StartupNote> = Vec::new();
    if !parsed.bool(&flags, "ignore-config-path") {
        let path = parsed.string(&flags, "config-path");
        if !path.is_empty() {
            state.c.config_file_path = Some(path.clone().into());
            state.c.load_from_file().map_err(|e| CliError(e.0))?;
            if discovered.as_deref() == Some(path.as_str()) {
                file_notes.extend(
                    ranked_below
                        .iter()
                        .map(|p| StartupNote::IgnoredConfigFile { path: p.display().to_string(), used: path.clone() }),
                );
            }

            if parsed.bool(&flags, "strict-config") && !state.c.unknown_config_keys.is_empty() {
                return Err(CliError(format!(
                    "unknown keys in configuration file {path}: {}",
                    state.c.unknown_config_keys.join(", ")
                )));
            }
        }
    }

    flags::run_actions(&flags, &parsed, &mut state);

    let print_config = state.print_config;
    let mut c = finalize(state, &mut emit)?;
    c.startup_notes.splice(0..0, file_notes.into_iter().chain(env_notes));

    // TTLs beyond a year would overflow duration arithmetic (AnyCable 1.6.23).
    c.broker.validate().map_err(|e| CliError(e.message))?;
    check_api_secret(&c)?;
    c.rpc.check_tls().map_err(CliError)?;

    if print_config {
        emit(&c.to_toml());
        return Ok((c, true));
    }

    Ok((c, false))
}

/// The value that turns a secret off (`--http_rpc_secret=none`, ...), compared
/// exactly; the same value turns the Turbo Streams and CableReady keys off.
const NONE_SECRET: &str = cabby_core::streams::KEY_OFF;

const DEPRECATED_METRICS_LOG_INTERVAL: &str = "DEPRECATION WARNING: metrics_log_interval option is deprecated
and will be deleted in a future release of Cabby.
Use metrics_rotate_interval instead.\n";

fn deprecated(option: &str, replacement: &str) -> String {
    format!(
        "DEPRECATION WARNING: {option} option is deprecated\nand will be removed in a future release of Cabby.\n{replacement}\n"
    )
}

/// `none` cannot turn the API key off: an API without a key takes every
/// request, so the setting stops the server.
fn check_api_secret(c: &Config) -> Result<(), CliError> {
    if c.api.secret == NONE_SECRET {
        return Err(CliError(
            "--api_secret is \"none\": the API would take requests without authorization. Set a secret for it (or --secret), or remove the setting".to_owned(),
        ));
    }
    Ok(())
}

/// D-086: clears [`NONE_SECRET`] from the application secret and from the
/// secret bases a configuration file sets, before the secrets fall back to the
/// application secret, and notes each one. In AnyCable, `none` reaches the
/// secret bases.
fn clear_none_secret_bases(c: &mut Config) {
    if c.secret == NONE_SECRET {
        c.secret.clear();
        c.startup_notes.push(StartupNote::NoneSecret);
    }
    for (section, base) in [
        ("rpc", &mut c.rpc.secret_base),
        ("http_broadcast", &mut c.http_broadcast.secret_base),
        ("api", &mut c.api.secret_base),
    ] {
        if base == NONE_SECRET {
            base.clear();
            c.startup_notes.push(StartupNote::NoneSecretBase { section });
        }
    }
}

/// A list setting given as one string (Go `strings.Split`).
fn split(s: &str, sep: char) -> Vec<String> {
    s.split(sep).map(str::to_owned).collect()
}

/// The settings computed from others once every source has been read.
fn finalize(state: State, emit: &mut dyn FnMut(&str)) -> Result<Config, CliError> {
    let State {
        mut c,
        cookie_filter,
        mtags,
        broadcast_adapters,
        metrics_filter,
        enats_routes,
        enats_gateways,
        presets,
        turbo_rails_key,
        cable_ready_key,
        turbo_rails_clear_text,
        cable_ready_clear_text,
        jwt_id_key,
        jwt_id_param,
        jwt_id_enforce,
        no_rpc,
        print_config: _,
    } = state;

    if !broadcast_adapters.is_empty() {
        c.broadcast_adapters = split(&broadcast_adapters, ',');
    }

    // Lower case, from `--headers` or the configuration file.
    for header in &mut c.rpc.proxy_headers {
        *header = header.to_lowercase();
    }

    if !cookie_filter.is_empty() {
        c.rpc.proxy_cookies = split(&cookie_filter, ',');
    }

    if c.log.debug {
        c.log.log_level = "debug".to_owned();
    }

    if c.metrics.port == 0 {
        c.metrics.port = c.server.port;
    }

    if !mtags.is_empty() {
        c.metrics.tags = parse_tags(&mtags)?;
    }

    if c.metrics.log_interval > 0 {
        emit(DEPRECATED_METRICS_LOG_INTERVAL);

        if c.metrics.rotate_interval == 0 {
            c.metrics.rotate_interval = c.metrics.log_interval;
        }
    }

    if !metrics_filter.is_empty() {
        c.metrics.log_filter = Some(split(&metrics_filter, ','));
    }

    // Another metrics namespace names the StatsD prefix too, unless that is set
    // to a value of its own (D-133).
    if let Ok(namespace) = crate::metrics::namespace(&c.metrics.namespace)
        && namespace != crate::metrics::PROMETHEUS_NAMESPACE
        && c.metrics.statsd.prefix == crate::metrics::StatsdConfig::new().prefix
    {
        c.metrics.statsd.prefix = format!("{namespace}.");
    }

    if !enats_routes.is_empty() {
        c.embedded_nats.routes = split(&enats_routes, ',');
    }

    if !enats_gateways.is_empty() {
        c.embedded_nats.gateways = split(&enats_gateways, ';');
    }

    if !presets.is_empty() {
        c.user_presets = Some(split(&presets, ','));
    }

    // Automatically set the URL of the embedded NATS as the pub/sub server URL
    if c.embedded_nats.enabled && c.nats.servers == crate::nats::DEFAULT_URL {
        c.nats.servers = c.embedded_nats.service_addr.clone();
    }

    if c.disconnector_disabled {
        emit(&deprecated("disable_disconnect", "Use disconnect_mode=never instead."));
        c.app.disconnect_mode = crate::node::DISCONNECT_MODE_NEVER.to_owned();
    }

    if c.disconnect_queue.shutdown_timeout > 0 {
        emit(&deprecated("disconnect_timeout", "Use shutdown_timeout instead."));
    }

    // Various computed/dependent configuration settings.
    let defaults = Config::new();

    // If REDIS_URL is available or redisx broadcast adapter or redis broker is used
    // and no pubsub configured, enable Redis pub/sub.
    if c.pubsub_adapter == defaults.pubsub_adapter
        && (c.redis.url != defaults.redis.url || c.broadcasts("redisx") || c.broker.adapter == "redis")
    {
        c.pubsub_adapter = "redis".to_owned();
    }

    let sse_ping_interval = if c.app.ping_interval != defaults.app.ping_interval {
        c.app.ping_interval
    } else {
        crate::sse::DEFAULT_PING_INTERVAL
    };

    if c.sse.ping_interval == 0 {
        c.sse.ping_interval = sse_ping_interval;
    }

    if c.ds.sse_ping_interval == 0 {
        c.ds.sse_ping_interval = sse_ping_interval;
    }

    // Propagate allowed origins to all the components
    c.ws.allowed_origins = c.server.allowed_origins.clone();
    c.sse.allowed_origins = c.server.allowed_origins.clone();
    c.ds.allowed_origins = c.server.allowed_origins.clone();
    c.http_broadcast.cors_hosts = c.server.allowed_origins.clone();

    // Where session ids come from, for every endpoint that opens sessions (D-137).
    c.ws.request_id_as_session_id = c.server.request_id_as_session_id;
    c.sse.request_id_as_session_id = c.server.request_id_as_session_id;
    c.ds.request_id_as_session_id = c.server.request_id_as_session_id;

    // A session's pending size limit, for every endpoint that opens sessions.
    c.sse.max_pending_size = c.ws.max_pending_size;
    c.ds.max_pending_size = c.ws.max_pending_size;

    // The channel SSE and Durable Streams subscribe to streams through.
    c.sse.pubsub_channel = c.streams.pubsub_channel.clone();
    c.ds.pubsub_channel = c.streams.pubsub_channel.clone();

    c.pusher.add_cors_headers = c.http_broadcast.add_cors_headers;
    c.pusher.cors_hosts = c.http_broadcast.cors_hosts.clone();

    // Propagate Redis and NATS configs to components (upstream shares pointers to
    // the main sections; these are copies of their final values).
    if c.redis_broadcast.redis.is_none() {
        c.redis_broadcast.redis = Some(c.redis.clone());
    }

    if c.legacy_redis_broadcast.redis.is_none() {
        c.legacy_redis_broadcast.redis = Some(c.redis.clone());
    }

    if c.nats_broadcast.nats.is_none() {
        c.nats_broadcast.nats = Some(c.nats.clone());
    }

    if c.redis_pubsub.redis.is_none() {
        c.redis_pubsub.redis = Some(c.redis.clone());
    }

    // Ensure pubsub and broadcaster channels are not the same
    // when redis pub/sub broadcaster is enabled
    if c.broadcasts("redis") && c.redis_pubsub.channel == c.legacy_redis_broadcast.channel {
        emit(
            "WARNING: Same Redis channel is provided for broadcaster and pub/sub components, updating the latter one automatically\n",
        );
        c.redis_pubsub.channel = format!("{}-int", c.redis_pubsub.channel);
    }

    if c.nats_pubsub.nats.is_none() {
        c.nats_pubsub.nats = Some(c.nats.clone());
    }

    if !turbo_rails_key.is_empty() {
        emit(&deprecated("turbo_rails_key", "Use turbo_streams_secret instead."));
        c.streams.turbo_secret = turbo_rails_key;
        c.streams.turbo = true;
    }

    if turbo_rails_clear_text {
        emit(&deprecated("turbo_rails_cleartext", "It has no effect anymore, use public streams instead."));
    }

    if !cable_ready_key.is_empty() {
        emit(&deprecated("cable_ready_key", "Use cable_ready_secret instead."));
        c.streams.cable_ready_secret = cable_ready_key;
        c.streams.cable_ready = true;
    }

    if cable_ready_clear_text {
        emit(&deprecated("cable_ready_cleartext", "It has no effect anymore, use public streams instead."));
    }

    if !jwt_id_key.is_empty() {
        emit(&deprecated("jwt_id_key", "Use jwt_secret instead."));
        if c.jwt.secret.is_empty() {
            c.jwt.secret = jwt_id_key;
        }
    }

    if !jwt_id_param.is_empty() {
        emit(&deprecated("jwt_id_param", "Use jwt_param instead."));
        if c.jwt.param.is_empty() {
            c.jwt.param = jwt_id_param;
        }
    }

    if jwt_id_enforce {
        // Upstream's typo ("enfore_jwt") is part of the observable text.
        emit(&deprecated("jwt_id_enforce", "Use enfore_jwt instead."));
        c.jwt.force = true;
    }

    // Configure RPC
    if no_rpc {
        c.rpc.implementation = "none".to_owned();
    }

    // Legacy HTTP authentication stuff
    if !c.http_broadcast.secret.is_empty() {
        emit(&deprecated("http_broadcast_secret", "Use broadcast_key instead."));
    }

    if c.http_broadcast.secret.is_empty() {
        c.http_broadcast.secret = c.broadcast_key.clone();
    }

    // Fallback secrets
    clear_none_secret_bases(&mut c);
    if !c.secret.is_empty() {
        if c.streams.secret.is_empty() {
            c.streams.secret = c.secret.clone();
        }

        if c.jwt.secret.is_empty() {
            c.jwt.secret = c.secret.clone();
        }

        if c.http_broadcast.secret.is_empty() {
            c.http_broadcast.secret_base = c.secret.clone();
        }

        if c.rpc.secret.is_empty() {
            c.rpc.secret_base = c.secret.clone();
        }

        if c.pusher.secret.is_empty() {
            c.pusher.secret = c.secret.clone();
        }
    }

    // Nullify none secrets
    for secret in [
        &mut c.secret,
        &mut c.streams.secret,
        &mut c.jwt.secret,
        &mut c.rpc.secret,
        &mut c.http_broadcast.secret,
        &mut c.pusher.secret,
    ] {
        if secret == NONE_SECRET {
            secret.clear();
        }
    }

    // Configure default HTTP port
    if c.http_broadcast.port == 0 {
        c.http_broadcast.port = if c.http_broadcast.is_secured() { c.server.port } else { 8090 };
    }

    // Public streams never name the channels Pusher authorizes.
    if c.pusher.enabled() {
        c.streams.refused_public_prefixes =
            crate::pusher::AUTHORIZED_CHANNEL_PREFIXES.iter().map(|p| (*p).to_owned()).collect();
    }

    // Configure public mode and other insecure features
    if c.public_mode {
        c.skip_auth = true;
        c.streams.public = true;
        // Ensure broadcasting is also public
        c.http_broadcast.secret.clear();
        c.http_broadcast.secret_base.clear();
    }

    Ok(c)
}

// --- Flag definitions -----------------------------------------------------------

fn bool_flag(name: &str, default: bool, usage: &str, set: fn(&mut State, bool)) -> Flag {
    Flag::new(name, Val::Bool(default), usage, Binding::Action { init: true, set: Setter::Bool(set) })
}

fn int_flag(name: &str, default: i64, usage: &str, set: fn(&mut State, i64)) -> Flag {
    Flag::new(name, Val::Int(default), usage, Binding::Action { init: true, set: Setter::Int(set) })
}

fn str_flag(name: &str, default: &str, usage: &str, set: fn(&mut State, String)) -> Flag {
    Flag::new(name, Val::Str(default.to_owned()), usage, Binding::Action { init: true, set: Setter::Str(set) })
}

fn hidden(f: Flag) -> Flag {
    Flag { hidden: true, ..f }
}

fn with_env(f: Flag, env: &[&str]) -> Flag {
    Flag { env_vars: env.iter().map(|s| (*s).to_owned()).collect(), ..f }
}

/// A Cabby-only flag: its `CABBY_<NAME>` variable only, no `ANYCABLE_*` alias.
fn cabby_only(f: Flag) -> Flag {
    let env = flags::env_var_name(&f.name);
    with_env(f, &[env.as_str()])
}

/// Upstream `withDefaults`: the help category and, unless set, the
/// `CABBY_<NAME>` and `ANYCABLE_<NAME>` environment variables (D-061).
fn with_defaults(category: &'static str, flags: Vec<Flag>) -> Vec<Flag> {
    flags
        .into_iter()
        .map(|mut f| {
            f.category = category;
            if f.env_vars.is_empty() {
                f.env_vars = env_var_names(&f.name);
            }
            f
        })
        .collect()
}

/// Clamps Go `int` values into narrower Rust setting types.
fn clamp<T: TryFrom<i64> + Default>(v: i64, max: T) -> T {
    T::try_from(v).unwrap_or(if v < 0 { T::default() } else { max })
}

pub(super) fn append_info_flags(flags: &mut Vec<Flag>, version: bool) {
    flags.push(Flag {
        aliases: vec!["h".to_owned()],
        no_default_text: true,
        ..Flag::new("help", Val::Bool(false), "show help", Binding::Unbound)
    });
    if version {
        flags.push(Flag {
            aliases: vec!["v".to_owned()],
            no_default_text: true,
            ..Flag::new("version", Val::Bool(false), "print the version", Binding::Unbound)
        });
    }
}

/// Every flag, in upstream order (help and version are appended by the app).
pub(super) fn definitions(c: &Config) -> Vec<Flag> {
    let mut flags = vec![
        Flag::new("ignore-config-path", Val::Bool(false), "Ignore configuration files", Binding::Unbound),
        Flag::new("config-path", Val::Str(String::new()), "Path to the TOML configuration file", Binding::Unbound),
        with_env(
            Flag::new(
                "strict-config",
                Val::Bool(false),
                "Fail if the configuration file contains unknown keys",
                Binding::Unbound,
            ),
            &["CABBY_STRICT_CONFIG", "ANYCABLE_STRICT_CONFIG"],
        ),
        Flag::new(
            "print-config",
            Val::Bool(false),
            "Print configuration, secrets included, and exit",
            Binding::Plain(Setter::Bool(|s, v| s.print_config = v)),
        ),
    ];

    flags.extend(server_flags(c));
    flags.extend(ssl_flags());
    flags.extend(broadcast_flags(c));
    flags.extend(broker_flags(c));
    flags.extend(sqlite_flags(c));
    flags.extend(redis_broker_flags(c));
    flags.extend(postgres_flags(c));
    flags.extend(redis_flags(c));
    flags.extend(redis_broadcast_flags(c));
    flags.extend(http_broadcast_flags(c));
    flags.extend(nats_flags(c));
    flags.extend(rpc_flags(c));
    flags.extend(disconnector_flags(c));
    flags.extend(log_flags(c));
    flags.extend(metrics_flags(c));
    flags.extend(ws_flags(c));
    flags.extend(ping_flags(c));
    flags.extend(limits_flags(c));
    flags.extend(jwt_flags(c));
    flags.extend(signed_streams_flags(c));
    flags.extend(statsd_flags(c));
    flags.extend(embedded_nats_flags(c));
    flags.extend(sse_flags(c));
    flags.extend(poll_flags(c));
    flags.extend(graphql_flags(c));
    flags.extend(pusher_flags(c));
    flags.extend(ds_flags(c));
    flags.extend(api_flags(c));
    flags.extend(debug_console_flags(c));
    flags.extend(misc_flags());

    flags
}

fn server_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        SERVER,
        vec![
            str_flag("host", &c.server.host, "Server host", |s, v| s.c.server.host = v),
            with_env(
                int_flag("port", c.server.port, "Server port", |s, v| s.c.server.port = v),
                &["CABBY_PORT", "ANYCABLE_PORT", "PORT"],
            ),
            str_flag(
                "allowed_origins",
                "",
                r#"Accept requests only from specified origins, e.g., "www.example.com,*example.io". No check is performed if empty"#,
                |s, v| s.c.server.allowed_origins = v,
            ),
            // Cabby only (D-137): no `ANYCABLE_*` alias.
            cabby_only(bool_flag(
                "request_id_as_session_id",
                c.server.request_id_as_session_id,
                "Use a valid X-Request-ID header as the session id; otherwise the server generates every session id (Cabby only)",
                |s, v| s.c.server.request_id_as_session_id = v,
            )),
            str_flag("secret", &c.secret, "A common secret key used by all features by default", |s, v| s.c.secret = v),
            str_flag("broadcast_key", &c.broadcast_key, "An authentication key for broadcast requests", |s, v| {
                s.c.broadcast_key = v
            }),
            bool_flag(
                "public",
                c.public_mode,
                "[DANGER ZONE] Run server in the public mode allowing all connections and stream subscriptions",
                |s, v| s.c.public_mode = v,
            ),
            bool_flag("noauth", c.skip_auth, "[DANGER ZONE] Disable client authentication over RPC", |s, v| {
                s.c.skip_auth = v
            }),
            int_flag("max-conn", 0, "Limit simultaneous server connections (0 – without limit)", |s, v| {
                s.c.server.max_conn = v
            }),
            cabby_only(int_flag(
                "idle_timeout",
                c.server.idle_timeout,
                "Close an HTTP keep-alive connection that waits longer than this for its next request, in seconds (0 – without limit) (Cabby only)",
                |s, v| s.c.server.idle_timeout = v,
            )),
            cabby_only(int_flag(
                "stream_stall_timeout",
                c.server.stream_stall_timeout,
                "Close an SSE or Durable Streams stream whose client takes no bytes for this long while data waits, in seconds (0 – without limit) (Cabby only)",
                |s, v| s.c.server.stream_stall_timeout = v,
            )),
            str_flag(
                "path",
                &c.ws.paths.join(","),
                "WebSocket endpoint path (you can specify multiple paths using comma as separator)",
                |s, v| {
                    if !v.is_empty() {
                        s.c.ws.paths = split(&v, ',');
                    }
                },
            ),
            str_flag("health-path", &c.server.health_path, "HTTP health endpoint path", |s, v| {
                s.c.server.health_path = v
            }),
            int_flag("shutdown_timeout", c.app.shutdown_timeout, "Graceful shutdown timeout (in seconds)", |s, v| {
                s.c.app.shutdown_timeout = v
            }),
            hidden(int_flag(
                "shutdown_pool_size",
                c.app.shutdown_disconnect_pool_size,
                "The number of goroutines to use for disconnect calls on shutdown",
                |s, v| s.c.app.shutdown_disconnect_pool_size = v,
            )),
            int_flag("shutdown_delay", c.app.shutdown_delay, "Sleep time before shutting down (in seconds)", |s, v| {
                s.c.app.shutdown_delay = v
            }),
            cabby_only(int_flag(
                "shutdown_drain_window",
                c.app.shutdown_drain_window,
                "After the shutdown delay, close the connections over this many seconds, each at a random time (0 – all at once) (Cabby only)",
                |s, v| s.c.app.shutdown_drain_window = v,
            )),
            hidden(Flag::new(
                "node_id",
                Val::Str(c.id.clone()),
                "Unique node identifier",
                Binding::Action {
                    init: false,
                    set: Setter::Str(|s, v| {
                        s.c.id = v;
                        s.c.user_provided_id = true;
                    }),
                },
            )),
        ],
    )
}

fn ssl_flags() -> Vec<Flag> {
    with_defaults(
        SSL,
        vec![
            str_flag("ssl_cert", "", "SSL certificate path", |s, v| s.c.server.ssl.cert_path = v),
            str_flag("ssl_key", "", "SSL private key path", |s, v| s.c.server.ssl.key_path = v),
        ],
    )
}

fn broadcast_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        BROADCAST,
        vec![
            str_flag(
                "broadcast_adapter",
                "",
                "Broadcasting adapter to use (http, redisx, redis, nats or postgres). You can specify multiple at once via a comma-separated list",
                |s, v| s.broadcast_adapters = v,
            ),
            str_flag(
                "broker",
                &c.broker.adapter,
                "Broker engine to use (memory, nats, sqlite, redis or postgres)",
                |s, v| s.c.broker.adapter = v,
            ),
            str_flag("pubsub", &c.pubsub_adapter, "Pub/Sub adapter to use (redis, nats or postgres)", |s, v| {
                s.c.pubsub_adapter = v
            }),
            str_flag("redis_channel", &c.legacy_redis_broadcast.channel, "Redis channel for broadcasts", |s, v| {
                s.c.legacy_redis_broadcast.channel = v
            }),
            str_flag("nats_channel", &c.nats_broadcast.channel, "NATS channel for broadcasts", |s, v| {
                s.c.nats_broadcast.channel = v
            }),
            hidden(int_flag(
                "hub_gopool_size",
                c.app.hub_gopool_size,
                "The size of the goroutines pool to broadcast messages",
                |s, v| s.c.app.hub_gopool_size = v,
            )),
        ],
    )
}

fn broker_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        BROKER,
        vec![
            int_flag(
                "history_limit",
                i64::try_from(c.broker.history_limit).unwrap_or(i64::MAX),
                "Max number of messages to keep in the stream's history",
                |s, v| s.c.broker.history_limit = clamp(v, usize::MAX),
            ),
            int_flag("history_ttl", c.broker.history_ttl, "TTL for messages in streams history (seconds)", |s, v| {
                s.c.broker.history_ttl = v
            }),
            int_flag(
                "sessions_ttl",
                c.broker.sessions_ttl,
                "TTL for expired/disconnected sessions (seconds)",
                |s, v| s.c.broker.sessions_ttl = v,
            ),
            int_flag("presence_ttl", c.broker.presence_ttl, "TTL for presence information (seconds)", |s, v| {
                s.c.broker.presence_ttl = v
            }),
        ],
    )
}

/// The SQLite broker (Cabby only, D-065): `CABBY_SQLITE_PATH`, no `ANYCABLE_*` alias.
fn sqlite_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        SQLITE,
        vec![cabby_only(str_flag(
            "sqlite_path",
            &c.sqlite.path,
            "Database file for --broker=sqlite (Cabby only)",
            |s, v| s.c.sqlite.path = v,
        ))],
    )
}

/// The Redis broker (Cabby only, D-069): `CABBY_REDIS_BROKER_*`, no `ANYCABLE_*` alias.
fn redis_broker_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        REDIS_BROKER,
        vec![
            cabby_only(str_flag(
                "redis_broker_key_prefix",
                &c.redis_broker.key_prefix,
                "Prefix of the keys --broker=redis writes (Cabby only)",
                |s, v| s.c.redis_broker.key_prefix = v,
            )),
            cabby_only(int_flag(
                "redis_broker_timeout",
                c.redis_broker.timeout,
                "Timeout of one --broker=redis operation (seconds, Cabby only)",
                |s, v| s.c.redis_broker.timeout = v,
            )),
        ],
    )
}

/// The Postgres adapters (Cabby only, D-070, D-071): `CABBY_POSTGRES_*`, no
/// `ANYCABLE_*` aliases.
fn postgres_flags(c: &Config) -> Vec<Flag> {
    let p = &c.postgres;
    with_defaults(
        POSTGRES,
        vec![
            cabby_only(str_flag(
                "postgres_url",
                &p.url,
                "Postgres connection URL for the postgres adapters (Cabby only)",
                |s, v| s.c.postgres.url = v,
            )),
            cabby_only(str_flag("postgres_schema", &p.schema, "Postgres schema for Cabby's tables", |s, v| {
                s.c.postgres.schema = v
            })),
            cabby_only(str_flag(
                "postgres_table_prefix",
                &p.table_prefix,
                "Prefix for Cabby's Postgres table names",
                |s, v| s.c.postgres.table_prefix = v,
            )),
            cabby_only(str_flag("postgres_channel", &p.channel, "Base Postgres LISTEN/NOTIFY channel name", |s, v| {
                s.c.postgres.channel = v
            })),
            cabby_only(bool_flag(
                "postgres_auto_migrate",
                p.auto_migrate,
                "Create Cabby's Postgres tables at startup",
                |s, v| s.c.postgres.auto_migrate = v,
            )),
            cabby_only(int_flag(
                "postgres_keepalive_interval",
                p.keepalive_interval,
                "Heartbeat interval of the Postgres LISTEN connection (seconds, 0 to disable)",
                |s, v| s.c.postgres.keepalive_interval = v,
            )),
            cabby_only(bool_flag(
                "postgres_tls_verify",
                p.tls_verify,
                "Verify the Postgres server's TLS certificate",
                |s, v| s.c.postgres.tls_verify = v,
            )),
            cabby_only(str_flag(
                "postgres_tls_ca_cert_path",
                &p.tls_ca_cert_path,
                "CA certificates (PEM file) to verify the Postgres server with",
                |s, v| s.c.postgres.tls_ca_cert_path = v,
            )),
            cabby_only(bool_flag(
                "postgres_unlogged",
                p.unlogged,
                "Create Cabby's ephemeral Postgres tables as UNLOGGED",
                |s, v| s.c.postgres.unlogged = v,
            )),
        ],
    )
}

fn redis_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        REDIS,
        vec![
            with_env(
                str_flag("redis_url", &c.redis.url, "Redis url", |s, v| s.c.redis.url = v),
                &["CABBY_REDIS_URL", "ANYCABLE_REDIS_URL", "REDIS_URL"],
            ),
            str_flag(
                "redis_sentinels",
                "",
                "Comma separated list of sentinel hosts, format: 'hostname:port,..'",
                |s, v| s.c.redis.sentinels = v,
            ),
            hidden(int_flag(
                "redis_sentinel_discovery_interval",
                c.redis.sentinel_discovery_interval,
                "Interval to rediscover sentinels in seconds",
                |s, v| s.c.redis.sentinel_discovery_interval = v,
            )),
            hidden(int_flag(
                "redis_keepalive_interval",
                c.redis.keepalive_ping_interval,
                "Interval to periodically ping Redis to make sure it's alive",
                |s, v| s.c.redis.keepalive_ping_interval = v,
            )),
            bool_flag(
                "redis_tls_verify",
                c.redis.tls_verify,
                "Verify Redis server TLS certificate (only if URL protocol is rediss://)",
                |s, v| s.c.redis.tls_verify = v,
            ),
            str_flag(
                "redis_tls_ca_cert_path",
                "",
                "Path to the CA certificate file to verify the Redis server certificate",
                |s, v| s.c.redis.tls_ca_cert_path = v,
            ),
            str_flag(
                "redis_tls_client_cert_path",
                "",
                "Path to the client TLS certificate file for mutual TLS with Redis",
                |s, v| s.c.redis.tls_client_cert_path = v,
            ),
            str_flag(
                "redis_tls_client_key_path",
                "",
                "Path to the client TLS private key file for mutual TLS with Redis",
                |s, v| s.c.redis.tls_client_key_path = v,
            ),
            cabby_only(str_flag(
                "redis_pubsub_channel_prefix",
                &c.redis_pubsub.channel_prefix,
                "Prefix of the Redis pub/sub channels, so applications can share one Redis (Cabby only)",
                |s, v| s.c.redis_pubsub.channel_prefix = v,
            )),
            // Cabby only (D-115): no `ANYCABLE_*` alias.
            cabby_only(bool_flag(
                "redis_sentinel_tls",
                c.redis.sentinel_tls,
                "Use TLS for the connections to the Redis Sentinel nodes too (Cabby only)",
                |s, v| s.c.redis.sentinel_tls = v,
            )),
            hidden(bool_flag("redis_disable_cache", c.redis.disable_cache, "Disable client-side caching", |s, v| {
                s.c.redis.disable_cache = v
            })),
        ],
    )
}

fn redis_broadcast_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        REDISX,
        vec![
            str_flag("redisx_stream", &c.redis_broadcast.stream, "Redis X broadcaster stream name", |s, v| {
                s.c.redis_broadcast.stream = v
            }),
            hidden(str_flag(
                "redisx_group",
                &c.redis_broadcast.group,
                "Redis X broadcaster consumer group name",
                |s, v| s.c.redis_broadcast.group = v,
            )),
            hidden(int_flag(
                "redisx_read_block_milliseconds",
                c.redis_broadcast.stream_read_block_milliseconds,
                "Redis stream read wait time in milliseconds",
                |s, v| s.c.redis_broadcast.stream_read_block_milliseconds = v,
            )),
        ],
    )
}

fn http_broadcast_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        HTTP_BROADCAST,
        vec![
            int_flag("http_broadcast_port", c.http_broadcast.port, "HTTP pub/sub server port", |s, v| {
                s.c.http_broadcast.port = v
            }),
            str_flag("http_broadcast_path", &c.http_broadcast.path, "HTTP pub/sub endpoint path", |s, v| {
                s.c.http_broadcast.path = v
            }),
            cabby_only(str_flag(
                "http_broadcast_host",
                &c.http_broadcast.host,
                "HTTP pub/sub server host (default: --host with a secret, else 127.0.0.1)",
                |s, v| s.c.http_broadcast.host = v,
            )),
            int_flag(
                "http_broadcast_max_body_size",
                c.http_broadcast.max_body_size,
                "Maximum size (in bytes) of an HTTP broadcast request body (0 = unlimited)",
                |s, v| s.c.http_broadcast.max_body_size = v,
            ),
            hidden(str_flag("http_broadcast_secret", "", "[Deprecated] HTTP pub/sub authorization secret", |s, v| {
                s.c.http_broadcast.secret = v
            })),
            hidden(bool_flag("http_broadcast_cors", false, "", |s, v| s.c.http_broadcast.add_cors_headers = v)),
        ],
    )
}

fn nats_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        NATS,
        vec![
            str_flag("nats_servers", &c.nats.servers, "Comma separated list of NATS cluster servers", |s, v| {
                s.c.nats.servers = v
            }),
            hidden(bool_flag(
                "nats_dont_randomize_servers",
                false,
                "Pass this option to disable NATS servers randomization during (re-)connect",
                |s, v| s.c.nats.dont_randomize_servers = v,
            )),
        ],
    )
}

fn embedded_nats_flags(c: &Config) -> Vec<Flag> {
    let e = &c.embedded_nats;
    with_defaults(
        EMBEDDED_NATS,
        vec![
            bool_flag("embed_nats", e.enabled, "Enable embedded NATS server and use it for pub/sub", |s, v| {
                s.c.embedded_nats.enabled = v
            }),
            hidden(str_flag("enats_addr", &e.service_addr, "NATS server bind address", |s, v| {
                s.c.embedded_nats.service_addr = v
            })),
            hidden(str_flag("enats_cluster", &e.cluster_addr, "NATS cluster service bind address", |s, v| {
                s.c.embedded_nats.cluster_addr = v
            })),
            str_flag("enats_cluster_name", &e.cluster_name, "NATS cluster name", |s, v| {
                s.c.embedded_nats.cluster_name = v
            }),
            str_flag("enats_cluster_routes", "", "Comma-separated list of known cluster addresses", |s, v| {
                s.enats_routes = v
            }),
            hidden(str_flag("enats_gateway", &e.gateway_addr, "NATS gateway bind address", |s, v| {
                s.c.embedded_nats.gateway_addr = v
            })),
            str_flag(
                "enats_gateways",
                "",
                "Semicolon-separated list of known gateway configurations: name_a:gateway_1,gateway_2;name_b:gateway_4",
                |s, v| s.enats_gateways = v,
            ),
            str_flag("enats_gateway_advertise", &e.gateway_advertise, "NATS gateway advertise address", |s, v| {
                s.c.embedded_nats.gateway_advertise = v
            }),
            hidden(str_flag(
                "enats_store_dir",
                &e.store_dir,
                "Embedded NATS store directory (for JetStream)",
                |s, v| s.c.embedded_nats.store_dir = v,
            )),
            str_flag(
                "enats_server_name",
                &e.name,
                "Embedded NATS unique server name (required for JetStream), auto-generated by default",
                |s, v| s.c.embedded_nats.name = v,
            ),
            hidden(bool_flag("enats_debug", false, "Enable NATS server logs", |s, v| s.c.embedded_nats.debug = v)),
            hidden(bool_flag("enats_trace", false, "Enable NATS server protocol trace logs", |s, v| {
                s.c.embedded_nats.trace = v
            })),
            int_flag(
                "enats_max_payload",
                0,
                "Maximum message payload size in bytes (default: 1048576 = 1MB)",
                |s, v| s.c.embedded_nats.max_payload = v,
            ),
        ],
    )
}

fn rpc_flags(c: &Config) -> Vec<Flag> {
    let r = &c.rpc;
    with_defaults(
        RPC,
        vec![
            str_flag("rpc_host", &r.host, "RPC service address (full URL in case of HTTP RPC)", |s, v| {
                s.c.rpc.host = v
            }),
            bool_flag("norpc", false, "Disable RPC component and run server in the standalone mode", |s, v| {
                s.no_rpc = v
            }),
            int_flag(
                "rpc_concurrency",
                r.concurrency,
                "Max number of concurrent RPC request; should be slightly less than the RPC server concurrency",
                |s, v| s.c.rpc.concurrency = v,
            ),
            cabby_only(bool_flag(
                "rpc_dynamic_concurrency",
                r.dynamic_concurrency,
                "Adapt the RPC limit to load, latency and errors, starting at --rpc_concurrency",
                |s, v| s.c.rpc.dynamic_concurrency = v,
            )),
            cabby_only(int_flag(
                "rpc_min_concurrency",
                r.min_concurrency,
                "Minimum concurrent RPC calls in dynamic mode",
                |s, v| s.c.rpc.min_concurrency = v,
            )),
            cabby_only(int_flag(
                "rpc_max_concurrency",
                r.max_concurrency,
                "Maximum concurrent RPC calls in dynamic mode (0 selects the larger of 100 and twice the initial limit)",
                |s, v| s.c.rpc.max_concurrency = v,
            )),
            hidden(bool_flag("rpc_enable_tls", false, "Enable client-side TLS with the RPC server", |s, v| {
                s.c.rpc.enable_tls = v
            })),
            hidden(bool_flag("rpc_tls_verify", true, "Whether to verify the RPC server certificate", |s, v| {
                s.c.rpc.tls_verify = v
            })),
            hidden(str_flag(
                "rpc_tls_root_ca",
                "",
                "CA root certificate file path or contents in PEM format (if not set, system CAs will be used)",
                |s, v| s.c.rpc.tls_root_ca = v,
            )),
            hidden(int_flag(
                "rpc_max_call_recv_size",
                r.max_recv_size,
                "Override default MaxCallRecvMsgSize for the gRPC client and the HTTP RPC response body limit, 16 MiB by default (bytes)",
                |s, v| s.c.rpc.max_recv_size = v,
            )),
            hidden(int_flag(
                "rpc_max_call_send_size",
                r.max_send_size,
                "Override default MaxCallSendMsgSize for RPC client (bytes)",
                |s, v| s.c.rpc.max_send_size = v,
            )),
            int_flag("rpc_request_timeout", r.request_timeout, "RPC requests timeout (in ms)", |s, v| {
                s.c.rpc.request_timeout = v
            }),
            hidden(int_flag("rpc_command_timeout", r.command_timeout, "RPC commands timeout (in ms)", |s, v| {
                s.c.rpc.command_timeout = v
            })),
            int_flag(
                "rpc_wait_timeout",
                r.wait_timeout,
                "Max time to wait in an RPC queue (in ms); zero means no limit",
                |s, v| s.c.rpc.wait_timeout = v,
            ),
            str_flag("headers", &r.proxy_headers.join(","), "List of headers to proxy to RPC", |s, v| {
                s.c.rpc.proxy_headers = split(&v, ',')
            }),
            str_flag("proxy-cookies", "", "Cookie keys to send to RPC, default is all", |s, v| s.cookie_filter = v),
            hidden(str_flag("rpc_impl", &r.implementation, "RPC implementation (grpc, http)", |s, v| {
                s.c.rpc.implementation = v
            })),
            str_flag("http_rpc_secret", &r.secret, "Authentication secret for RPC over HTTP", |s, v| {
                s.c.rpc.secret = v
            }),
            hidden(int_flag(
                "http_rpc_timeout",
                r.http_request_timeout,
                "[DEPRECATED] HTTP RPC timeout (in ms)",
                |s, v| s.c.rpc.http_request_timeout = v,
            )),
        ],
    )
}

fn disconnector_flags(c: &Config) -> Vec<Flag> {
    let q = &c.disconnect_queue;
    with_defaults(
        DISCONNECTOR,
        vec![
            str_flag(
                "disconnect_mode",
                &c.app.disconnect_mode,
                "Define when to call Disconnect callback (always, never, auto)",
                |s, v| s.c.app.disconnect_mode = v,
            ),
            hidden(int_flag("disconnect_rate", q.rate, "Max number of Disconnect calls per second", |s, v| {
                s.c.disconnect_queue.rate = v
            })),
            int_flag("disconnect_workers_num", q.workers_num, "The number of concurrent Disconnect calls", |s, v| {
                s.c.disconnect_queue.workers_num = v
            }),
            int_flag(
                "max_disconnect_backlog_size",
                q.max_backlog,
                "The max size of the disconnect requests queue; over limit discards new items",
                |s, v| s.c.disconnect_queue.max_backlog = v,
            ),
            hidden(int_flag(
                "disconnect_backlog_size",
                q.backlog,
                "DEPRECATED: The size of the channel's buffer for disconnect requests",
                |s, v| s.c.disconnect_queue.backlog = v,
            )),
            hidden(int_flag(
                "disconnect_timeout",
                q.shutdown_timeout,
                "[DEPRECATED] Graceful shutdown timeout (in seconds)",
                |s, v| s.c.disconnect_queue.shutdown_timeout = v,
            )),
            hidden(bool_flag(
                "disable_disconnect",
                false,
                "[Deprecated] Disable calling Disconnect callback",
                |s, v| s.c.disconnector_disabled = v,
            )),
        ],
    )
}

fn log_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        LOG,
        vec![
            str_flag("log_level", &c.log.log_level, "Set logging level (debug/info/warn/error)", |s, v| {
                s.c.log.log_level = v
            }),
            str_flag("log_format", &c.log.log_format, "Set logging format (text/json)", |s, v| s.c.log.log_format = v),
            bool_flag("debug", c.log.debug, "Enable debug mode (more verbose logging)", |s, v| s.c.log.debug = v),
        ],
    )
}

fn metrics_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        METRICS,
        vec![
            bool_flag("metrics_log", false, "Enable metrics logging (with info level)", |s, v| s.c.metrics.log = v),
            int_flag(
                "metrics_rotate_interval",
                c.metrics.rotate_interval,
                "Specify how often flush metrics to writers (logs, statsd) (in seconds)",
                |s, v| s.c.metrics.rotate_interval = v,
            ),
            hidden(int_flag(
                "metrics_log_interval",
                c.metrics.log_interval,
                "DEPRECATED. Specify how often flush metrics logs (in seconds)",
                |s, v| s.c.metrics.log_interval = v,
            )),
            str_flag(
                "metrics_log_filter",
                "",
                "Specify list of metrics to print to log (to reduce the output)",
                |s, v| s.metrics_filter = v,
            ),
            hidden(str_flag(
                "metrics_log_formatter",
                "",
                "Specify the path to custom Ruby formatter script (only supported on MacOS and Linux)",
                |s, v| s.c.metrics.log_formatter = v,
            )),
            str_flag("metrics_http", "", "Enable HTTP metrics endpoint at the specified path", |s, v| {
                s.c.metrics.http = v
            }),
            str_flag("metrics_host", "", "Server host for metrics endpoint", |s, v| s.c.metrics.host = v),
            int_flag(
                "metrics_port",
                0,
                "Server port for metrics endpoint, the same as for main server by default",
                |s, v| s.c.metrics.port = v,
            ),
            str_flag(
                "metrics_tags",
                "",
                "Comma-separated list of default (global) tags to add to every metric",
                |s, v| s.mtags = v,
            ),
            int_flag(
                "stats_refresh_interval",
                c.app.stats_refresh_interval,
                "How often to refresh the server stats (in seconds)",
                |s, v| s.c.app.stats_refresh_interval = v,
            ),
            // Cabby only (D-133): no `ANYCABLE_*` alias.
            cabby_only(str_flag(
                "metrics_namespace",
                &c.metrics.namespace,
                "Metrics namespace, anycable_go or cabby: the prefix of Prometheus metric names and of the default StatsD prefix (Cabby only)",
                |s, v| s.c.metrics.namespace = v,
            )),
        ],
    )
}

fn ws_flags(c: &Config) -> Vec<Flag> {
    let w = &c.ws;
    with_defaults(
        WS,
        vec![
            hidden(int_flag(
                "read_buffer_size",
                w.read_buffer_size,
                "WebSocket connection read buffer size",
                |s, v| s.c.ws.read_buffer_size = v,
            )),
            hidden(int_flag(
                "write_buffer_size",
                w.write_buffer_size,
                "WebSocket connection write buffer size",
                |s, v| s.c.ws.write_buffer_size = v,
            )),
            hidden(int_flag("max_message_size", w.max_message_size, "Maximum size of a message in bytes", |s, v| {
                s.c.ws.max_message_size = v
            })),
            int_flag(
                "ws_write_timeout",
                w.write_timeout,
                "Maximum time to wait for a write operation to complete",
                |s, v| s.c.ws.write_timeout = v,
            ),
            Flag::new(
                "ws_max_pending_size",
                Val::Uint(w.max_pending_size),
                "Maximum size (in bytes) of the write queue for a session before it's considered slow and disconnected (0 = unlimited)",
                Binding::Action { init: true, set: Setter::Uint(|s, v| s.c.ws.max_pending_size = v) },
            ),
            hidden(bool_flag(
                "enable_ws_compression",
                false,
                "Enable experimental WebSocket per message compression",
                |s, v| s.c.ws.enable_compression = v,
            )),
        ],
    )
}

fn ping_flags(c: &Config) -> Vec<Flag> {
    let a = &c.app;
    with_defaults(
        PING,
        vec![
            int_flag("ping_interval", a.ping_interval, "Action Cable ping interval (in seconds)", |s, v| {
                s.c.app.ping_interval = v
            }),
            hidden(str_flag(
                "ping_timestamp_precision",
                &a.ping_timestamp_precision,
                "Precision for timestamps in ping messages (s, ms, ns)",
                |s, v| s.c.app.ping_timestamp_precision = v,
            )),
            int_flag(
                "pong_timeout",
                a.pong_timeout,
                "How long to wait for a pong response before disconnecting the client (in seconds). Zero means no pongs required",
                |s, v| s.c.app.pong_timeout = v,
            ),
            bool_flag(
                "enable_native_pings",
                a.enable_native_ping,
                "Send native pings (e.g., WebSocket ping frames) along with application-level pings to keepalive clients using custom protocols",
                |s, v| s.c.app.enable_native_ping = v,
            ),
        ],
    )
}

/// Per-connection limits (D-200), Cabby only: no `ANYCABLE_*` aliases.
fn limits_flags(c: &Config) -> Vec<Flag> {
    let a = &c.app;
    with_defaults(
        LIMITS,
        vec![
            cabby_only(int_flag(
                "max_subscriptions_per_session",
                a.max_subscriptions_per_session,
                "The most subscriptions a client connection holds (0 – without limit) (Cabby only)",
                |s, v| s.c.app.max_subscriptions_per_session = v,
            )),
            cabby_only(int_flag(
                "client_command_rate",
                a.client_command_rate,
                "Commands a client connection may send per second; giving up a subscription or presence it holds is never refused (0 – without limit) (Cabby only)",
                |s, v| s.c.app.client_command_rate = v,
            )),
            cabby_only(int_flag(
                "client_command_burst",
                a.client_command_burst,
                "Commands a client connection may send at once (0 – the rate) (Cabby only)",
                |s, v| s.c.app.client_command_burst = v,
            )),
            cabby_only(int_flag(
                "whisper_rate",
                a.whisper_rate,
                "Whispers and Pusher client events a client connection may send per second (0 – without limit) (Cabby only)",
                |s, v| s.c.app.whisper_rate = v,
            )),
            cabby_only(int_flag(
                "whisper_burst",
                a.whisper_burst,
                "Whispers and Pusher client events a client connection may send at once (0 – the rate) (Cabby only)",
                |s, v| s.c.app.whisper_burst = v,
            )),
        ],
    )
}

fn jwt_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        JWT,
        vec![
            hidden(str_flag("jwt_id_key", "", "[Deprecated]", |s, v| s.jwt_id_key = v)),
            str_flag("jwt_secret", "", "The encryption key used to verify JWT tokens", |s, v| s.c.jwt.secret = v),
            hidden(str_flag("jwt_id_param", "", "[Deprecated]", |s, v| s.jwt_id_param = v)),
            str_flag(
                "jwt_param",
                &c.jwt.param,
                "The name of a query string param or an HTTP header carrying a token",
                |s, v| s.c.jwt.param = v,
            ),
            hidden(bool_flag("jwt_id_enforce", false, "[Deprecated]", |s, v| s.jwt_id_enforce = v)),
            bool_flag("enforce_jwt", false, "Whether to enforce token presence for all connections", |s, v| {
                s.c.jwt.force = v
            }),
        ],
    )
}

fn signed_streams_flags(c: &Config) -> Vec<Flag> {
    let st = &c.streams;
    with_defaults(
        SIGNED_STREAMS,
        vec![
            str_flag("streams_secret", "", "Secret you use to sign stream names", |s, v| s.c.streams.secret = v),
            bool_flag("public_streams", false, "Enable public (unsigned) streams", |s, v| s.c.streams.public = v),
            bool_flag("streams_whisper", st.whisper, "Enable whispering for signed pub/sub streams", |s, v| {
                s.c.streams.whisper = v
            }),
            bool_flag(
                "no_pubsub_channel",
                false,
                "Disable the pub/sub channel ($pubsub), i.e., direct subscriptions to signed and public streams",
                |s, v| {
                    if v {
                        s.c.streams.pubsub_channel.clear();
                    }
                },
            ),
            bool_flag(
                "no_streams_whisper",
                st.no_whisper,
                "Disable whispering for all pub/sub streams (including public ones)",
                |s, v| s.c.streams.no_whisper = v,
            ),
            cabby_only(bool_flag(
                "whisper_compat_0_5",
                c.app.whisper_compat_0_5,
                "While upgrading from Cabby 0.5: also send whispers in the form Cabby 0.5 servers deliver (Cabby only)",
                |s, v| s.c.app.whisper_compat_0_5 = v,
            )),
            bool_flag(
                "streams_presence",
                st.presence,
                "Enable presence for pub/sub streams, public ones included",
                |s, v| s.c.streams.presence = v,
            ),
            bool_flag("turbo_streams", st.turbo, "Enable Turbo Streams support", |s, v| s.c.streams.turbo = v),
            bool_flag("cable_ready", st.cable_ready, "Enable Cable Ready support", |s, v| s.c.streams.cable_ready = v),
            hidden(str_flag("turbo_rails_key", "", "[Deprecated]", |s, v| s.turbo_rails_key = v)),
            str_flag("turbo_streams_secret", "", "A custom secret to verify Turbo Streams", |s, v| {
                s.c.streams.turbo_secret = v
            }),
            hidden(bool_flag(
                "turbo_rails_cleartext",
                false,
                "[DEPRECATED] Enable Turbo Streams fastlane without stream names signing",
                |s, v| s.turbo_rails_clear_text = v,
            )),
            hidden(str_flag("cable_ready_key", "", "[Deprecated]", |s, v| s.cable_ready_key = v)),
            str_flag("cable_ready_secret", "", "A custom secret to verify CableReady streams", |s, v| {
                s.c.streams.cable_ready_secret = v
            }),
            hidden(bool_flag(
                "cable_ready_cleartext",
                false,
                "[DEPRECATED] Enable Cable Ready fastlane without stream names signing",
                |s, v| s.cable_ready_clear_text = v,
            )),
        ],
    )
}

fn pusher_flags(c: &Config) -> Vec<Flag> {
    let p = &c.pusher;
    with_defaults(
        PUSHER,
        vec![
            str_flag("pusher_app_id", "", "Pusher application ID", |s, v| s.c.pusher.app_id = v),
            str_flag("pusher_secret", "", "Pusher secret", |s, v| s.c.pusher.secret = v),
            str_flag("pusher_app_key", "", "Pusher application key", |s, v| s.c.pusher.app_key = v),
            int_flag("pusher_api_port", 0, "Port for Pusher HTTP API (0 = use the main server port)", |s, v| {
                s.c.pusher.api_port = v
            }),
            // Cabby only (D-168): no `ANYCABLE_*` alias.
            cabby_only(str_flag(
                "pusher_public_channel_prefix",
                "",
                "Let Pusher clients subscribe only to the public channels whose names start with this prefix (empty: any name) (Cabby only)",
                |s, v| s.c.pusher.public_channel_prefix = v,
            )),
            // Cabby only (D-252).
            cabby_only(bool_flag(
                "pusher_cache_channels",
                p.cache_channels,
                "Send the last event of Pusher cache channels to new subscribers, from the broker's history (Cabby only)",
                |s, v| s.c.pusher.cache_channels = v,
            )),
            cabby_only(str_flag(
                "pusher_webhook_url",
                &p.webhook_url,
                "HTTP or HTTPS webhook destination (empty disables delivery)",
                |s, v| s.c.pusher.webhook_url = v,
            )),
            cabby_only(str_flag(
                "pusher_webhook_events",
                &p.webhook_events,
                "Comma-separated webhook events (default occupancy and membership changes)",
                |s, v| s.c.pusher.webhook_events = v,
            )),
            cabby_only(int_flag(
                "pusher_webhook_timeout",
                p.webhook_timeout,
                "Timeout per webhook attempt in seconds",
                |s, v| s.c.pusher.webhook_timeout = v,
            )),
            cabby_only(int_flag(
                "pusher_webhook_batch_window",
                p.webhook_batch_window,
                "Webhook batch window in milliseconds (0 sends immediately)",
                |s, v| s.c.pusher.webhook_batch_window = v,
            )),
            cabby_only(int_flag(
                "pusher_webhook_max_queue",
                p.webhook_max_queue,
                "Maximum queued webhook events",
                |s, v| s.c.pusher.webhook_max_queue = v,
            )),
            cabby_only(int_flag(
                "pusher_webhook_max_retries",
                p.webhook_max_retries,
                "Maximum retries per webhook batch",
                |s, v| s.c.pusher.webhook_max_retries = v,
            )),
            cabby_only(int_flag(
                "pusher_webhook_max_rate",
                p.webhook_max_rate,
                "Webhook requests per second (0 is unlimited)",
                |s, v| s.c.pusher.webhook_max_rate = v,
            )),
            cabby_only(bool_flag(
                "pusher_webhook_allow_private_ips",
                p.webhook_allow_private_ips,
                "Allow webhook delivery to private, loopback and link-local addresses",
                |s, v| s.c.pusher.webhook_allow_private_ips = v,
            )),
            cabby_only(int_flag(
                "pusher_webhook_max_client_event_size",
                p.webhook_max_client_event_size,
                "Maximum client event data size in bytes for webhooks",
                |s, v| s.c.pusher.webhook_max_client_event_size = v,
            )),
        ],
    )
}

fn statsd_flags(c: &Config) -> Vec<Flag> {
    let sd = &c.metrics.statsd;
    with_defaults(
        STATSD,
        vec![
            str_flag(
                "statsd_host",
                "",
                "Server host for metrics sent to statsd server in the format <host>:<port>",
                |s, v| s.c.metrics.statsd.host = v,
            ),
            str_flag("statsd_prefix", &sd.prefix, "Statsd metrics prefix", |s, v| s.c.metrics.statsd.prefix = v),
            hidden(int_flag(
                "statsd_max_packet_size",
                sd.max_packet_size,
                "Statsd client maximum UDP packet size",
                |s, v| s.c.metrics.statsd.max_packet_size = v,
            )),
            str_flag("statsd_tags_format", &sd.tag_format, r#"One of "datadog", "influxdb", or "graphite""#, |s, v| {
                s.c.metrics.statsd.tag_format = v
            }),
        ],
    )
}

fn sse_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        SSE,
        vec![
            bool_flag("sse", c.sse.enabled, "Enable SSE endpoint", |s, v| s.c.sse.enabled = v),
            str_flag("sse_path", &c.sse.path, "SSE endpoint path", |s, v| s.c.sse.path = v),
            bool_flag(
                "sse_comment_pings",
                c.sse.comment_pings,
                "Send pings as SSE comments instead of ping events",
                |s, v| s.c.sse.comment_pings = v,
            ),
        ],
    )
}

fn graphql_flags(c: &Config) -> Vec<Flag> {
    fn uint(name: &str, default: u64, usage: &str, set: fn(&mut State, u64)) -> Flag {
        cabby_only(Flag::new(name, Val::Uint(default), usage, Binding::Action { init: true, set: Setter::Uint(set) }))
    }
    let g = &c.graphql;
    with_defaults(
        "GRAPHQL:",
        vec![
            cabby_only(bool_flag("graphql", g.enabled, "Enable graphql-transport-ws subscriptions", |s, v| {
                s.c.graphql.enabled = v
            })),
            cabby_only(str_flag("graphql_path", &g.path, "GraphQL WebSocket path", |s, v| s.c.graphql.path = v)),
            cabby_only(str_flag("graphql_channel", &g.channel, "GraphQL backend channel", |s, v| {
                s.c.graphql.channel = v
            })),
            uint("graphql_init_timeout", g.init_timeout, "Seconds to wait for connection_init (1-300)", |s, v| {
                s.c.graphql.init_timeout = v
            }),
            uint("graphql_ping_interval", g.ping_interval, "GraphQL ping interval in seconds (0 disables)", |s, v| {
                s.c.graphql.ping_interval = v
            }),
            uint(
                "graphql_max_subscriptions",
                g.max_subscriptions as u64,
                "Concurrent operations per connection (1-10000)",
                |s, v| s.c.graphql.max_subscriptions = usize::try_from(v).unwrap_or(usize::MAX),
            ),
        ],
    )
}

fn poll_flags(c: &Config) -> Vec<Flag> {
    let p = &c.poll;
    with_defaults(
        POLL,
        vec![
            cabby_only(bool_flag("poll", p.enabled, "Enable HTTP long polling", |s, v| s.c.poll.enabled = v)),
            cabby_only(str_flag("poll_path", &p.path, "HTTP long-polling endpoint path", |s, v| s.c.poll.path = v)),
            cabby_only(int_flag("poll_interval", p.interval, "Maximum wait per poll (seconds)", |s, v| {
                s.c.poll.interval = v
            })),
            cabby_only(int_flag(
                "poll_session_ttl",
                p.session_ttl,
                "Idle time between polls before disconnect (seconds)",
                |s, v| s.c.poll.session_ttl = v,
            )),
            cabby_only(int_flag(
                "poll_max_body_size",
                p.max_body_size,
                "Maximum poll body size (bytes, 0 for unlimited)",
                |s, v| s.c.poll.max_body_size = v,
            )),
        ],
    )
}

fn ds_flags(c: &Config) -> Vec<Flag> {
    let d = &c.ds;
    with_defaults(
        DS,
        vec![
            bool_flag("ds", d.enabled, "Enable Durable Streams endpoint", |s, v| s.c.ds.enabled = v),
            str_flag("ds_path", &d.path, "Durable Streams endpoint path", |s, v| s.c.ds.path = v),
            bool_flag(
                "ds_skip_auth",
                d.skip_auth,
                "Disable client authentication for Durable Streams (only authorize stream access)",
                |s, v| s.c.ds.skip_auth = v,
            ),
            int_flag("ds_poll_interval", d.poll_interval, "Durable Streams long polling interval (seconds)", |s, v| {
                s.c.ds.poll_interval = v
            }),
            int_flag("ds_sse_ttl", d.sse_ttl, "Durable Streams SSE connections time-to-live (seconds)", |s, v| {
                s.c.ds.sse_ttl = v
            }),
        ],
    )
}

fn api_flags(c: &Config) -> Vec<Flag> {
    with_defaults(
        API,
        vec![
            int_flag("api_port", i64::from(c.api.port), "API server port (0 = use main server port)", |s, v| {
                s.c.api.port = clamp(v, u16::MAX)
            }),
            cabby_only(str_flag(
                "api_host",
                &c.api.host,
                "Dedicated API server host (default: --host with a secret, else 127.0.0.1)",
                |s, v| s.c.api.host = v,
            )),
            str_flag("api_path", &c.api.path, "API endpoint base path", |s, v| s.c.api.path = v),
            str_flag("api_secret", "", "Secret token to authenticate API requests", |s, v| s.c.api.secret = v),
            int_flag(
                "api_max_body_size",
                c.api.max_body_size,
                "Maximum size (in bytes) of an API request body (0 = unlimited)",
                |s, v| s.c.api.max_body_size = v,
            ),
        ],
    )
}

fn debug_console_flags(c: &Config) -> Vec<Flag> {
    let d = &c.debug_console;
    let flags = vec![
        bool_flag(
            "debug_console",
            d.enabled,
            "Enable the built-in debug console (requires --debug_console_secret)",
            |s, v| s.c.debug_console.enabled = v,
        ),
        str_flag("debug_console_host", &d.host, "Debug console listener host", |s, v| s.c.debug_console.host = v),
        int_flag(
            "debug_console_port",
            i64::from(d.port),
            "Debug console listener port (0 = use main server port)",
            |s, v| s.c.debug_console.port = clamp(v, u16::MAX),
        ),
        str_flag("debug_console_path", &d.path, "Debug console base path", |s, v| s.c.debug_console.path = v),
        str_flag("debug_console_secret", "", "Secret to sign in to the debug console", |s, v| {
            s.c.debug_console.secret = v
        }),
        int_flag(
            "debug_console_max_events",
            i64::try_from(d.max_events).unwrap_or(i64::MAX),
            "Number of recent events the debug console keeps (1 to 10000)",
            |s, v| s.c.debug_console.max_events = clamp(v, usize::MAX),
        ),
        str_flag(
            "debug_console_allowed_hosts",
            &d.allowed_hosts,
            "Host header values the debug console accepts, comma-separated, for use behind a reverse proxy",
            |s, v| s.c.debug_console.allowed_hosts = v,
        ),
    ];
    with_defaults(DEBUG_CONSOLE, flags.into_iter().map(cabby_only).collect())
}

fn misc_flags() -> Vec<Flag> {
    with_defaults(
        MISC,
        vec![str_flag(
            "presets",
            "",
            "Configuration presets, comma-separated (none, fly, heroku, broker). Inferred automatically",
            |s, v| s.presets = v,
        )],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str], env: &[(&str, &str)]) -> (Result<(Config, bool), CliError>, String) {
        let env: EnvMap = env.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let mut out = Vec::new();
        let mut full = vec!["cabby", "--ignore-config-path"];
        full.extend_from_slice(args);
        let res = new_config_from_cli_to(&full, &env, vec![], &mut out);
        (res, String::from_utf8(out).unwrap())
    }

    #[test]
    fn deviation_d249_graphql_settings() {
        let expected = crate::graphql::Config {
            enabled: true,
            path: "/g".into(),
            channel: "Updates".into(),
            init_timeout: 3,
            ping_interval: 0,
            max_subscriptions: 22,
        };
        let env = [
            ("CABBY_GRAPHQL", "true"),
            ("CABBY_GRAPHQL_PATH", "/g"),
            ("CABBY_GRAPHQL_CHANNEL", "Updates"),
            ("CABBY_GRAPHQL_INIT_TIMEOUT", "3"),
            ("CABBY_GRAPHQL_PING_INTERVAL", "0"),
            ("CABBY_GRAPHQL_MAX_SUBSCRIPTIONS", "22"),
        ];
        assert_eq!(run(&[], &env).0.unwrap().0.graphql, expected);
        assert_eq!(run(&[], &[("ANYCABLE_GRAPHQL", "true")]).0.unwrap().0.graphql, crate::graphql::Config::default());
        let (result, printed) = run(
            &[
                "--print-config",
                "--graphql",
                "--graphql_path=/g",
                "--graphql_channel=Updates",
                "--graphql_init_timeout=3",
                "--graphql_ping_interval=0",
                "--graphql_max_subscriptions=22",
            ],
            &[],
        );
        assert!(result.unwrap().1);
        let file = config_file("printed-graphql", &printed);
        let config = run_file(&file, &["--strict-config"], &[]).unwrap().0;
        std::fs::remove_file(file).unwrap();
        assert_eq!(config.graphql, expected);
    }

    #[test]
    fn deviation_d245_poll_flags_and_cabby_variables_round_trip() {
        let ignored = [
            ("ANYCABLE_POLL", "true"),
            ("ANYCABLE_POLL_PATH", "/test"),
            ("ANYCABLE_POLL_INTERVAL", "2"),
            ("ANYCABLE_POLL_SESSION_TTL", "3"),
            ("ANYCABLE_POLL_MAX_BODY_SIZE", "0"),
        ];
        assert_eq!(run(&[], &ignored).0.unwrap().0.poll, crate::poll::Config::default());
        let env = [
            ("CABBY_POLL", "true"),
            ("CABBY_POLL_PATH", "/test"),
            ("CABBY_POLL_INTERVAL", "2"),
            ("CABBY_POLL_SESSION_TTL", "3"),
            ("CABBY_POLL_MAX_BODY_SIZE", "0"),
        ];
        let expected =
            crate::poll::Config { enabled: true, path: "/test".into(), interval: 2, session_ttl: 3, max_body_size: 0 };
        assert_eq!(run(&[], &env).0.unwrap().0.poll, expected);
        let flags = [
            "--print-config",
            "--poll",
            "--poll_path=/test",
            "--poll_interval=2",
            "--poll_session_ttl=3",
            "--poll_max_body_size=0",
        ];
        let (result, printed) = run(&flags, &[]);
        assert!(result.unwrap().1);
        let file = config_file("printed-poll", &printed);
        let config = run_file(&file, &["--strict-config"], &[]).unwrap().0;
        std::fs::remove_file(file).unwrap();
        assert_eq!(config.poll, expected);
    }

    #[test]
    fn deviation_d248_debug_console_flags_and_cabby_variables_round_trip() {
        let settings = [
            ("", "true"),
            ("_HOST", "0.0.0.0"),
            ("_PORT", "0"),
            ("_PATH", "/debug/live"),
            ("_SECRET", "console-secret"),
            ("_MAX_EVENTS", "20"),
            ("_ALLOWED_HOSTS", "debug.example.com,localhost:9000"),
        ];
        let expected = crate::debug_console::Config {
            enabled: true,
            host: "0.0.0.0".into(),
            port: 0,
            path: "/debug/live".into(),
            secret: "console-secret".into(),
            max_events: 20,
            allowed_hosts: "debug.example.com,localhost:9000".into(),
        };
        let env = |prefix: &str| settings.map(|(name, value)| (format!("{prefix}_DEBUG_CONSOLE{name}"), value));
        let console = |env: &[(String, &str)]| {
            let env: Vec<_> = env.iter().map(|(name, value)| (name.as_str(), *value)).collect();
            run(&["--secret=application-secret"], &env).0.unwrap().0.debug_console
        };
        assert_eq!(console(&env("ANYCABLE")), crate::debug_console::Config::default());
        assert_eq!(console(&env("CABBY")), expected);
        assert!(!format!("{expected:?}").contains("console-secret"), "{expected:?}");

        let mut flags = vec!["--print-config".to_owned()];
        flags.extend(settings.map(|(name, value)| format!("--debug_console{}={value}", name.to_lowercase())));
        let (result, printed) = run(&flags.iter().map(String::as_str).collect::<Vec<_>>(), &[]);
        assert!(result.unwrap().1);
        let file = config_file("printed-debug-console", &printed);
        let config = run_file(&file, &["--strict-config"], &[]).unwrap().0;
        std::fs::remove_file(file).unwrap();
        assert_eq!(config.debug_console, expected);
    }

    #[test]
    fn dynamic_rpc_flags_and_cabby_variables_round_trip() {
        let settings = |c: Config| (c.rpc.dynamic_concurrency, c.rpc.min_concurrency, c.rpc.max_concurrency);
        let ignored = [
            ("ANYCABLE_RPC_DYNAMIC_CONCURRENCY", "true"),
            ("ANYCABLE_RPC_MIN_CONCURRENCY", "4"),
            ("ANYCABLE_RPC_MAX_CONCURRENCY", "64"),
        ];
        assert_eq!(settings(run(&[], &ignored).0.unwrap().0), (false, 2, 0));

        let env = [
            ("CABBY_RPC_DYNAMIC_CONCURRENCY", "true"),
            ("CABBY_RPC_MIN_CONCURRENCY", "4"),
            ("CABBY_RPC_MAX_CONCURRENCY", "64"),
        ];
        assert_eq!(settings(run(&[], &env).0.unwrap().0), (true, 4, 64));
        let flags =
            ["--print-config", "--rpc_dynamic_concurrency", "--rpc_min_concurrency=3", "--rpc_max_concurrency=50"];
        let (result, printed) = run(&flags, &[]);
        assert!(result.unwrap().1);
        let file = config_file("printed-dynamic-rpc", &printed);
        let config = run_file(&file, &["--strict-config"], &[]).unwrap().0;
        std::fs::remove_file(file).unwrap();
        assert_eq!(settings(config), (true, 3, 50));
    }

    #[test]
    fn cli_overrides_env_and_env_overrides_defaults() {
        let (res, _) = run(&["--port=1"], &[("ANYCABLE_PORT", "2"), ("PORT", "3")]);
        assert_eq!(res.unwrap().0.server.port, 1);
        let (res, _) = run(&[], &[("PORT", "3")]);
        assert_eq!(res.unwrap().0.server.port, 3);
        let (res, _) = run(&[], &[("ANYCABLE_PORT", "2"), ("PORT", "3")]);
        assert_eq!(res.unwrap().0.server.port, 2);
        let (res, _) = run(&[], &[("CABBY_PORT", "4"), ("ANYCABLE_PORT", "2"), ("PORT", "3")]);
        assert_eq!(res.unwrap().0.server.port, 4);
        let (res, _) = run(&["--port=1"], &[("CABBY_PORT", "4")]);
        assert_eq!(res.unwrap().0.server.port, 1);
    }

    #[test]
    fn flag_syntax_follows_go() {
        let (res, _) = run(&["-port", "9", "-debug", "--host=h", "--", "--port=1"], &[]);
        let c = res.unwrap().0;
        assert_eq!((c.server.port, c.log.debug, c.server.host.as_str()), (9, true, "h"));
        assert_eq!(c.log.log_level, "debug");
    }

    #[test]
    fn unknown_flag_shows_usage() {
        let (res, out) = run(&["--bogus"], &[]);
        assert_eq!(res.unwrap_err().0, "flag provided but not defined: -bogus");
        assert!(out.starts_with("Incorrect Usage: flag provided but not defined: -bogus\n\nNAME:\n"), "{out}");
    }

    #[test]
    fn invalid_values_have_go_texts() {
        let (res, _) = run(&["--port=x"], &[]);
        assert_eq!(res.unwrap_err().0, "invalid value \"x\" for flag -port: parse error");
        let (res, _) = run(&["--debug=yes"], &[]);
        assert_eq!(res.unwrap_err().0, "invalid boolean value \"yes\" for -debug: parse error");
        let (res, _) = run(&["--host"], &[]);
        assert_eq!(res.unwrap_err().0, "flag needs an argument: -host");
        let (res, _) = run(&[], &[("ANYCABLE_PORT", "x")]);
        assert_eq!(
            res.unwrap_err().0,
            "could not parse \"x\" as int value from environment variable \"ANYCABLE_PORT\" for flag port: strconv.ParseInt: parsing \"x\": invalid syntax"
        );
    }

    #[test]
    fn empty_env_values() {
        // Empty string values are set; empty numeric values are ignored.
        let (res, _) = run(&[], &[("ANYCABLE_HOST", ""), ("ANYCABLE_PORT", "")]);
        let c = res.unwrap().0;
        assert_eq!((c.server.host.as_str(), c.server.port), ("", 8080));
    }

    /// Pins D-059: `--version`, `--help` and deprecation warnings name Cabby.
    #[test]
    fn deviation_d059_help_and_version_name_cabby() {
        let (res, out) = run(&["-v"], &[]);
        assert!(res.unwrap().1);
        assert_eq!(out, format!("cabby {} (AnyCable 1.6.23 compatible)\n", env!("CARGO_PKG_VERSION")));
        let (res, out) = run(&["--help"], &[]);
        assert!(res.unwrap().1);
        assert!(
            out.starts_with(
                "NAME:\n   cabby - Cabby, a real-time server for Rails and beyond\n\nUSAGE:\n   cabby [global options]\n"
            ),
            "{out}"
        );
        assert!(out.contains("\n   SERVER:\n\n"), "{out}");
        assert!(out.contains("\n\nCOMMANDS:\n   doctor  check the configuration and the services it uses"), "{out}");
        assert!(!out.to_lowercase().contains("anycable-go"), "{out}");
        let (res, _) = run(&["-h", "--help"], &[]);
        assert_eq!(res.unwrap_err().0, "Cannot use two forms of the same flag: h help");
        let (_, out) = run(&["--turbo_rails_key=k"], &[]);
        assert!(out.contains("and will be removed in a future release of Cabby.\n"), "{out}");
    }

    /// The help of an embedding application's executable, named with
    /// `CliOption::Name`, lists no `cabby` subcommand.
    #[test]
    fn an_embedder_help_lists_no_subcommand() {
        let mut out = Vec::new();
        let options = vec![CliOption::Name("myapp".into())];
        let res = new_config_from_cli_to(&["myapp", "--help"], &EnvMap::new(), options, &mut out);
        assert!(res.unwrap().1);
        let out = String::from_utf8(out).unwrap();
        assert!(out.starts_with("NAME:\n   myapp - "), "{out}");
        assert!(!out.contains("COMMANDS:"), "{out}");
    }

    /// Pins D-221: a subcommand comes first and takes no arguments; elsewhere its name
    /// is an error, other arguments after the flags are ignored, and an
    /// embedding application has no subcommand.
    #[test]
    fn deviation_d221_a_subcommand_comes_first_and_takes_no_arguments() {
        let parse = |args: &[&str], opts| new_config_from_cli_to(args, &EnvMap::new(), opts, &mut Vec::new());
        let doctor = parse(&["cabby", "doctor", "--ignore-config-path", "--port=1"], vec![]).unwrap();
        assert_eq!((1, false), (doctor.0.server.port, doctor.1));
        for (args, error) in [
            (&["cabby", "--ignore-config-path", "doctor"][..], "put doctor first: cabby doctor [global options]"),
            (&["cabby", "--port=1", "doctor", "--port=2"][..], "put doctor first: cabby doctor [global options]"),
            (
                &["cabby", "doctor", "--port=1", "extra", "--port=2"][..],
                "unexpected argument \"extra\": cabby doctor [global options]",
            ),
            (&["cabby", "doctor", "--", "doctor"][..], "unexpected argument \"doctor\": cabby doctor [global options]"),
        ] {
            assert_eq!(error, parse(args, vec![]).unwrap_err().0, "{args:?}");
        }
        assert!(parse(&["cabby", "--ignore-config-path", "extra"], vec![]).is_ok(), "other arguments are ignored");
        let embedder = parse(&["myapp", "--ignore-config-path", "doctor"], vec![CliOption::Name("myapp".into())]);
        assert!(embedder.is_ok(), "an embedder has no subcommand");
    }

    #[test]
    fn deprecated_flags_warn() {
        let (res, out) = run(&["--turbo_rails_key=k", "--disable_disconnect"], &[]);
        let c = res.unwrap().0;
        assert!(c.streams.turbo);
        assert_eq!(c.streams.turbo_secret, "k");
        assert_eq!(c.app.disconnect_mode, "never");
        assert!(out.contains("DEPRECATION WARNING: turbo_rails_key option is deprecated\n"), "{out}");
    }

    /// Pins D-211: `--http_broadcast_host` and `CABBY_HTTP_BROADCAST_HOST`
    /// set the host as given; empty by default, it is picked at startup.
    #[test]
    fn deviation_d211_http_broadcast_host() {
        let host = |args: &[&str], env: &[(&str, &str)]| run(args, env).0.unwrap().0.http_broadcast.host;
        for secret in [&[][..], &["--secret=s"][..]] {
            assert_eq!("", host(&[&["--host=0.0.0.0"][..], secret].concat(), &[]));
            let args = [&["--host=0.0.0.0", "--http_broadcast_host=10.0.0.5"][..], secret].concat();
            assert_eq!("10.0.0.5", host(&args, &[]));
            let env = [("CABBY_HTTP_BROADCAST_HOST", "10.0.0.6")];
            assert_eq!("10.0.0.6", host(&[&["--host=0.0.0.0"][..], secret].concat(), &env));
        }
    }

    #[test]
    fn secrets_fall_back_and_none_is_empty() {
        let (res, _) = run(&["--secret=s", "--http_rpc_secret=none"], &[]);
        let c = res.unwrap().0;
        assert_eq!(c.jwt.secret, "s");
        assert_eq!(c.streams.secret, "s");
        assert_eq!(c.http_broadcast.secret_base, "s");
        assert_eq!(c.http_broadcast.port, 8080);
        assert_eq!((c.rpc.secret.as_str(), c.rpc.secret_base.as_str()), ("", ""));
        // D-086: a global "none" is cleared before the secrets fall back to it, so
        // it doesn't reach the secret bases (upstream: it does).
        let (res, _) = run(&["--secret=none"], &[]);
        let c = res.unwrap().0;
        assert_eq!((c.secret.as_str(), c.jwt.secret.as_str()), ("", ""));
        assert_eq!((c.http_broadcast.secret_base.as_str(), c.rpc.secret_base.as_str()), ("", ""));
        assert_eq!(c.http_broadcast.port, 8090);
        let (res, _) = run(&[], &[]);
        let c = res.unwrap().0;
        assert_eq!((c.secret.as_str(), c.http_broadcast.secret_base.as_str()), ("", ""));
        assert_eq!(c.http_broadcast.port, 8090);
    }

    /// [`run`] with the configuration file at `path`.
    fn run_file(path: &std::path::Path, args: &[&str], env: &[(&str, &str)]) -> Result<(Config, bool), CliError> {
        let env: EnvMap = env.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let mut full = vec!["cabby", "--config-path", path.to_str().unwrap()];
        full.extend_from_slice(args);
        new_config_from_cli_to(&full, &env, vec![], &mut Vec::new())
    }

    /// Writes `contents` to a temporary configuration file named after `name`.
    fn config_file(name: &str, contents: &str) -> std::path::PathBuf {
        let file = std::env::temp_dir().join(format!("cabby-options-{name}-{}.toml", std::process::id()));
        std::fs::write(&file, contents).unwrap();
        file
    }

    /// The settings the application secret and the secret bases decide.
    fn secret_settings(c: &Config) -> String {
        format!(
            "{:?}",
            (
                (&c.secret, &c.streams.secret, &c.jwt.secret, &c.pusher.secret, &c.api.secret_base),
                (&c.rpc.secret, &c.rpc.secret_base),
                (&c.http_broadcast.secret, &c.http_broadcast.secret_base, c.http_broadcast.port),
                (c.skip_auth, c.streams.public),
            )
        )
    }

    fn none_notes(c: &Config) -> Vec<&StartupNote> {
        c.startup_notes
            .iter()
            .filter(|n| matches!(n, StartupNote::NoneSecret | StartupNote::NoneSecretBase { .. }))
            .collect()
    }

    /// Pins D-086: the application secret set to `none` is treated as not set,
    /// wherever it comes from: the settings are those of the same command line
    /// without it, and one note (a warning at startup) says so.
    #[test]
    fn deviation_d086_none_as_the_application_secret_is_not_set() {
        let modes: &[&[&str]] = &[
            &[],
            &["--public"],
            &["--noauth"],
            &["--presets=fly,heroku,broker"],
            &["--http_rpc_secret=r", "--broadcast_key=b", "--jwt_secret=j"],
            &["--broadcast_key=none", "--http_rpc_secret=none"],
        ];
        for mode in modes {
            let (unset, _) = run(mode, &[]);
            let unset = unset.unwrap().0;
            assert!(none_notes(&unset).is_empty(), "{mode:?}");
            let mut flag = vec!["--secret=none"];
            flag.extend_from_slice(mode);
            let by_flag = run(&flag, &[]).0;
            let by_cabby_env = run(mode, &[("CABBY_SECRET", "none")]).0;
            let by_anycable_env = run(mode, &[("ANYCABLE_SECRET", "none")]).0;
            for (source, res) in
                [("flag", by_flag), ("CABBY_SECRET", by_cabby_env), ("ANYCABLE_SECRET", by_anycable_env)]
            {
                let c = res.unwrap().0;
                assert_eq!(secret_settings(&c), secret_settings(&unset), "{source} {mode:?}");
                assert_eq!(none_notes(&c), vec![&StartupNote::NoneSecret], "{source} {mode:?}");
            }
        }

        let file = config_file("none-secret", "secret = \"none\"\n");
        let unset = run(&[], &[]).0.unwrap().0;
        for args in [&[][..], &["--public"]] {
            let c = run_file(&file, args, &[]).unwrap().0;
            let mut flags = args.to_vec();
            flags.push("--ignore-config-path");
            let unset = run(&flags, &[]).0.unwrap().0;
            assert_eq!(secret_settings(&c), secret_settings(&unset), "{args:?}");
            assert_eq!(none_notes(&c), vec![&StartupNote::NoneSecret], "{args:?}");
        }
        // The command line and the environment still win over the file, without a note.
        let c = run_file(&file, &["--secret=s"], &[]).unwrap().0;
        assert_eq!((c.http_broadcast.secret_base.as_str(), none_notes(&c).len()), ("s", 0));
        let c = run_file(&file, &[], &[("CABBY_SECRET", "")]).unwrap().0;
        assert_eq!((secret_settings(&c), none_notes(&c).len()), (secret_settings(&unset), 0));
        std::fs::remove_file(&file).unwrap();

        // An overridden "none" is not the application secret.
        let c = run(&["--secret=s"], &[("CABBY_SECRET", "none")]).0.unwrap().0;
        assert_eq!((c.secret.as_str(), none_notes(&c).len()), ("s", 0));
        let c = run(&[], &[("CABBY_SECRET", "s"), ("ANYCABLE_SECRET", "none")]).0.unwrap().0;
        assert_eq!((c.secret.as_str(), none_notes(&c).len()), ("s", 0));
        // A "none" that wins is noted once, after the conflict note.
        let c = run(&["--secret=s", "--secret=none"], &[]).0.unwrap().0;
        assert_eq!((c.secret.as_str(), none_notes(&c).len()), ("", 1));
        let c = run(&[], &[("CABBY_SECRET", "none"), ("ANYCABLE_SECRET", "s")]).0.unwrap().0;
        assert!(matches!(c.startup_notes.as_slice(), [StartupNote::EnvConflict { .. }, StartupNote::NoneSecret]));
        // The comparison is exact, as for the other secrets: these are secrets.
        for secret in ["NONE", "None", " none", "none "] {
            let c = run(&[&format!("--secret={secret}")], &[]).0.unwrap().0;
            assert_eq!((c.secret.as_str(), c.http_broadcast.secret_base.as_str()), (secret, secret));
            assert!(none_notes(&c).is_empty());
        }
    }

    /// D-086: `none` still turns off the single secret it is given for, with or
    /// without an application secret, as before.
    #[test]
    fn deviation_d086_none_still_turns_off_a_single_secret() {
        let config = |args: &[&str]| run(args, &[]).0.unwrap().0;

        let c = config(&["--secret=s", "--http_rpc_secret=none"]);
        assert_eq!((c.rpc.secret.as_str(), c.rpc.secret_base.as_str()), ("", ""));
        assert_eq!((c.jwt.secret.as_str(), c.http_broadcast.secret_base.as_str()), ("s", "s"));

        let c = config(&["--secret=s", "--jwt_secret=none"]);
        assert_eq!((c.jwt.secret.as_str(), c.streams.secret.as_str(), c.rpc.secret_base.as_str()), ("", "s", "s"));

        let c = config(&["--secret=s", "--streams_secret=none"]);
        assert_eq!((c.streams.secret.as_str(), c.jwt.secret.as_str()), ("", "s"));

        let c = config(&["--secret=s", "--broadcast_key=none"]);
        assert_eq!((c.http_broadcast.secret.as_str(), c.http_broadcast.secret_base.as_str()), ("", ""));
        assert_eq!((c.http_broadcast.port, c.rpc.secret_base.as_str()), (8090, "s"));

        let c = config(&["--secret=s", "--pusher_secret=none"]);
        assert_eq!((c.pusher.secret.as_str(), c.jwt.secret.as_str()), ("", "s"));

        let c = config(&["--http_rpc_secret=none", "--jwt_secret=none", "--streams_secret=none"]);
        assert_eq!((c.rpc.secret.as_str(), c.jwt.secret.as_str(), c.streams.secret.as_str()), ("", "", ""));
        let c = config(&["--broadcast_key=none", "--pusher_secret=none"]);
        assert_eq!((c.http_broadcast.secret.as_str(), c.pusher.secret.as_str(), c.http_broadcast.port), ("", "", 8090));

        let (res, _) =
            run(&[], &[("CABBY_HTTP_RPC_SECRET", "none"), ("ANYCABLE_JWT_SECRET", "none"), ("CABBY_SECRET", "s")]);
        let c = res.unwrap().0;
        assert_eq!((c.rpc.secret.as_str(), c.jwt.secret.as_str(), c.streams.secret.as_str()), ("", "", "s"));
    }

    /// `none` cannot turn the API key off: without a key `/api` takes every
    /// request, so `--api_secret=none` (its variable, or `secret = "none"`
    /// under `[api]`) stops the server at startup with an error naming the
    /// flag, also next to `--secret`.
    #[test]
    fn none_as_the_api_secret_stops_the_server() {
        let file = config_file("api-none", "[api]\nsecret = \"none\"\n");
        let results = [
            run(&["--api_secret=none"], &[]).0,
            run(&["--secret=s", "--api_secret=none"], &[]).0,
            run(&[], &[("CABBY_API_SECRET", "none")]).0,
            run(&[], &[("ANYCABLE_API_SECRET", "none")]).0,
            run_file(&file, &[], &[]),
        ];
        std::fs::remove_file(&file).unwrap();
        for res in results {
            let err = res.expect_err("the server must not start");
            assert_eq!(
                "--api_secret is \"none\": the API would take requests without authorization. Set a secret for it (or --secret), or remove the setting",
                err.0
            );
        }
        assert!(run(&["--api_secret=None"], &[]).0.is_ok(), "the comparison is exact");
    }

    /// D-086: `--print-config` prints `secret = "none"` without an application
    /// secret, as upstream, and only the configuration; the printed file loads
    /// and gives the same settings, with the note.
    #[test]
    fn deviation_d086_a_printed_configuration_round_trips() {
        let (res, out) = run(&["--print-config"], &[]);
        assert!(res.unwrap().1);
        let general = out.split("\n[").next().unwrap();
        assert!(general.contains("\nsecret = \"none\"\n"), "{general}");

        let (res, again) = run(&["--print-config", "--secret=none"], &[]);
        assert!(res.unwrap().1);
        let strip_id = |s: &str| s.lines().filter(|l| !l.contains("node_id")).collect::<Vec<_>>().join("\n");
        assert_eq!(strip_id(&again), strip_id(&out), "--secret=none prints as no secret");

        let file = config_file("printed", &out);
        let c = run_file(&file, &[], &[]).unwrap().0;
        let unset = run(&[], &[]).0.unwrap().0;
        assert_eq!(secret_settings(&c), secret_settings(&unset));
        assert_eq!(none_notes(&c), vec![&StartupNote::NoneSecret]);
        std::fs::remove_file(&file).unwrap();

        let (res, out) = run(&["--print-config", "--secret=s"], &[]);
        assert!(res.unwrap().1);
        assert!(out.split("\n[").next().unwrap().contains("\nsecret = \"s\"\n"), "{out}");
    }

    /// D-086: the `SecretBase` keys of a configuration file (secret bases set
    /// directly) set to `none` are treated as not set, each with a note.
    #[test]
    fn deviation_d086_secret_base_keys_set_to_none_are_not_set() {
        for section in ["rpc", "http_broadcast", "api"] {
            let file = config_file(&format!("secret-base-{section}"), &format!("[{section}]\nSecretBase = \"none\"\n"));
            let c = run_file(&file, &[], &[]).unwrap().0;
            let unset = run(&[], &[]).0.unwrap().0;
            assert_eq!(secret_settings(&c), secret_settings(&unset), "{section}");
            assert_eq!(none_notes(&c), vec![&StartupNote::NoneSecretBase { section }]);
            // With an application secret, the base falls back to it as usual.
            let c = run_file(&file, &["--secret=s"], &[]).unwrap().0;
            assert_ne!(c.rpc.secret_base, "none");
            assert_ne!(c.http_broadcast.secret_base, "none");
            assert_ne!(c.api.secret_base, "none");
            std::fs::remove_file(&file).unwrap();
        }
        let file = config_file(
            "secret-bases",
            "secret = \"none\"\n[rpc]\nSecretBase = \"none\"\n[api]\nSecretBase = \"none\"\n",
        );
        let c = run_file(&file, &[], &[]).unwrap().0;
        assert_eq!(
            none_notes(&c),
            vec![
                &StartupNote::NoneSecret,
                &StartupNote::NoneSecretBase { section: "rpc" },
                &StartupNote::NoneSecretBase { section: "api" }
            ]
        );
        std::fs::remove_file(&file).unwrap();
    }

    /// D-086: after option processing, no secret base is `none`, whatever the
    /// sources and modes.
    #[test]
    fn deviation_d086_no_secret_base_is_none() {
        let file = config_file(
            "no-none-bases",
            "secret = \"none\"\nbroadcast_key = \"none\"\n[rpc]\nsecret = \"none\"\nSecretBase = \"none\"\n\
             [http_broadcast]\nSecretBase = \"none\"\n[api]\nSecretBase = \"none\"\n",
        );
        type Case<'a> = (&'a [&'a str], &'a [(&'a str, &'a str)]);
        let cases: &[Case] = &[
            (&[], &[]),
            (&["--secret=s"], &[]),
            (&["--secret=s", "--public"], &[]),
            (&["--public"], &[]),
            (&["--noauth"], &[]),
            (&["--secret=s", "--http_rpc_secret=none", "--broadcast_key=none"], &[]),
            (&["--http_rpc_secret=none", "--broadcast_key=none", "--http_broadcast_secret=none"], &[]),
            (&["--presets=fly,heroku,broker", "--secret=s"], &[]),
            (&[], &[("CABBY_SECRET", "s"), ("ANYCABLE_HTTP_RPC_SECRET", "none")]),
            (&["--secret=none"], &[]),
            (&["--secret=none", "--public"], &[]),
            (&["--secret=none", "--noauth"], &[]),
            (&["--secret=none", "--presets=fly,heroku,broker"], &[]),
            (&[], &[("CABBY_SECRET", "none")]),
            (&[], &[("ANYCABLE_SECRET", "none")]),
        ];
        let env =
            EnvMap::from([("FLY_REGION".to_owned(), "r".to_owned()), ("FLY_APP_NAME".to_owned(), "a".to_owned())]);
        let from_file = [run_file(&file, &[], &[]), run_file(&file, &["--public"], &[])];
        let results = cases.iter().map(|(args, vars)| run(args, vars).0).chain(from_file);
        for (i, res) in results.enumerate() {
            let mut c = res.unwrap_or_else(|e| panic!("case {i}: {}", e.0)).0;
            // Presets run later, in the runner; they leave secrets alone.
            c.user_presets = Some(["fly", "heroku", "broker"].map(str::to_owned).to_vec());
            c.load_presets(&env).unwrap();
            for base in [&c.secret, &c.http_broadcast.secret_base, &c.rpc.secret_base, &c.api.secret_base] {
                assert_ne!(base, "none", "case {i}");
            }
        }
        std::fs::remove_file(&file).unwrap();
    }

    #[test]
    fn headers_and_cookies() {
        let (res, _) = run(&["--headers=Cookie,X-Api-Key", "--proxy-cookies=a,b"], &[]);
        let c = res.unwrap().0;
        assert_eq!(c.rpc.proxy_headers, vec!["cookie", "x-api-key"]);
        assert_eq!(c.rpc.proxy_cookies, vec!["a", "b"]);
    }

    /// `[ws] paths` and `[rpc] proxy_headers` in the configuration file are
    /// kept unless `--path`/`--headers` (or their variables) are set; the file's
    /// header names are compared in lower case, as the flag's are.
    #[test]
    fn file_paths_and_proxy_headers_are_kept() {
        let file = config_file(
            "paths-headers",
            "[ws]\npaths = [\"/ws\", \"/live\"]\n[rpc]\nproxy_headers = [\"X-Api-Key\", \"Cookie\"]\n",
        );
        let c = run_file(&file, &[], &[]).unwrap().0;
        assert_eq!(
            (c.ws.paths, c.rpc.proxy_headers),
            (vec!["/ws".into(), "/live".into()], vec!["x-api-key".into(), "cookie".into()])
        );

        let c = run_file(&file, &["--path=/flag", "--headers=X-Flag"], &[]).unwrap().0;
        assert_eq!((c.ws.paths, c.rpc.proxy_headers), (vec!["/flag".into()], vec!["x-flag".into()]));
        let c = run_file(&file, &[], &[("CABBY_PATH", "/env"), ("CABBY_HEADERS", "")]).unwrap().0;
        assert_eq!((c.ws.paths, c.rpc.proxy_headers), (vec!["/env".into()], vec![String::new()]));
        let c = run_file(&file, &["--path="], &[]).unwrap().0;
        assert_eq!(c.ws.paths, vec!["/ws", "/live"], "an empty --path keeps the paths");

        let empty = config_file("no-proxy-headers", "[rpc]\nproxy_headers = []\n");
        let c = run_file(&empty, &[], &[]).unwrap().0;
        assert!(c.rpc.proxy_headers.is_empty(), "{:?}", c.rpc.proxy_headers);
        let c = run(&[], &[]).0.unwrap().0;
        assert_eq!((c.ws.paths, c.rpc.proxy_headers), (vec!["/cable".into()], vec!["cookie".into()]));
        std::fs::remove_file(&file).unwrap();
        std::fs::remove_file(&empty).unwrap();
    }

    /// `--print-config` with other paths and headers loads back to them.
    #[test]
    fn printed_paths_and_proxy_headers_load_back() {
        let (res, out) = run(&["--print-config", "--path=/a,/b", "--headers=X-A"], &[]);
        assert!(res.unwrap().1);
        let file = config_file("printed-paths", &out);
        let c = run_file(&file, &[], &[]).unwrap().0;
        assert_eq!((c.ws.paths, c.rpc.proxy_headers), (vec!["/a".into(), "/b".into()], vec!["x-a".into()]));
        std::fs::remove_file(&file).unwrap();
    }

    /// Pins D-019: values outside the narrower Rust setting types are clamped.
    #[test]
    fn deviation_d019_narrow_settings_are_clamped() {
        let (res, _) = run(&["--api_port=70000", "--history_limit=-1"], &[]);
        let c = res.unwrap().0;
        assert_eq!((c.api.port, c.broker.history_limit), (u16::MAX, 0));
        let (res, _) = run(&[], &[("ANYCABLE_API_PORT", "-5")]);
        assert_eq!(res.unwrap().0.api.port, 0);
    }

    /// Pins D-018: a tag without a value, from the flag or either variable, is
    /// a configuration error naming the tag, not a panic.
    #[test]
    fn deviation_d018_malformed_metrics_tag_is_a_configuration_error() {
        let error = |tag: &str| format!("invalid metrics tag {tag} in --metrics_tags: expected key:value");
        assert_eq!(parse_tags("env").unwrap_err().0, error("\"env\""));
        assert_eq!(parse_tags("env:dev,").unwrap_err().0, error("\"\""));
        for (args, env) in [
            (&["--metrics_tags=env:dev,rev"][..], &[][..]),
            (&[], &[("CABBY_METRICS_TAGS", "env:dev,rev")]),
            (&[], &[("ANYCABLE_METRICS_TAGS", "env:dev,rev")]),
        ] {
            let (res, out) = run(args, env);
            assert_eq!(res.unwrap_err().0, error("\"rev\""), "{args:?} {env:?}");
            assert_eq!(out, "", "no usage text for a value that parses as a string");
        }
    }

    #[test]
    fn tags() {
        let tags = parse_tags("env:dev,rev:1.1,extra:a:b").unwrap();
        assert_eq!(tags.get("env").map(String::as_str), Some("dev"));
        assert_eq!(tags.get("rev").map(String::as_str), Some("1.1"));
        assert_eq!(tags.get("extra").map(String::as_str), Some("a"), "text after a second `:` is dropped");
        let (res, _) = run(&[], &[("CABBY_METRICS_TAGS", "env:dev")]);
        assert_eq!(res.unwrap().0.metrics.tags, parse_tags("env:dev").unwrap());
    }

    /// `[metrics.tags]` is a table: its entries are taken as they are, and a
    /// string in its place is a file error, not a panic.
    #[test]
    fn metrics_tags_from_the_configuration_file() {
        let table = config_file("metrics-tags", "[metrics.tags]\nenv = \"dev\"\n");
        assert_eq!(run_file(&table, &[], &[]).unwrap().0.metrics.tags, parse_tags("env:dev").unwrap());
        let (c, _) = run_file(&table, &["--metrics_tags=rev:1"], &[]).unwrap();
        assert_eq!(c.metrics.tags, parse_tags("rev:1").unwrap(), "the flag replaces the file's tags");
        let string = config_file("metrics-tags-string", "[metrics]\ntags = \"env\"\n");
        assert!(run_file(&string, &[], &[]).is_err());
        std::fs::remove_file(&table).unwrap();
        std::fs::remove_file(&string).unwrap();
    }

    #[test]
    fn sqlite_path_from_the_flag_and_the_cabby_env_var() {
        let (res, _) = run(&["--broker=sqlite", "--sqlite_path=/data/a.db"], &[]);
        let c = res.unwrap().0;
        assert_eq!(("sqlite", "/data/a.db"), (c.broker.adapter.as_str(), c.sqlite.path.as_str()));

        let (res, _) = run(&[], &[("CABBY_SQLITE_PATH", "/data/b.db")]);
        assert_eq!("/data/b.db", res.unwrap().0.sqlite.path);

        let (res, _) = run(&["--sqlite_path=/data/c.db"], &[("CABBY_SQLITE_PATH", "/data/b.db")]);
        assert_eq!("/data/c.db", res.unwrap().0.sqlite.path, "the command line wins");

        let (res, _) = run(&[], &[("ANYCABLE_SQLITE_PATH", "/data/d.db")]);
        assert_eq!("", res.unwrap().0.sqlite.path, "no ANYCABLE_* alias");
    }

    #[test]
    fn sqlite_path_from_the_config_file_unless_overridden() {
        let file = std::env::temp_dir().join(format!("cabby-sqlite-options-{}.toml", std::process::id()));
        std::fs::write(&file, "[sqlite]\npath = \"/data/file.db\"\n").unwrap();
        let path = file.to_str().unwrap();
        let mut out = Vec::new();

        let (c, _) =
            new_config_from_cli_to(&["cabby", "--config-path", path], &EnvMap::new(), vec![], &mut out).unwrap();
        assert_eq!("/data/file.db", c.sqlite.path);

        let args = ["cabby", "--config-path", path, "--sqlite_path=/data/flag.db"];
        let (c, _) = new_config_from_cli_to(&args, &EnvMap::new(), vec![], &mut out).unwrap();
        assert_eq!("/data/flag.db", c.sqlite.path);
        std::fs::remove_file(&file).unwrap();
    }

    /// `--help` says that `--print-config` writes the secrets: the printed
    /// file loads back to the same settings.
    #[test]
    fn help_says_print_config_writes_the_secrets() {
        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.contains("--print-config") && out.contains("Print configuration, secrets included, and exit"),
            "{out}"
        );
        let (_, printed) = run(&["--print-config", "--secret=s3cr3t-value"], &[]);
        assert!(printed.contains("secret = \"s3cr3t-value\""), "{printed}");
    }

    #[test]
    fn sqlite_path_shows_in_help_with_its_env_var() {
        let (_, out) = run(&["--help"], &[]);
        assert!(out.contains("SQLITE:"), "{out}");
        assert!(out.contains("--sqlite_path value") && out.contains("[$CABBY_SQLITE_PATH]"), "{out}");
    }

    #[test]
    fn postgres_settings_from_flags_and_cabby_env_vars() {
        let (res, _) = run(
            &[
                "--pubsub=postgres",
                "--broadcast_adapter=http,postgres",
                "--broker=postgres",
                "--postgres_url=postgres://db/app",
                "--postgres_schema=rt",
                "--postgres_table_prefix=x_",
                "--postgres_channel=rt_chan",
                "--postgres_auto_migrate=false",
                "--postgres_keepalive_interval=5",
                "--postgres_tls_verify=false",
                "--postgres_tls_ca_cert_path=/ca.pem",
                "--postgres_unlogged=false",
            ],
            &[],
        );
        let c = res.unwrap().0;
        assert_eq!(("postgres", "postgres"), (c.pubsub_adapter.as_str(), c.broker.adapter.as_str()));
        assert_eq!(vec!["http".to_owned(), "postgres".to_owned()], c.broadcast_adapters);
        let p = &c.postgres;
        assert_eq!(
            ("postgres://db/app", "rt", "x_", "rt_chan"),
            (p.url.as_str(), p.schema.as_str(), p.table_prefix.as_str(), p.channel.as_str())
        );
        assert_eq!(
            (false, 5, false, "/ca.pem", false),
            (p.auto_migrate, p.keepalive_interval, p.tls_verify, p.tls_ca_cert_path.as_str(), p.unlogged)
        );

        let (res, _) =
            run(&[], &[("CABBY_POSTGRES_URL", "postgres://env/app"), ("CABBY_POSTGRES_AUTO_MIGRATE", "false")]);
        let c = res.unwrap().0;
        assert_eq!(("postgres://env/app", false), (c.postgres.url.as_str(), c.postgres.auto_migrate));

        let (res, _) = run(&[], &[("ANYCABLE_POSTGRES_URL", "postgres://env/app")]);
        assert_eq!("", res.unwrap().0.postgres.url, "no ANYCABLE_* alias");

        let (res, _) = run(&[], &[]);
        assert_eq!(crate::postgres::PostgresConfig::new(), res.unwrap().0.postgres, "defaults");
    }

    #[test]
    fn postgres_settings_from_the_config_file_unless_overridden() {
        let file = std::env::temp_dir().join(format!("cabby-postgres-options-{}.toml", std::process::id()));
        std::fs::write(&file, "[postgres]\nurl = \"postgres://file/app\"\nchannel = \"from_file\"\n").unwrap();
        let path = file.to_str().unwrap();
        let mut out = Vec::new();

        let (c, _) =
            new_config_from_cli_to(&["cabby", "--config-path", path], &EnvMap::new(), vec![], &mut out).unwrap();
        assert_eq!(("postgres://file/app", "from_file"), (c.postgres.url.as_str(), c.postgres.channel.as_str()));

        let args = ["cabby", "--config-path", path, "--postgres_channel=from_flag"];
        let (c, _) = new_config_from_cli_to(&args, &EnvMap::new(), vec![], &mut out).unwrap();
        assert_eq!("from_flag", c.postgres.channel);
        std::fs::remove_file(&file).unwrap();
    }

    #[test]
    fn postgres_settings_show_in_help() {
        let (_, out) = run(&["--help"], &[]);
        assert!(out.contains("POSTGRES:"), "{out}");
        assert!(out.contains("--postgres_url value") && out.contains("[$CABBY_POSTGRES_URL]"), "{out}");
        assert!(out.contains("Pub/Sub adapter to use (redis, nats or postgres)"), "{out}");
        assert!(out.contains("Broadcasting adapter to use (http, redisx, redis, nats or postgres)"), "{out}");
    }

    /// Pins D-070, D-071: `--presets=broker` keeps explicit Postgres adapters
    /// and picks nothing Postgres on its own.
    #[test]
    fn explicit_postgres_adapters_survive_the_broker_preset() {
        let (res, _) = run(
            &["--presets=broker", "--broker=postgres", "--pubsub=postgres", "--broadcast_adapter=postgres"],
            &[("CABBY_POSTGRES_URL", "postgres://db/app")],
        );
        let mut c = res.unwrap().0;
        c.load_presets(&EnvMap::new()).unwrap();
        assert_eq!(("postgres", "postgres"), (c.broker.adapter.as_str(), c.pubsub_adapter.as_str()));
        assert_eq!(vec!["postgres".to_owned()], c.broadcast_adapters);

        let (res, _) = run(&["--presets=broker"], &[("CABBY_POSTGRES_URL", "postgres://db/app")]);
        let mut c = res.unwrap().0;
        c.load_presets(&EnvMap::new()).unwrap();
        assert_eq!(
            ("memory", ""),
            (c.broker.adapter.as_str(), c.pubsub_adapter.as_str()),
            "a Postgres URL alone changes no preset"
        );
        assert_eq!(vec!["http".to_owned()], c.broadcast_adapters);
    }

    #[test]
    fn explicit_sqlite_broker_survives_the_broker_preset() {
        let (res, _) = run(&["--presets=broker", "--broker=sqlite", "--sqlite_path=/data/cabby.db"], &[]);
        let mut c = res.unwrap().0;
        assert_eq!(Some(vec!["broker".to_owned()]), c.user_presets);
        c.load_presets(&EnvMap::new()).unwrap();
        assert_eq!("sqlite", c.broker.adapter);
    }

    /// Pins D-069: `--broker=redis` without `--pubsub` selects Redis pub/sub,
    /// as upstream's option parsing does; an explicit `--pubsub` wins.
    #[test]
    fn deviation_d069_redis_broker_selects_redis_pubsub() {
        let (res, _) = run(&["--broker=redis"], &[]);
        let c = res.unwrap().0;
        assert_eq!(("redis", "redis"), (c.broker.adapter.as_str(), c.pubsub_adapter.as_str()));

        let (res, _) = run(&["--broker=redis", "--pubsub=nats"], &[]);
        assert_eq!("nats", res.unwrap().0.pubsub_adapter);

        let (res, _) = run(&[], &[("CABBY_BROKER", "redis")]);
        assert_eq!("redis", res.unwrap().0.pubsub_adapter);
    }

    /// Pins D-069: the Redis broker's settings are Cabby-only (no `ANYCABLE_*` alias).
    #[test]
    fn deviation_d069_redis_broker_flags_and_cabby_env() {
        let (res, _) = run(&["--redis_broker_key_prefix=app1", "--redis_broker_timeout=9"], &[]);
        let c = res.unwrap().0;
        assert_eq!(("app1", 9), (c.redis_broker.key_prefix.as_str(), c.redis_broker.timeout));

        let (res, _) = run(&[], &[]);
        let c = res.unwrap().0;
        assert_eq!(("__cabby__", 5), (c.redis_broker.key_prefix.as_str(), c.redis_broker.timeout));

        let env = [("CABBY_REDIS_BROKER_KEY_PREFIX", "app2"), ("CABBY_REDIS_BROKER_TIMEOUT", "3")];
        let (res, _) = run(&[], &env);
        let c = res.unwrap().0;
        assert_eq!(("app2", 3), (c.redis_broker.key_prefix.as_str(), c.redis_broker.timeout));

        let (res, _) = run(&["--redis_broker_key_prefix=app3"], &env);
        assert_eq!("app3", res.unwrap().0.redis_broker.key_prefix, "the command line wins");

        let (res, _) = run(&[], &[("ANYCABLE_REDIS_BROKER_KEY_PREFIX", "app4")]);
        assert_eq!("__cabby__", res.unwrap().0.redis_broker.key_prefix, "no ANYCABLE_* alias");
    }

    /// `--redis_pubsub_channel_prefix` is Cabby-only
    /// (`CABBY_REDIS_PUBSUB_CHANNEL_PREFIX`, no `ANYCABLE_*` alias, `[redis_pubsub]`
    /// `channel_prefix` in a file) and unset by default.
    #[test]
    fn redis_pubsub_channel_prefix_flag_cabby_env_and_file_key() {
        let prefix = |args: &[&str], env: &[(&str, &str)]| run(args, env).0.unwrap().0.redis_pubsub.channel_prefix;
        assert_eq!("", prefix(&[], &[]));
        assert_eq!("staging", prefix(&["--redis_pubsub_channel_prefix=staging"], &[]));
        assert_eq!("staging", prefix(&[], &[("CABBY_REDIS_PUBSUB_CHANNEL_PREFIX", "staging")]));
        assert_eq!(
            "a",
            prefix(&["--redis_pubsub_channel_prefix=a"], &[("CABBY_REDIS_PUBSUB_CHANNEL_PREFIX", "b")]),
            "the command line wins"
        );
        assert_eq!("", prefix(&[], &[("ANYCABLE_REDIS_PUBSUB_CHANNEL_PREFIX", "x")]), "no ANYCABLE_* alias");

        let file = std::env::temp_dir().join(format!("cabby-channel-prefix-{}.toml", std::process::id()));
        std::fs::write(&file, "[redis_pubsub]\nchannel_prefix = \"from_file\"\n").unwrap();
        let args = ["cabby", "--config-path", file.to_str().unwrap()];
        let (c, _) = new_config_from_cli_to(&args, &EnvMap::new(), vec![], &mut Vec::new()).unwrap();
        let _ = std::fs::remove_file(&file);
        assert_eq!("from_file", c.redis_pubsub.channel_prefix);

        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.contains("--redis_pubsub_channel_prefix value") && out.contains("[$CABBY_REDIS_PUBSUB_CHANNEL_PREFIX]"),
            "{out}"
        );
    }

    /// Pins D-115: `--redis_sentinel_tls` is Cabby-only (`CABBY_REDIS_SENTINEL_TLS`,
    /// no `ANYCABLE_*` alias), off by default, and reaches every adapter's copy
    /// of the Redis settings.
    #[test]
    fn deviation_d115_redis_sentinel_tls_flag_and_cabby_env() {
        let sentinel_tls = |c: &Config| {
            [
                Some(&c.redis),
                c.redis_pubsub.redis.as_ref(),
                c.redis_broadcast.redis.as_ref(),
                c.legacy_redis_broadcast.redis.as_ref(),
            ]
            .map(|r| r.expect("Redis settings").sentinel_tls)
        };
        let (res, _) = run(&[], &[]);
        assert_eq!([false; 4], sentinel_tls(&res.unwrap().0));

        let (res, _) = run(&["--redis_sentinels=rediss://s1:26379", "--redis_sentinel_tls"], &[]);
        let c = res.unwrap().0;
        assert_eq!([true; 4], sentinel_tls(&c));
        let spec = c.redis_pubsub.redis.as_ref().unwrap().connect_spec().unwrap();
        assert!(matches!(spec.topology, crate::redis::connect::Topology::Sentinel { tls: Some(_), .. }));

        let (res, _) = run(&[], &[("CABBY_REDIS_SENTINEL_TLS", "true")]);
        assert_eq!([true; 4], sentinel_tls(&res.unwrap().0));

        let (res, _) = run(&["--redis_sentinel_tls=false"], &[("CABBY_REDIS_SENTINEL_TLS", "true")]);
        assert_eq!([false; 4], sentinel_tls(&res.unwrap().0), "the command line wins");

        let (res, _) = run(&[], &[("ANYCABLE_REDIS_SENTINEL_TLS", "true")]);
        assert_eq!([false; 4], sentinel_tls(&res.unwrap().0), "no ANYCABLE_* alias");

        let (_, out) = run(&["--help"], &[]);
        assert!(out.contains("--redis_sentinel_tls") && out.contains("[$CABBY_REDIS_SENTINEL_TLS]"), "{out}");
    }

    /// Pins D-138: Redis TLS connections verify the server's certificate by
    /// default, in every adapter's copy of the Redis settings (the Redis broker
    /// reads `[redis]` itself); `--redis_tls_verify=false`
    /// (`CABBY_REDIS_TLS_VERIFY`, `ANYCABLE_REDIS_TLS_VERIFY`, `[redis]`
    /// `tls_verify`) turns verification off. `--help` gives the new default.
    #[test]
    fn deviation_d138_redis_tls_verify_is_on_by_default() {
        let copies = |c: &Config| {
            [
                Some(c.redis.clone()),
                c.redis_pubsub.redis.clone(),
                c.redis_broadcast.redis.clone(),
                c.legacy_redis_broadcast.redis.clone(),
            ]
            .map(|r| r.expect("Redis settings"))
        };
        let verify = |res: Result<(Config, bool), CliError>| copies(&res.unwrap().0).map(|r| r.tls_verify);

        assert_eq!([true; 4], verify(run(&[], &[]).0));
        assert_eq!([false; 4], verify(run(&["--redis_tls_verify=false"], &[]).0));
        assert_eq!([false; 4], verify(run(&[], &[("CABBY_REDIS_TLS_VERIFY", "false")]).0));
        assert_eq!([false; 4], verify(run(&[], &[("ANYCABLE_REDIS_TLS_VERIFY", "false")]).0));
        assert_eq!(
            [true; 4],
            verify(run(&["--redis_tls_verify=true"], &[("CABBY_REDIS_TLS_VERIFY", "false")]).0),
            "the command line wins"
        );

        let file = config_file("d138", "[redis]\ntls_verify = false\n");
        assert_eq!([false; 4], verify(run_file(&file, &[], &[])));
        assert_eq!([true; 4], verify(run_file(&file, &["--redis_tls_verify"], &[])));
        std::fs::remove_file(&file).unwrap();

        // The connections they make verify: one server, a cluster, a Sentinel master.
        for url in ["--redis_url=rediss://redis:6380", "--redis_url=rediss://a:7000,rediss://b:7001"] {
            let (res, _) = run(&[url], &[]);
            for r in copies(&res.unwrap().0) {
                let spec = r.connect_spec().unwrap();
                assert_eq!(Some(false), spec.tls.as_ref().map(|t| t.insecure), "{url}");
            }
        }
        let (res, _) = run(&["--redis_sentinels=rediss://s1:26379", "--redis_url=redis://mymaster"], &[]);
        for r in copies(&res.unwrap().0) {
            assert_eq!(Some(false), r.connect_spec().unwrap().tls.as_ref().map(|t| t.insecure));
        }

        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.lines().any(|l| l.trim_start().starts_with("--redis_tls_verify ")
                && l.ends_with(
                    "Verify Redis server TLS certificate (only if URL protocol is rediss://) (default: true) [$CABBY_REDIS_TLS_VERIFY]"
                )),
            "{out}"
        );
    }

    /// Pins D-133: `--metrics_namespace` is Cabby-only (`CABBY_METRICS_NAMESPACE`,
    /// no `ANYCABLE_*` alias), `anycable_go` by default. Another namespace
    /// gives the StatsD prefix `<namespace>.` unless `--statsd_prefix` is set to
    /// something other than its default.
    #[test]
    fn deviation_d133_metrics_namespace_flag_and_cabby_env() {
        let names = |res: Result<(Config, bool), CliError>| {
            let c = res.unwrap().0;
            (c.metrics.namespace, c.metrics.statsd.prefix)
        };
        let pair = |ns: &str, prefix: &str| (ns.to_owned(), prefix.to_owned());

        assert_eq!(pair("anycable_go", "anycable_go."), names(run(&[], &[]).0));
        assert_eq!(pair("cabby", "cabby."), names(run(&["--metrics_namespace=cabby"], &[]).0));
        assert_eq!(pair("cabby", "cabby."), names(run(&[], &[("CABBY_METRICS_NAMESPACE", "cabby")]).0));
        assert_eq!(
            pair("anycable_go", "anycable_go."),
            names(run(&["--metrics_namespace=anycable_go"], &[("CABBY_METRICS_NAMESPACE", "cabby")]).0),
            "the command line wins"
        );
        assert_eq!(
            pair("anycable_go", "anycable_go."),
            names(run(&[], &[("ANYCABLE_METRICS_NAMESPACE", "cabby")]).0),
            "no ANYCABLE_* alias"
        );
        assert_eq!(
            pair("cabby", "app."),
            names(run(&["--metrics_namespace=cabby", "--statsd_prefix=app."], &[]).0),
            "a StatsD prefix of its own is kept"
        );
        assert_eq!(
            pair("cabby", "app."),
            names(run(&[], &[("CABBY_METRICS_NAMESPACE", "cabby"), ("ANYCABLE_STATSD_PREFIX", "app.")]).0)
        );
        assert_eq!(pair("anycable_go", "app."), names(run(&["--statsd_prefix=app."], &[]).0));

        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.lines().any(|l| l.trim_start().starts_with("--metrics_namespace value")
                && l.ends_with(
                    "Metrics namespace, anycable_go or cabby: the prefix of Prometheus metric names and of the default StatsD prefix (Cabby only) (default: \"anycable_go\") [$CABBY_METRICS_NAMESPACE]"
                )),
            "{out}"
        );
    }

    #[test]
    fn ws_max_pending_size_precedence() {
        let file = config_file("pending-precedence", "[ws]\nmax_pending_size = 100\n");
        let size = |args: &[&str], env: &[(&str, &str)]| run_file(&file, args, env).unwrap().0.ws.max_pending_size;
        let env = [("ANYCABLE_WS_MAX_PENDING_SIZE", "200"), ("CABBY_WS_MAX_PENDING_SIZE", "300")];
        assert_eq!(size(&[], &[]), 100);
        assert_eq!(size(&[], &env[..1]), 200);
        assert_eq!(size(&[], &env), 300);
        assert_eq!(size(&["--ws_max_pending_size=0"], &env), 0);
        std::fs::remove_file(file).unwrap();
    }

    #[test]
    fn api_host_precedence() {
        let file = config_file("api-host", "[api]\nhost = '10.0.0.1'\n");
        let host = |args: &[&str], env: &[(&str, &str)]| run_file(&file, args, env).unwrap().0.api.host;
        let env = [("ANYCABLE_API_HOST", "ignored"), ("CABBY_API_HOST", "10.0.0.2")];
        assert_eq!(host(&[], &env[..1]), "10.0.0.1");
        assert_eq!(host(&[], &env), "10.0.0.2");
        assert_eq!(host(&["--api_host=10.0.0.3"], &env), "10.0.0.3");
        std::fs::remove_file(file).unwrap();
    }

    /// `--ws_max_pending_size` (and `[ws] max_pending_size`) limits the
    /// sessions of the SSE and Durable Streams endpoints too.
    #[test]
    fn ws_max_pending_size_reaches_sse_and_durable_streams() {
        let limits = |c: Config| [c.ws.max_pending_size, c.sse.max_pending_size, c.ds.max_pending_size];
        assert_eq!([1024 * 1024; 3], limits(run(&[], &[]).0.unwrap().0));
        assert_eq!([4096; 3], limits(run(&["--ws_max_pending_size=4096"], &[]).0.unwrap().0));
        let file = config_file("pending", "[ws]\nmax_pending_size = 0\n");
        assert_eq!([0; 3], limits(run_file(&file, &[], &[]).unwrap().0));
        std::fs::remove_file(&file).unwrap();
    }

    #[test]
    fn direct_stream_switches() {
        let defaults = run(&[], &[]).0.unwrap().0;
        assert!(!defaults.streams.no_whisper);
        assert!(defaults.to_toml().contains("\n# no_whisper = true\n"));
        let file = config_file("direct-streams", "[streams]\npubsub_channel = \"custom\"\nwhisper = true\n");
        let flags = ["--no_pubsub_channel", "--no_streams_whisper"];
        let cabby = [("CABBY_NO_PUBSUB_CHANNEL", "true"), ("CABBY_NO_STREAMS_WHISPER", "true")];
        let anycable = [("ANYCABLE_NO_PUBSUB_CHANNEL", "true"), ("ANYCABLE_NO_STREAMS_WHISPER", "true")];
        for (args, env) in [(&flags[..], &[][..]), (&[], &cabby[..]), (&[], &anycable[..])] {
            let c = run_file(&file, args, env).unwrap().0;
            assert!(c.streams.whisper && c.streams.no_whisper);
            assert!(
                c.streams.pubsub_channel.is_empty()
                    && c.sse.pubsub_channel.is_empty()
                    && c.ds.pubsub_channel.is_empty()
            );
            let printed = c.to_toml();
            assert!(printed.contains("\nno_whisper = true\n") && printed.contains("\npubsub_channel = \"\"\n"));
            let output = config_file("direct-printed", &printed);
            let back = run_file(&output, &[], &[]).unwrap().0;
            std::fs::remove_file(output).unwrap();
            assert!(back.unknown_config_keys.is_empty());
            assert_eq!(c.streams, back.streams);
        }
        let off = ["--no_pubsub_channel=false", "--no_streams_whisper=false"];
        let c = run_file(&file, &off, &cabby).unwrap().0;
        assert!(!c.streams.no_whisper);
        assert_eq!("custom", c.streams.pubsub_channel);
        std::fs::remove_file(file).unwrap();
    }

    /// `[streams] pubsub_channel` is the channel SSE and Durable Streams
    /// subscribe to streams through.
    #[test]
    fn the_streams_pubsub_channel_reaches_sse_and_durable_streams() {
        let channels = |c: Config| [c.streams.pubsub_channel, c.sse.pubsub_channel, c.ds.pubsub_channel];
        assert_eq!(["$pubsub"; 3].map(String::from), channels(run(&[], &[]).0.unwrap().0));
        let file = config_file("streams-channel", "[streams]\npubsub_channel = \"streams\"\n");
        assert_eq!(["streams"; 3].map(String::from), channels(run_file(&file, &[], &[]).unwrap().0));
        std::fs::remove_file(&file).unwrap();
    }

    /// Pins D-137: `--request_id_as_session_id` is Cabby-only
    /// (`CABBY_REQUEST_ID_AS_SESSION_ID`, no `ANYCABLE_*` alias, `[server]`
    /// `request_id_as_session_id` in a configuration file), off by default, and
    /// reaches the WebSocket (and Pusher), SSE and Durable Streams settings.
    #[test]
    fn deviation_d137_request_id_as_session_id_flag_and_cabby_env() {
        let set = |res: Result<(Config, bool), CliError>| {
            let c = res.unwrap().0;
            [
                c.server.request_id_as_session_id,
                c.ws.request_id_as_session_id,
                c.sse.request_id_as_session_id,
                c.ds.request_id_as_session_id,
            ]
        };
        assert_eq!([false; 4], set(run(&[], &[]).0));
        assert_eq!([true; 4], set(run(&["--request_id_as_session_id"], &[]).0));
        assert_eq!([true; 4], set(run(&[], &[("CABBY_REQUEST_ID_AS_SESSION_ID", "true")]).0));
        assert_eq!(
            [false; 4],
            set(run(&["--request_id_as_session_id=false"], &[("CABBY_REQUEST_ID_AS_SESSION_ID", "true")]).0),
            "the command line wins"
        );
        assert_eq!(
            [false; 4],
            set(run(&[], &[("ANYCABLE_REQUEST_ID_AS_SESSION_ID", "true")]).0),
            "no ANYCABLE_* alias"
        );

        let file = config_file("d137", "[server]\nrequest_id_as_session_id = true\n");
        assert_eq!([true; 4], set(run_file(&file, &[], &[])));
        assert_eq!([false; 4], set(run_file(&file, &["--request_id_as_session_id=false"], &[])));
        std::fs::remove_file(&file).unwrap();

        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.lines().any(|l| l.trim_start().starts_with("--request_id_as_session_id ")
                && l.ends_with(
                    "Use a valid X-Request-ID header as the session id; otherwise the server generates every session id (Cabby only) (default: false) [$CABBY_REQUEST_ID_AS_SESSION_ID]"
                )),
            "{out}"
        );
    }

    /// `--idle_timeout` is Cabby-only (`CABBY_IDLE_TIMEOUT`, no `ANYCABLE_*`
    /// alias, `[server]` `idle_timeout` in a configuration file), 620 seconds
    /// by default, and reaches the settings of every server made by the CLI.
    #[test]
    fn idle_timeout_flag_and_cabby_env() {
        let idle = |res: Result<(Config, bool), CliError>| res.unwrap().0.server.idle_timeout;
        assert_eq!(620, idle(run(&[], &[]).0));
        assert_eq!(75, idle(run(&["--idle_timeout=75"], &[]).0));
        assert_eq!(0, idle(run(&["--idle_timeout=0"], &[]).0));
        assert_eq!(30, idle(run(&[], &[("CABBY_IDLE_TIMEOUT", "30")]).0));
        assert_eq!(75, idle(run(&["--idle_timeout=75"], &[("CABBY_IDLE_TIMEOUT", "30")]).0), "the command line wins");
        assert_eq!(620, idle(run(&[], &[("ANYCABLE_IDLE_TIMEOUT", "30")]).0), "no ANYCABLE_* alias");

        let file = config_file("idle-timeout", "[server]\nidle_timeout = 0\n");
        assert_eq!(0, idle(run_file(&file, &[], &[])));
        assert_eq!(9, idle(run_file(&file, &["--idle_timeout=9"], &[])));
        std::fs::remove_file(&file).unwrap();

        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.lines().any(|l| l.trim_start().starts_with("--idle_timeout value ")
                && l.ends_with(
                    "Close an HTTP keep-alive connection that waits longer than this for its next request, in seconds (0 – without limit) (Cabby only) (default: 620) [$CABBY_IDLE_TIMEOUT]"
                )),
            "{out}"
        );
    }

    /// `--stream_stall_timeout` is Cabby-only (`CABBY_STREAM_STALL_TIMEOUT`,
    /// no `ANYCABLE_*` alias, `[server]` `stream_stall_timeout` in a
    /// configuration file), 0 (no limit) by default, and reaches the settings
    /// of every server made by the CLI (D-202).
    #[test]
    fn deviation_d202_stream_stall_timeout_flag_and_cabby_env() {
        let stall = |res: Result<(Config, bool), CliError>| res.unwrap().0.server.stream_stall_timeout;
        assert_eq!(0, stall(run(&[], &[]).0));
        assert_eq!(30, stall(run(&["--stream_stall_timeout=30"], &[]).0));
        assert_eq!(60, stall(run(&[], &[("CABBY_STREAM_STALL_TIMEOUT", "60")]).0));
        assert_eq!(
            30,
            stall(run(&["--stream_stall_timeout=30"], &[("CABBY_STREAM_STALL_TIMEOUT", "60")]).0),
            "the command line wins"
        );
        assert_eq!(0, stall(run(&[], &[("ANYCABLE_STREAM_STALL_TIMEOUT", "60")]).0), "no ANYCABLE_* alias");

        let file = config_file("stream-stall-timeout", "[server]\nstream_stall_timeout = 45\n");
        assert_eq!(45, stall(run_file(&file, &[], &[])));
        assert_eq!(0, stall(run_file(&file, &["--stream_stall_timeout=0"], &[])));
        std::fs::remove_file(&file).unwrap();

        let defaults = |args: &[&str]| crate::server::ServerDefaults::from(&run(args, &[]).0.unwrap().0.server);
        assert_eq!(None, defaults(&[]).stream_stall_timeout);
        assert_eq!(
            Some(std::time::Duration::from_secs(30)),
            defaults(&["--stream_stall_timeout=30"]).stream_stall_timeout
        );

        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.lines().any(|l| l.trim_start().starts_with("--stream_stall_timeout value ")
                && l.ends_with(
                    "Close an SSE or Durable Streams stream whose client takes no bytes for this long while data waits, in seconds (0 – without limit) (Cabby only) (default: 0) [$CABBY_STREAM_STALL_TIMEOUT]"
                )),
            "{out}"
        );
    }

    /// `--shutdown_drain_window` is Cabby-only (`CABBY_SHUTDOWN_DRAIN_WINDOW`,
    /// no `ANYCABLE_*` alias, `[app]` `shutdown_drain_window` in a
    /// configuration file), 0 seconds by default.
    #[test]
    fn shutdown_drain_window_flag_and_cabby_env() {
        let window = |res: Result<(Config, bool), CliError>| res.unwrap().0.app.shutdown_drain_window;
        assert_eq!(0, window(run(&[], &[]).0));
        assert_eq!(20, window(run(&["--shutdown_drain_window=20"], &[]).0));
        assert_eq!(15, window(run(&[], &[("CABBY_SHUTDOWN_DRAIN_WINDOW", "15")]).0));
        assert_eq!(0, window(run(&[], &[("ANYCABLE_SHUTDOWN_DRAIN_WINDOW", "15")]).0), "no ANYCABLE_* name");
        assert_eq!(
            20,
            window(run(&["--shutdown_drain_window=20"], &[("CABBY_SHUTDOWN_DRAIN_WINDOW", "15")]).0),
            "the command line wins"
        );
        let file = config_file("drain-window", "[app]\nshutdown_drain_window = 12\n");
        assert_eq!(12, window(run_file(&file, &[], &[])));
        assert_eq!(9, window(run_file(&file, &["--shutdown_drain_window=9"], &[])));
    }

    /// `--whisper_compat_0_5` is Cabby-only
    /// (`CABBY_WHISPER_COMPAT_0_5`, no `ANYCABLE_*` alias, `[app]`
    /// `whisper_compat_0_5` in a configuration file) and off by default.
    #[test]
    fn whisper_compat_0_5_flag_and_cabby_env() {
        let set = |res: Result<(Config, bool), CliError>| res.unwrap().0.app.whisper_compat_0_5;
        assert!(!set(run(&[], &[]).0));
        assert!(set(run(&["--whisper_compat_0_5"], &[]).0));
        assert!(set(run(&[], &[("CABBY_WHISPER_COMPAT_0_5", "true")]).0));
        assert!(
            !set(run(&["--whisper_compat_0_5=false"], &[("CABBY_WHISPER_COMPAT_0_5", "true")]).0),
            "the command line wins"
        );
        assert!(!set(run(&[], &[("ANYCABLE_WHISPER_COMPAT_0_5", "true")]).0), "no ANYCABLE_* alias");

        let file = config_file("whisper", "[app]\nwhisper_compat_0_5 = true\n");
        assert!(set(run_file(&file, &[], &[])));
        assert!(!set(run_file(&file, &["--whisper_compat_0_5=false"], &[])));
        std::fs::remove_file(&file).unwrap();

        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.lines().any(|l| l.trim_start().starts_with("--whisper_compat_0_5 ")
                && l.ends_with(
                    "While upgrading from Cabby 0.5: also send whispers in the form Cabby 0.5 servers deliver (Cabby only) (default: false) [$CABBY_WHISPER_COMPAT_0_5]"
                )),
            "{out}"
        );
    }

    /// Pins D-217: with embedded NATS, Cabby's own NATS clients (the pub/sub,
    /// the broadcaster, the broker) connect to the service address with its
    /// credentials, which they present.
    #[test]
    fn deviation_d217_cabbys_clients_get_the_credentials_of_the_service_address() {
        let addr = "nats://s3cr3t@127.0.0.1:4333";
        let (config, _) = run(&["--embed_nats", &format!("--enats_addr={addr}")], &[]).0.unwrap();
        assert_eq!(addr, config.nats.servers);
    }

    /// Pins D-217 with D-135: `--print-config` prints the credentials of the
    /// NATS URLs as written, as it prints `secret`, so that the printed file
    /// loads back to the same settings.
    #[test]
    fn deviation_d217_print_config_prints_nats_credentials_as_secrets() {
        let (addr, servers) = ("nats://Qx7m%40Zp9@127.0.0.1:4333", "nats://alice:Qx7m%3AZp9@h1:4222");
        let args = [
            "--print-config",
            "--secret=Qx7mSecret",
            &format!("--enats_addr={addr}"),
            &format!("--nats_servers={servers}"),
        ];
        let (_, printed) = run(&args, &[]);
        for line in
            ["secret = \"Qx7mSecret\"", &format!("service_addr = \"{addr}\""), &format!("servers = \"{servers}\"")]
        {
            assert!(printed.contains(line), "{line} in:\n{printed}");
        }
    }

    /// Pins D-200: the per-connection limits are Cabby-only (`CABBY_<NAME>`,
    /// no `ANYCABLE_*` alias, `[app]` keys in a configuration file), off (0)
    /// by default, and listed under `CONNECTION LIMITS:` in help.
    #[test]
    fn deviation_d200_limit_flags_and_cabby_env() {
        type Field = fn(&crate::node::Config) -> i64;
        let settings: [(&str, Field); 5] = [
            ("max_subscriptions_per_session", |a| a.max_subscriptions_per_session),
            ("client_command_rate", |a| a.client_command_rate),
            ("client_command_burst", |a| a.client_command_burst),
            ("whisper_rate", |a| a.whisper_rate),
            ("whisper_burst", |a| a.whisper_burst),
        ];
        let (_, help) = run(&["--help"], &[]);
        let limits = help.split("CONNECTION LIMITS:").nth(1).expect("the category").split("\n\n").nth(1).unwrap();
        for (name, field) in settings {
            let env = format!("CABBY_{}", name.to_uppercase());
            let value = |res: Result<(Config, bool), CliError>| field(&res.unwrap().0.app);
            assert_eq!(0, value(run(&[], &[]).0), "{name}");
            assert_eq!(7, value(run(&[&format!("--{name}=7")], &[]).0), "{name}");
            assert_eq!(9, value(run(&[], &[(&env, "9")]).0), "{name}");
            assert_eq!(7, value(run(&[&format!("--{name}=7")], &[(&env, "9")]).0), "{name}: the command line wins");
            let anycable = format!("ANYCABLE_{}", name.to_uppercase());
            assert_eq!(0, value(run(&[], &[(&anycable, "9")]).0), "{name}: no ANYCABLE_* alias");

            let file = config_file(&format!("d200-{name}"), &format!("[app]\n{name} = 5\n"));
            assert_eq!(5, value(run_file(&file, &[], &[])), "{name}");
            assert_eq!(7, value(run_file(&file, &[&format!("--{name}=7")], &[])), "{name}");
            std::fs::remove_file(&file).unwrap();

            assert!(
                limits.lines().any(|l| l.trim_start().starts_with(&format!("--{name} value "))
                    && l.ends_with(&format!("(Cabby only) (default: 0) [${env}]"))),
                "{name}: {limits}"
            );
        }
    }

    #[test]
    fn deviation_d247_webhook_flags_env_and_print_config() {
        let settings = [
            ("url", "https://example.org/hook?a=do-not-log&b=2"),
            ("events", "channel_occupied,client_event"),
            ("timeout", "3"),
            ("batch_window", "0"),
            ("max_queue", "2"),
            ("max_retries", "0"),
            ("max_rate", "0"),
            ("allow_private_ips", "true"),
            ("max_client_event_size", "15"),
        ];
        let flags = settings.map(|(name, value)| format!("--pusher_webhook_{name}={value}"));
        let mut args = flags.iter().map(String::as_str).collect::<Vec<_>>();
        let cli = run(&args, &[]).0.unwrap().0.pusher;
        assert!(!format!("{cli:?}").contains("do-not-log"));
        let env = settings.map(|(name, _)| format!("CABBY_PUSHER_WEBHOOK_{}", name.to_uppercase()));
        let aliases = env.each_ref().map(|k| k.replace("CABBY_", "ANYCABLE_"));
        let from_env = |keys: &[String]| {
            let vars = keys.iter().zip(settings).map(|(k, (_, v))| (k.as_str(), v)).collect::<Vec<_>>();
            run(&[], &vars).0.unwrap().0.pusher
        };
        assert_eq!(cli, from_env(&env));
        assert_eq!(crate::pusher::Config::new(), from_env(&aliases));
        args.push("--print-config");
        let (_, printed) = run(&args, &[]);
        let file = config_file("pusher-webhooks", &printed);
        let back = run_file(&file, &[], &[]).unwrap().0;
        std::fs::remove_file(file).unwrap();
        assert!(back.unknown_config_keys.is_empty());
        assert_eq!(cli, back.pusher);
        assert_eq!(cli.webhook_url, settings[0].1);
        assert_eq!(cli.webhook_events, settings[1].1);
        assert_eq!(
            (
                cli.webhook_timeout,
                cli.webhook_batch_window,
                cli.webhook_max_queue,
                cli.webhook_max_retries,
                cli.webhook_max_rate,
                cli.webhook_allow_private_ips,
                cli.webhook_max_client_event_size
            ),
            (3, 0, 2, 0, 0, true, 15)
        );
    }

    /// `--pusher_public_channel_prefix` is Cabby-only
    /// (`CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX`, no `ANYCABLE_*` alias, `[pusher]`
    /// `public_channel_prefix` in a configuration file) and empty by default.
    #[test]
    fn pusher_public_channel_prefix_flag_and_cabby_env() {
        let prefix = |res: Result<(Config, bool), CliError>| res.unwrap().0.pusher.public_channel_prefix;
        assert_eq!("", prefix(run(&[], &[]).0));
        assert_eq!("public-", prefix(run(&["--pusher_public_channel_prefix=public-"], &[]).0));
        assert_eq!("public-", prefix(run(&[], &[("CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX", "public-")]).0));
        assert_eq!(
            "cli-",
            prefix(run(&["--pusher_public_channel_prefix=cli-"], &[("CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX", "env-")]).0),
            "the command line wins"
        );
        assert_eq!(
            "",
            prefix(run(&[], &[("ANYCABLE_PUSHER_PUBLIC_CHANNEL_PREFIX", "public-")]).0),
            "no ANYCABLE_* alias"
        );

        let file = config_file("pusher-prefix", "[pusher]\npublic_channel_prefix = \"file-\"\n");
        assert_eq!("file-", prefix(run_file(&file, &[], &[])));
        assert_eq!("cli-", prefix(run_file(&file, &["--pusher_public_channel_prefix=cli-"], &[])));
        std::fs::remove_file(&file).unwrap();

        let (_, out) = run(&["--help"], &[]);
        assert!(
            out.lines().any(|l| l.trim_start().starts_with("--pusher_public_channel_prefix value ")
                && l.ends_with(
                    "Let Pusher clients subscribe only to the public channels whose names start with this prefix (empty: any name) (Cabby only) [$CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX]"
                )),
            "{out}"
        );
    }

    /// D-252: `--pusher_cache_channels` is off by default and Cabby-only
    /// (`CABBY_PUSHER_CACHE_CHANNELS`, no `ANYCABLE_*` alias, `[pusher]`
    /// `cache_channels`), and a printed configuration loads back.
    #[test]
    fn deviation_d252_cache_channels_flag_env_and_print_config() {
        const FLAG: &str = "--pusher_cache_channels";
        let on = |res: Result<(Config, bool), CliError>| res.unwrap().0.pusher.cache_channels;
        assert!(!on(run(&[], &[]).0));
        assert!(on(run(&[FLAG], &[]).0));
        assert!(on(run(&[], &[("CABBY_PUSHER_CACHE_CHANNELS", "true")]).0));
        assert!(!on(run(&["--pusher_cache_channels=false"], &[("CABBY_PUSHER_CACHE_CHANNELS", "true")]).0));
        assert!(!on(run(&[], &[("ANYCABLE_PUSHER_CACHE_CHANNELS", "true")]).0), "no ANYCABLE_* alias");

        for (args, expected) in [(&["--print-config"][..], false), (&[FLAG, "--print-config"], true)] {
            let (_, printed) = run(args, &[]);
            assert!(printed.contains(&format!("\ncache_channels = {expected}\n")), "{printed}");
            let file = config_file(&format!("d252-{expected}"), &printed);
            let back = run_file(&file, &[], &[]).unwrap().0;
            std::fs::remove_file(&file).unwrap();
            assert!(back.unknown_config_keys.is_empty());
            assert_eq!(expected, back.pusher.cache_channels);
        }
    }

    #[test]
    fn redis_broker_flags_show_in_help() {
        let (_, out) = run(&["--help"], &[]);
        assert!(out.contains("REDIS BROKER:"), "{out}");
        assert!(
            out.contains("--redis_broker_key_prefix value") && out.contains("[$CABBY_REDIS_BROKER_KEY_PREFIX]"),
            "{out}"
        );
        assert!(out.contains("--redis_broker_timeout value") && out.contains("[$CABBY_REDIS_BROKER_TIMEOUT]"), "{out}");
        assert!(out.contains("Broker engine to use (memory, nats, sqlite, redis or postgres)"), "{out}");
    }

    #[test]
    fn explicit_redis_broker_survives_the_broker_preset() {
        let (res, _) = run(&["--presets=broker", "--broker=redis"], &[]);
        let mut c = res.unwrap().0;
        c.load_presets(&EnvMap::new()).unwrap();
        assert_eq!("redis", c.broker.adapter);
    }

    /// Pins D-061: help lists Cabby's variable names and the unprefixed aliases,
    /// and explains the `ANYCABLE_*` fallback once.
    #[test]
    fn deviation_d061_help_lists_cabby_names() {
        let (_, out) = run(&["--help"], &[]);
        // The SERVER column fits `--shutdown_drain_window value`.
        assert!(
            out.contains("   --port value                   Server port (default: 8080) [$CABBY_PORT, $PORT]\n"),
            "{out}"
        );
        assert!(!out.contains("$ANYCABLE_"), "{out}");
        assert!(out.ends_with(&format!("\n{ENV_FOOTER}\n")), "{out}");
        assert!(
            ENV_FOOTER.starts_with("Every CABBY_* variable can also be set as ANYCABLE_* (CABBY_* takes precedence)")
        );
    }

    /// Pins D-061: the help footer names every Cabby-only variable, the flags
    /// that have no `ANYCABLE_*` name (D-065, D-069, D-115, D-133, D-137, D-154,
    /// D-155, D-160).
    #[test]
    fn deviation_d061_cabby_only_variables_are_named_in_help() {
        let cabby_only: Vec<String> = definitions(&Config::new())
            .into_iter()
            .filter(|f| !f.env_vars.iter().any(|v| v.starts_with("ANYCABLE_")))
            .flat_map(|f| f.env_vars.into_iter().filter(|v| v.starts_with("CABBY_")))
            .collect();
        let postgres = [
            "CABBY_POSTGRES_URL",
            "CABBY_POSTGRES_SCHEMA",
            "CABBY_POSTGRES_TABLE_PREFIX",
            "CABBY_POSTGRES_CHANNEL",
            "CABBY_POSTGRES_AUTO_MIGRATE",
            "CABBY_POSTGRES_KEEPALIVE_INTERVAL",
            "CABBY_POSTGRES_TLS_VERIFY",
            "CABBY_POSTGRES_TLS_CA_CERT_PATH",
            "CABBY_POSTGRES_UNLOGGED",
        ];
        let expected: Vec<&str> = [
            "CABBY_REQUEST_ID_AS_SESSION_ID",
            "CABBY_IDLE_TIMEOUT",
            "CABBY_STREAM_STALL_TIMEOUT",
            "CABBY_SHUTDOWN_DRAIN_WINDOW",
            "CABBY_SQLITE_PATH",
            "CABBY_REDIS_BROKER_KEY_PREFIX",
            "CABBY_REDIS_BROKER_TIMEOUT",
        ]
        .into_iter()
        .chain(postgres)
        .chain([
            "CABBY_REDIS_PUBSUB_CHANNEL_PREFIX",
            "CABBY_REDIS_SENTINEL_TLS",
            "CABBY_HTTP_BROADCAST_HOST",
            "CABBY_RPC_DYNAMIC_CONCURRENCY",
            "CABBY_RPC_MIN_CONCURRENCY",
            "CABBY_RPC_MAX_CONCURRENCY",
            "CABBY_METRICS_NAMESPACE",
            "CABBY_MAX_SUBSCRIPTIONS_PER_SESSION",
            "CABBY_CLIENT_COMMAND_RATE",
            "CABBY_CLIENT_COMMAND_BURST",
            "CABBY_WHISPER_RATE",
            "CABBY_WHISPER_BURST",
            "CABBY_WHISPER_COMPAT_0_5",
            "CABBY_POLL",
            "CABBY_POLL_PATH",
            "CABBY_POLL_INTERVAL",
            "CABBY_POLL_SESSION_TTL",
            "CABBY_POLL_MAX_BODY_SIZE",
            "CABBY_GRAPHQL",
            "CABBY_GRAPHQL_PATH",
            "CABBY_GRAPHQL_CHANNEL",
            "CABBY_GRAPHQL_INIT_TIMEOUT",
            "CABBY_GRAPHQL_PING_INTERVAL",
            "CABBY_GRAPHQL_MAX_SUBSCRIPTIONS",
            "CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX",
            "CABBY_PUSHER_CACHE_CHANNELS",
            "CABBY_PUSHER_WEBHOOK_URL",
            "CABBY_PUSHER_WEBHOOK_EVENTS",
            "CABBY_PUSHER_WEBHOOK_TIMEOUT",
            "CABBY_PUSHER_WEBHOOK_BATCH_WINDOW",
            "CABBY_PUSHER_WEBHOOK_MAX_QUEUE",
            "CABBY_PUSHER_WEBHOOK_MAX_RETRIES",
            "CABBY_PUSHER_WEBHOOK_MAX_RATE",
            "CABBY_PUSHER_WEBHOOK_ALLOW_PRIVATE_IPS",
            "CABBY_PUSHER_WEBHOOK_MAX_CLIENT_EVENT_SIZE",
            "CABBY_API_HOST",
            "CABBY_DEBUG_CONSOLE",
            "CABBY_DEBUG_CONSOLE_HOST",
            "CABBY_DEBUG_CONSOLE_PORT",
            "CABBY_DEBUG_CONSOLE_PATH",
            "CABBY_DEBUG_CONSOLE_SECRET",
            "CABBY_DEBUG_CONSOLE_MAX_EVENTS",
            "CABBY_DEBUG_CONSOLE_ALLOWED_HOSTS",
        ])
        .collect();
        assert_eq!(cabby_only, expected);
        for v in &cabby_only {
            let named = ENV_FOOTER.contains(v.as_str())
                || (v.starts_with("CABBY_PUSHER_WEBHOOK_") && ENV_FOOTER.contains("CABBY_PUSHER_WEBHOOK_*"))
                || (v.starts_with("CABBY_DEBUG_CONSOLE_") && ENV_FOOTER.contains("CABBY_DEBUG_CONSOLE_*"))
                || (v.starts_with("CABBY_POSTGRES_") && ENV_FOOTER.contains("CABBY_POSTGRES_*"));
            assert!(named, "{v} is not in the help footer: {ENV_FOOTER}");
        }
    }

    /// Pins D-061: `CABBY_*` wins over `ANYCABLE_*` and the unprefixed alias; two
    /// different prefixed values are noted once per setting, without the values.
    #[test]
    fn deviation_d061_cabby_env_wins_and_conflicts_are_noted() {
        let conflict = |name: &str| StartupNote::EnvConflict {
            cabby: format!("CABBY_{name}"),
            anycable: format!("ANYCABLE_{name}"),
        };
        let (res, _) = run(&[], &[("CABBY_PORT", "1"), ("ANYCABLE_PORT", "2"), ("PORT", "3")]);
        let c = res.unwrap().0;
        assert_eq!(c.server.port, 1);
        assert_eq!(c.startup_notes, vec![conflict("PORT")]);

        // Equal values, or an unprefixed alias: nothing to note.
        let (res, _) = run(&[], &[("CABBY_SECRET", "s"), ("ANYCABLE_SECRET", "s")]);
        let c = res.unwrap().0;
        assert_eq!((c.secret.as_str(), c.startup_notes.len()), ("s", 0));
        let (res, _) = run(&[], &[("CABBY_REDIS_URL", "redis://a:6379"), ("REDIS_URL", "redis://b:6379")]);
        let c = res.unwrap().0;
        assert_eq!((c.redis.url.as_str(), c.startup_notes.len()), ("redis://a:6379", 0));

        // Settings read outside flags are noted too.
        let (res, _) = run(&[], &[("CABBY_FILTER_LOGS", "false"), ("ANYCABLE_FILTER_LOGS", "true")]);
        assert_eq!(res.unwrap().0.startup_notes, vec![conflict("FILTER_LOGS")]);

        // The command line still wins over the environment, and then neither
        // variable is used: nothing to note.
        let (res, _) = run(&["--port=4"], &[("CABBY_PORT", "1")]);
        assert_eq!(res.unwrap().0.server.port, 4);
        let (res, _) = run(&["--port=4"], &[("CABBY_PORT", "1"), ("ANYCABLE_PORT", "2")]);
        let c = res.unwrap().0;
        assert_eq!((c.server.port, c.startup_notes.len()), (4, 0));

        // Values may be secrets: notes never carry them.
        let (res, _) = run(&[], &[("CABBY_SECRET", "cabby-secret-1"), ("ANYCABLE_SECRET", "anycable-secret-2")]);
        let notes = format!("{:?}", res.unwrap().0.startup_notes);
        assert!(!notes.contains("secret-1") && !notes.contains("secret-2"), "{notes}");
    }

    /// The variables the Docker image sets (`ENV NAME=value` lines of the
    /// repository's `Dockerfile`, one variable per line).
    fn image_env() -> Vec<(String, String)> {
        let dockerfile = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../Dockerfile")).unwrap();
        dockerfile
            .lines()
            .filter_map(|l| l.strip_prefix("ENV "))
            .map(|kv| {
                let (k, v) = kv.split_once('=').expect("ENV NAME=value");
                (k.to_owned(), v.trim_matches('"').to_owned())
            })
            .collect()
    }

    /// Pins D-134: the Docker image's `ANYCABLE_HOST` and
    /// `ANYCABLE_BROADCAST_ADAPTER` defaults, listed in `CABBY_IMAGE_DEFAULTS`,
    /// do not conflict with a `CABBY_HOST` or `CABBY_BROADCAST_ADAPTER` the user
    /// sets: the `CABBY_*` value is used, as before, and no conflict is noted.
    /// An `ANYCABLE_*` value other than the image's is the user's own and still
    /// conflicts; without the list nothing changes.
    #[test]
    fn deviation_d134_image_defaults_do_not_conflict_with_cabby_names() {
        let conflict = |name: &str| StartupNote::EnvConflict {
            cabby: format!("CABBY_{name}"),
            anycable: format!("ANYCABLE_{name}"),
        };
        let image = image_env();
        let names: Vec<&str> = image.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(vec!["ANYCABLE_HOST", "ANYCABLE_BROADCAST_ADAPTER", "CABBY_IMAGE_DEFAULTS"], names);
        let with = |extra: &[(&str, &str)]| {
            let mut env: Vec<(&str, &str)> = image.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            for &(k, v) in extra {
                env.retain(|(name, _)| *name != k);
                env.push((k, v));
            }
            let c = run(&[], &env).0.unwrap().0;
            (c.server.host, c.broadcast_adapters.join(","), c.startup_notes)
        };

        assert_eq!(("0.0.0.0".to_owned(), "http".to_owned(), vec![]), with(&[]), "the image's defaults");
        assert_eq!(
            ("10.0.0.1".to_owned(), "http,redisx".to_owned(), vec![]),
            with(&[("CABBY_HOST", "10.0.0.1"), ("CABBY_BROADCAST_ADAPTER", "http,redisx")])
        );
        assert_eq!(("10.0.0.2".to_owned(), "http".to_owned(), vec![]), with(&[("ANYCABLE_HOST", "10.0.0.2")]));
        assert_eq!(
            ("10.0.0.1".to_owned(), "http".to_owned(), vec![conflict("HOST")]),
            with(&[("ANYCABLE_HOST", "10.0.0.2"), ("CABBY_HOST", "10.0.0.1")]),
            "both set by the user"
        );
        assert_eq!(
            ("10.0.0.1".to_owned(), "http".to_owned(), vec![conflict("HOST")]),
            with(&[("CABBY_IMAGE_DEFAULTS", ""), ("CABBY_HOST", "10.0.0.1")]),
            "without the list, as before"
        );
        let (res, _) = run(&[], &[("ANYCABLE_HOST", "0.0.0.0"), ("CABBY_HOST", "10.0.0.1")]);
        assert_eq!(vec![conflict("HOST")], res.unwrap().0.startup_notes, "outside the image, as before");
    }

    /// Pins D-061: with only `ANYCABLE_*` variables, nothing changes.
    #[test]
    fn deviation_d061_anycable_env_still_works() {
        let (res, _) = run(&[], &[("ANYCABLE_PORT", "2"), ("PORT", "3"), ("ANYCABLE_SECRET", "s")]);
        let c = res.unwrap().0;
        assert_eq!((c.server.port, c.secret.as_str()), (2, "s"));
        assert!(c.startup_notes.is_empty());
        let (res, _) = run(&[], &[("ANYCABLE_STRICT_CONFIG", "x")]);
        assert_eq!(
            res.unwrap_err().0,
            "could not parse \"x\" as bool value from environment variable \"ANYCABLE_STRICT_CONFIG\" for flag strict-config: strconv.ParseBool: parsing \"x\": invalid syntax"
        );
    }

    /// Pins D-061: no flag reads a variable the server or its test harness reserves.
    #[test]
    fn no_flag_reads_a_reserved_variable() {
        let reserved = [
            "CABBY_NATS_SERVER",
            "CABBY_NATS_SERVER_BIN",
            "CABBY_BACKEND",
            "CABBY_GO_BRIDGE",
            "CABBY_GO_MRUBY_BRIDGE",
            "CABBY_BRIDGE_LOG",
            "CABBY_BENCHI_SHIM",
        ];
        for f in definitions(&Config::new()) {
            for v in &f.env_vars {
                assert!(
                    !reserved.contains(&v.as_str()) && !v.starts_with("CABBY_TEST_") && !v.starts_with("CABBY_BENCH_"),
                    "flag {} reads the reserved variable {v}",
                    f.name
                );
            }
        }
    }

    /// A fresh directory for configuration-file tests, removed on drop.
    struct TempTree(PathBuf);

    impl TempTree {
        fn new(tag: &str) -> Self {
            static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let dir = std::env::temp_dir().join(format!("cabby-{tag}-{}-{n}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("temp dir");
            Self(dir)
        }

        fn search(&self) -> ConfigSearch {
            ConfigSearch { cwd: self.0.join("app"), etc: self.0.join("etc") }
        }

        /// Writes a configuration file whose `secret` names the file.
        fn write(&self, path: &std::path::Path) {
            std::fs::create_dir_all(path.parent().expect("parent")).expect("dirs");
            std::fs::write(path, format!("secret = \"{}\"\n", path.display())).expect("config file");
        }
    }

    impl Drop for TempTree {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Pins D-060: `./cabby.toml`, `/etc/cabby/cabby.toml`, `./anycable.toml`,
    /// `/etc/anycable/anycable.toml`; the first that exists is loaded and the
    /// others are noted as ignored. Every subset of the four files.
    #[test]
    fn deviation_d060_cabby_toml_is_found_first() {
        for subset in 0u8..16 {
            let tree = TempTree::new("d060");
            let search = tree.search();
            let candidates = search.candidates();
            let present: Vec<&PathBuf> =
                candidates.iter().enumerate().filter(|(i, _)| subset & (1 << i) != 0).map(|(_, p)| p).collect();
            for p in &present {
                tree.write(p);
            }

            let mut out = Vec::new();
            let (c, _) =
                new_config_from_cli_with(&["cabby"], &EnvMap::new(), vec![], &mut out, &search).expect("config");
            match present.split_first() {
                None => {
                    assert_eq!(c.config_file_path, None, "subset {subset:04b}");
                    assert!(c.startup_notes.is_empty(), "subset {subset:04b}");
                }
                Some((used, ignored)) => {
                    assert_eq!(c.secret, used.display().to_string(), "subset {subset:04b}");
                    let want: Vec<StartupNote> = ignored
                        .iter()
                        .map(|p| StartupNote::IgnoredConfigFile {
                            path: p.display().to_string(),
                            used: used.display().to_string(),
                        })
                        .collect();
                    assert_eq!(c.startup_notes, want, "subset {subset:04b}");
                }
            }
        }
    }

    /// Pins D-060: `--config-path` and `--ignore-config-path` are unchanged and
    /// leave nothing to note.
    #[test]
    fn deviation_d060_explicit_paths_win() {
        let tree = TempTree::new("d060-explicit");
        let search = tree.search();
        let [cabby, _, anycable, _] = search.candidates();
        tree.write(&cabby);
        tree.write(&anycable);
        let anycable_path = anycable.display().to_string();

        let mut out = Vec::new();
        let (c, _) = new_config_from_cli_with(
            &["cabby", "--config-path", &anycable_path],
            &EnvMap::new(),
            vec![],
            &mut out,
            &search,
        )
        .expect("config");
        assert_eq!((c.secret.as_str(), c.startup_notes.len()), (anycable_path.as_str(), 0));

        let (c, _) =
            new_config_from_cli_with(&["cabby", "--ignore-config-path"], &EnvMap::new(), vec![], &mut out, &search)
                .expect("config");
        assert_eq!((c.config_file_path, c.startup_notes.len()), (None, 0));
    }
}
