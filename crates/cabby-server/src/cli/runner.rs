//! The server runner (upstream `cli/cli.go`, `cli/runner_options.go` and
//! `cli/embed.go`).
//!
//! # Threads and runtime
//!
//! The runner is synchronous: [`Runner::run`] blocks its thread until the server
//! stops. Network I/O (HTTP, WebSocket, RPC) runs on the Tokio runtime current
//! when the runner was created ([`crate::server::runtime_handle`]); node work
//! that may block runs on the node's pools (see [`crate::node`]). Shutdown runs
//! on a thread of its own, so blocking shutdown steps never hold a runtime
//! worker.

use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use cabby_core::broker as core_broker;
use cabby_core::common::Controller;
use cabby_core::identity::{IdentifiableController, Identifier, IdentifierPipeline, JwtIdentifier, PublicIdentifier};
use cabby_core::logger::{Attr, Level, LogValue};
use cabby_core::pubsub as core_pubsub;
use cabby_core::router::RouterController;
use cabby_core::streams::StreamsController;
use cabby_core::utils::all_pools;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

use super::adapters::{
    CoreBroadcaster, CoreBroker, CoreSubscriber, DeferredController, Events, NodeBroker, NodeHandler, RpcController,
    ShutdownContext, ShutdownFn, SubscriberBroadcaster, block_on, forward_errors_verbatim, shut_down_server,
};
use super::drain::{self, Timeline};
use super::session_options::{default_websocket_handler, secs};
use super::{
    BroadcastHandler, Broadcaster, BroadcastersFactory, Broker, BrokerFactory, CliError, ControllerFactory, LogSink,
    RunnerOption, Shutdownable, Subscriber, SubscriberFactory, SubscriberHandler,
};
use crate::config::{Config, EnvMap, StartupNote};
use crate::debug_console::{self, DebugTape};
use crate::metrics::{Instrumenter, Metrics, StatsdWriter};
use crate::node::{DisconnectQueue, Disconnector, Node, NodeOption, NoopDisconnectQueue, NullController};
use crate::rpc::Context;
use crate::server::{self, HttpServer, ServerDefaults};

/// errorx `AssertionFailed.New(msg)`.
fn assertion_failed(msg: &str) -> CliError {
    CliError(format!("common.assertion_failed: {msg}"))
}

/// errorx `IllegalArgument.New(msg)`.
fn illegal_argument(msg: &str) -> CliError {
    CliError(format!("common.illegal_argument: {msg}"))
}

/// errorx `Decorate(err, msg)`.
fn decorate(err: impl std::fmt::Display, msg: &str) -> CliError {
    CliError(format!("{msg}, cause: {err}"))
}

fn log_info(msg: &str) {
    crate::metrics::log(Level::Info, msg, &[]);
}

/// Logged when the detected Fly preset leaves embedded NATS off because no
/// `nats-server` executable was found (D-139).
const EMBEDDED_NATS_SKIPPED: &str = "embedded NATS is off: the fly preset turns it on, but no nats-server \
    executable was found. This node runs without the NATS cluster the preset forms: broadcasts are not shared \
    with other Machines. Install nats-server or set CABBY_NATS_SERVER_BIN to its path to form the cluster, or \
    set --pubsub=none to run this node alone without this warning";

enum SubscriberSource {
    Custom(SubscriberFactory),
    Default,
}

enum BrokerSource {
    Custom(BrokerFactory),
    Default,
}

enum BroadcastersSource {
    Custom(BroadcastersFactory),
    Default,
}

/// The broker as the runner sees it, and as the node uses it.
type BrokerPair = (Arc<dyn Broker>, Arc<dyn core_broker::Broker>);

/// The subscriber in both shapes the runner needs.
struct RunnerSubscriber {
    runner: Arc<dyn Subscriber>,
    broadcaster: Arc<dyn core_broker::Broadcaster>,
    /// The default Redis pub/sub subscriber, on these Redis settings.
    redis: Option<crate::redis::RedisConfig>,
}

/// Assembles and runs a server node (upstream `cli.Runner`).
pub struct Runner {
    name: String,
    config: Config,
    controller_factory: Option<ControllerFactory>,
    subscriber_factory: Option<SubscriberSource>,
    broker_factory: Option<BrokerSource>,
    broadcasters_factory: Option<BroadcastersSource>,
    metrics: Arc<Metrics>,
    shutdownables: Vec<Arc<dyn Shutdownable>>,
    /// The shutdown steps of the HTTP servers of the API and the Pusher API
    /// on their own ports: they run right after the main server's, before
    /// the node's (see [`Runner::stop_listeners_first`]).
    listener_shutdownables: Vec<Arc<dyn Shutdownable>>,
    shutdown_ctx: ShutdownContext,
    events: Events,
    events_rx: Receiver<Result<(), CliError>>,
    runtime: Handle,
    node: Option<Arc<Node>>,
    node_broker: Option<Arc<dyn core_broker::Broker>>,
    /// The Redis broker, through which nodes share their Pusher channels (D-250).
    redis_broker: Option<Arc<crate::broker::RedisBroker>>,
    /// The router route for the Pusher channel, attached once the broker exists.
    pusher_controller: Option<Arc<DeferredController>>,
    /// Shut down when [`Runner::run`], [`Runner::run_node`] or [`Runner::embed`]
    /// fails after it was created: the SQLite broker, so a failed start leaves
    /// its file clean (everything it assigned is persisted) and the next start
    /// keeps the epoch.
    startup_cleanup: Option<Arc<dyn Shutdownable>>,
    /// The records of [`startup_warnings`] not logged yet.
    startup_warnings: Vec<StartupWarning>,
}

/// Who runs the node's endpoints: [`Runner::serve`], which stops the main
/// port's server first, or an embedding application, which Cabby does not
/// stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hosting {
    Served,
    Embedded,
}

impl std::fmt::Debug for Runner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runner").field("name", &self.name).finish_non_exhaustive()
    }
}

/// Replaces `copy` with `after` when it is still the copy of `before` (upstream
/// components share pointers to the main Redis/NATS sections, so presets that
/// change those sections reach them).
fn refresh_copy<T: Clone + PartialEq>(copy: &mut Option<T>, before: &T, after: &T) {
    if copy.as_ref() == Some(before) {
        *copy = Some(after.clone());
    }
}

impl Runner {
    /// Upstream `NewRunner(config, options)`: applies the options, initializes
    /// the default logger (unless one was given), loads the presets and creates
    /// the metrics.
    pub fn new(config: Config, options: Vec<RunnerOption>) -> Result<Runner, CliError> {
        let (events, events_rx) = mpsc::channel();
        let timeout = secs(config.app.shutdown_timeout);
        let mut r = Runner {
            name: String::new(),
            config,
            controller_factory: None,
            subscriber_factory: None,
            broker_factory: None,
            broadcasters_factory: None,
            metrics: Arc::new(Metrics::new(Vec::new(), 0)),
            shutdownables: Vec::new(),
            listener_shutdownables: Vec::new(),
            shutdown_ctx: ShutdownContext::new(timeout),
            events,
            events_rx,
            runtime: server::runtime_handle(),
            node: None,
            node_broker: None,
            redis_broker: None,
            pusher_controller: None,
            startup_cleanup: None,
            startup_warnings: Vec::new(),
        };
        r.check_and_set_defaults(options)?;
        Ok(r)
    }

    fn check_and_set_defaults(&mut self, options: Vec<RunnerOption>) -> Result<(), CliError> {
        let mut logger = None;
        for opt in options {
            match opt {
                RunnerOption::Name(name) => self.name = name,
                RunnerOption::Logger(sink) => logger = Some(sink),
                RunnerOption::DefaultRpcController => self.set_controller(default_rpc_controller())?,
                RunnerOption::Controller(factory) => self.set_controller(factory)?,
                RunnerOption::Shutdownable(s) => self.shutdownables.push(s),
                RunnerOption::Subscriber(factory) => self.set_subscriber(SubscriberSource::Custom(factory))?,
                RunnerOption::DefaultSubscriber => self.set_subscriber(SubscriberSource::Default)?,
                RunnerOption::Broker(factory) => self.set_broker(BrokerSource::Custom(factory))?,
                RunnerOption::DefaultBroker => self.set_broker(BrokerSource::Default)?,
                RunnerOption::Broadcasters(factory) => {
                    self.broadcasters_factory = Some(BroadcastersSource::Custom(factory));
                }
                RunnerOption::DefaultBroadcaster => self.broadcasters_factory = Some(BroadcastersSource::Default),
            }
        }

        match logger {
            None => {
                crate::metrics::init_logger(&self.config.log.log_format, &self.config.log.log_level)
                    .map_err(|e| decorate(e, LOGGER_FAILED))?;
                crate::metrics::set_log_attrs(vec![Attr::new("nodeid", LogValue::String(self.config.id.clone()))]);
            }
            Some(LogSink::Discard) => crate::metrics::discard_logs(),
            Some(LogSink::Default) => {}
        }

        let env: EnvMap = std::env::vars_os()
            .map(|(k, v)| (k.to_string_lossy().into_owned(), v.to_string_lossy().into_owned()))
            .collect();
        let presets = self.config.presets(&env);
        if !presets.is_empty() {
            crate::metrics::log(
                Level::Info,
                "load presets",
                &[
                    Attr::new("context", LogValue::String("config".into())),
                    Attr::new("presets", LogValue::String(presets.join(","))),
                ],
            );
        }
        let prepared = apply_presets(&mut self.config, &env)?;
        self.startup_warnings = startup_warnings(&self.config, &prepared);
        self.log_startup_warnings(Stage::Presets);

        server::set_defaults(ServerDefaults::from(&self.config.server));

        if self.name.is_empty() {
            return Err(assertion_failed("Name is blank, specify WithName()"));
        }
        if self.controller_factory.is_none() {
            return Err(assertion_failed("Controller is blank, specify WithController()"));
        }
        if self.broker_factory.is_none() {
            return Err(assertion_failed("Broker is blank, specify WithBroker()"));
        }
        if self.subscriber_factory.is_none() {
            return Err(assertion_failed("Subscriber is blank, specify WithSubscriber()"));
        }

        self.metrics = Arc::new(new_metrics(&self.config)?);
        Ok(())
    }

    fn set_controller(&mut self, factory: ControllerFactory) -> Result<(), CliError> {
        if self.controller_factory.is_some() {
            return Err(illegal_argument("Controller has been already assigned"));
        }
        self.controller_factory = Some(factory);
        Ok(())
    }

    fn set_subscriber(&mut self, source: SubscriberSource) -> Result<(), CliError> {
        if self.subscriber_factory.is_some() {
            return Err(illegal_argument("Subscriber has been already assigned"));
        }
        self.subscriber_factory = Some(source);
        Ok(())
    }

    fn set_broker(&mut self, source: BrokerSource) -> Result<(), CliError> {
        if self.broker_factory.is_some() {
            return Err(illegal_argument("Broker has been already assigned"));
        }
        self.broker_factory = Some(source);
        Ok(())
    }

    /// The runner's metrics (upstream `Instrumenter()`).
    pub fn instrumenter(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    /// The node, once [`Runner::run_node`] has built it.
    pub fn node(&self) -> Option<Arc<Node>> {
        self.node.clone()
    }

    // --- Run --------------------------------------------------------------------

    /// Starts the server and blocks until it stops: a signal-initiated shutdown
    /// completed (`Ok`) or a component failed (upstream `Run`).
    pub fn run(&mut self) -> Result<(), CliError> {
        let result = self.serve();
        self.clean_up_after(&result);
        result
    }

    /// On a failed start (or a component failure), shuts down what must not be
    /// left half-open; a no-op after a completed shutdown.
    fn clean_up_after<T>(&self, result: &Result<T, CliError>) {
        if result.is_err()
            && let Some(cleanup) = &self.startup_cleanup
        {
            let _ = cleanup.shutdown();
        }
    }

    fn serve(&mut self) -> Result<(), CliError> {
        let _guard = self.runtime.enter();
        self.start_serving()?;
        super::signals::listen(
            self.shutdownables.clone(),
            self.shutdown_ctx.clone(),
            secs(self.config.app.shutdown_timeout),
            self.events.clone(),
        )?;

        // Wait for an error (or none).
        self.events_rx.recv().unwrap_or(Ok(()))
    }

    /// Starts the node and the servers, and puts their shutdown steps in
    /// order: everything [`Runner::serve`] does before it handles signals.
    pub(crate) fn start_serving(&mut self) -> Result<(), CliError> {
        // Before anything starts (D-066).
        check_before_start(&self.config, self.built_adapters())?;
        let _guard = self.runtime.enter();
        let procs = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        self.announce_debug_mode();
        log_info(&format!(
            "Starting {} {}{} (pid: {}, open file limit: {}, gomaxprocs: {procs})",
            self.name,
            crate::version::label(),
            mruby_support(),
            std::process::id(),
            open_file_limit()
        ));

        if let Some(path) = &self.config.config_file_path {
            log_info(&format!("Using configuration from file: {}", path.display()));
        }
        self.log_startup_warnings(Stage::Start);

        // Before the node, whose HTTP broadcast endpoint may share its port.
        let c = self.config.clone();
        let ws_server = server::for_port(&c.server.port.to_string()).map_err(|e| decorate(e, &ws_server_failed(&c)))?;
        // The servers of the ports that endpoints may share accept once every
        // route is mounted: one started early (by the HTTP broadcast
        // endpoint, while the node is built) would answer 404 meanwhile.
        let mut others = port_servers(&c, shared_metrics_port(&c))
            .into_iter()
            // After the main server, the first; port 0 is the main port.
            .skip(1)
            .filter(|&(on, port, _)| on && port != 0)
            .map(|(_, port, _)| server::for_port(&port.to_string()).map_err(|e| CliError(e.0)))
            .collect::<Result<Vec<_>, _>>()?;
        // A dedicated API and HTTP broadcaster can share a loopback
        // address even when the main server listens on all interfaces.
        if api_shares_broadcast(&c) {
            let (srv, _) = server::for_host_port(api_host(&c), &c.api.port.to_string()).map_err(|e| CliError(e.0))?;
            others.push(srv);
        }
        let mut held = HeldServers::new(std::iter::once(ws_server.clone()).chain(others));
        let node = self.start_node(Hosting::Served, &mut held)?;
        let metrics_server = self.mount_metrics()?;

        let ws_handler = default_websocket_handler(node.clone(), &c);
        for path in &c.ws.paths {
            ws_server.setup_handler(path, ws_handler.clone());
            log_info(&format!("Handle WebSocket connections at {}{path}", ws_server.address()));
        }

        if c.pusher.enabled() {
            self.mount_pusher(&node, &ws_server)?;
        }

        let stopping = CancellationToken::new();
        ws_server.setup_handler(&c.server.health_path, server::health_endpoint_until(stopping.clone()));
        log_info(&format!("Handle health requests at {}{}", ws_server.address(), c.server.health_path));

        if c.sse.enabled {
            log_info(&format!("Handle SSE requests at {}{}", ws_server.address(), c.sse.path));
            let extractor: Option<crate::sse::SharedHeadersExtractor> =
                Some(Arc::new(super::session_options::headers_extractor(&c)));
            let metrics: Option<Arc<dyn Instrumenter>> = Some(self.metrics.clone() as Arc<dyn Instrumenter>);
            ws_server.setup_handler(
                &c.sse.path,
                crate::sse::handler(node.clone(), metrics, ws_server.shutdown_token(), extractor, &c.sse),
            );
        }

        if c.graphql.enabled {
            log_info(&format!("Handle GraphQL WebSocket connections at {}{}", ws_server.address(), c.graphql.path));
            ws_server
                .setup_handler(&c.graphql.path, crate::graphql::handler(node.clone(), ws_server.shutdown_token(), &c));
        }

        if c.poll.enabled {
            log_info(&format!("Handle HTTP long polling at {}{}", ws_server.address(), c.poll.path));
            ws_server.setup_handler(&c.poll.path, crate::poll::handler(node.clone(), ws_server.shutdown_token(), &c));
        }

        if c.ds.enabled {
            let ds_path = format!("{}/*", c.ds.path);
            log_info(&format!("Handle Durable Streams requests at {}{ds_path}", ws_server.address()));
            let extractor: Option<crate::ds::SharedHeadersExtractor> =
                Some(Arc::new(super::session_options::headers_extractor(&c)));
            let metrics: Option<Arc<dyn Instrumenter>> = Some(self.metrics.clone() as Arc<dyn Instrumenter>);
            let broker = self.node_broker.clone().ok_or_else(|| assertion_failed("broker is not initialized"))?;
            // Upstream reuses the runner's streams controller, or builds one from config.
            let streams = Some(Arc::new(StreamsController::for_config(&c.streams)));
            let handler = crate::ds::handler(
                node.clone(),
                broker,
                streams,
                metrics,
                ws_server.shutdown_token(),
                extractor,
                &c.ds,
            )
            .map_err(|e| decorate(CliError(e.to_string()), "failed to initialize Durable Streams handler"))?;
            ws_server.setup_handler(&ds_path, handler);
        }

        self.start_api_server(&node, &mut held)?;
        self.start_debug_console(&node, &ws_server, &mut held)?;
        self.start_metrics(metrics_server, &ws_server)?;

        ws_server
            .start_and_announce("WebSocket server")
            .map_err(|e| CliError(format!("WebSocket server at {} stopped: {e}", ws_server.address())))?;
        held.release();

        // Health answers 503, the delay, the drain; then the listeners stop.
        let timeline = Timeline::new(c.app.shutdown_delay, c.app.shutdown_drain_window);
        let target = drain::Server { stopping, http: ws_server.clone(), node: node.clone() };
        let (runtime, ctx) = (self.runtime.clone(), self.shutdown_ctx.clone());
        let timeline = Arc::new(ShutdownFn(move || block_on(&runtime, timeline.run(&target, &ctx.get()))));
        self.stop_listeners_first(timeline, ws_server.clone());
        Ok(())
    }

    /// Puts `before` (the delay and the drain), then the shutdown of the main
    /// server, then those of the API and Pusher API servers on their own
    /// ports, ahead of the other steps (the first of which stops the HTTP
    /// broadcast endpoint on a port of its own, see [`Runner::build_node`]):
    /// we MUST first stop accepting new connections and requests, then
    /// gracefully disconnect active clients, so that no request reaches a
    /// node or a broker being shut down.
    fn stop_listeners_first(&mut self, before: Arc<dyn Shutdownable>, main: Arc<HttpServer>) {
        let mut first = vec![before, self.server_shutdown(main)];
        first.append(&mut self.listener_shutdownables);
        self.shutdownables.splice(0..0, first);
    }

    /// Builds and starts the node and its components (upstream unexported
    /// `runNode`); the node is then available from [`Runner::node`].
    pub fn run_node(&mut self) -> Result<(), CliError> {
        let result = self.build_node(Hosting::Embedded).map(drop);
        self.clean_up_after(&result);
        result
    }

    fn build_node(&mut self, hosting: Hosting) -> Result<Arc<Node>, CliError> {
        check_http_broadcast_port_conflict(&self.config)?;
        let mut held = HeldServers::default();
        let node = self.start_node(hosting, &mut held)?;
        held.release();
        Ok(node)
    }

    fn start_node(&mut self, hosting: Hosting, held: &mut HeldServers) -> Result<Arc<Node>, CliError> {
        let _guard = self.runtime.enter();
        let metrics = self.metrics.clone();
        {
            let (m, runtime) = (metrics.clone(), self.runtime.clone());
            self.shutdownables
                .push(Arc::new(ShutdownFn(move || block_on(&runtime, m.shutdown()).map_err(|e| CliError(e.0)))));
        }

        let controller = self.new_controller(metrics.clone())?;

        let mut options = vec![
            NodeOption::Controller(controller.clone()),
            NodeOption::Instrumenter(metrics.clone() as Arc<dyn Instrumenter>),
            NodeOption::Id(self.config.id.clone()),
        ];
        // Only the server mounts the console: an embedded node has no use for a tape.
        if self.config.debug_console.enabled && hosting == Hosting::Served {
            let tape = DebugTape::new(self.config.debug_console.max_events, self.config.pusher.enabled());
            options.push(NodeOption::DebugTape(Arc::new(tape)));
        }
        let node = Node::new(self.config.app.clone(), options);
        let mut node_shutdownables: Vec<Arc<dyn Shutdownable>> = {
            let (n, ctx) = (node.clone(), self.shutdown_ctx.clone());
            vec![Arc::new(ShutdownFn(move || n.shutdown(&ctx.get()).map_err(|e| CliError(e.0))))]
        };

        let subscriber = self.new_subscriber(&node).map_err(|e| decorate(e, PUBSUB_FAILED))?;

        let (runner_broker, node_broker) =
            self.new_broker(&node, &subscriber, hosting).map_err(|e| decorate(e, BROKER_FAILED))?;
        log_info(&runner_broker.announce());
        node.set_broker(node_broker.clone());
        node.set_sessions_ttl(Duration::from_secs(u64::try_from(self.config.broker.sessions_ttl).unwrap_or(0)));
        self.node_broker = Some(node_broker);

        check_disconnector(&self.config)?;
        let disconnector: Arc<dyn Disconnector> = if self.config.disconnector_disabled {
            Arc::new(NoopDisconnectQueue)
        } else {
            Arc::new(DisconnectQueue::new(node.clone(), &self.config.disconnect_queue))
        };
        {
            let d = disconnector.clone();
            std::thread::Builder::new()
                .name("cabby-disconnector".into())
                .spawn(move || {
                    let _ = d.run();
                })
                .map_err(|e| decorate(e, DISCONNECTOR_FAILED))?;
        }
        node.set_disconnector(disconnector);
        held.node = Some(node.clone());

        if self.config.embedded_nats.enabled {
            let service = Arc::new(crate::enats::Service::new(&self.config.embedded_nats));
            // Upstream's server runs in-process: it cannot die on its own and
            // leave AnyCable running.
            let events = self.events.clone();
            service.on_exit(move |e| {
                let _ = events.send(Err(CliError(e.0)));
            });
            service.start().map_err(|e| decorate(e, "failed to start embedded NATS server"))?;
            log_info(&crate::enats::started_message(&self.config.embedded_nats.service_addr));
            self.shutdownables.push(Arc::new(ShutdownFn(move || service.shutdown().map_err(|e| CliError(e.0)))));
        }

        node.start().map_err(|e| decorate(e, "failed to initialize application"))?;

        subscriber.runner.start().map_err(|e| decorate(e, "failed to start subscriber"))?;
        runner_broker.start().map_err(|e| decorate(e, "failed to start broker"))?;

        // The HTTP broadcast endpoint on a port of its own (or on any port,
        // embedded: then no other step stops its server) stops before the
        // node, as the other listeners do (D-201); on a port another endpoint
        // shares, after the node, before the broker. Its server stops
        // gracefully either way.
        let mut listener_steps: Vec<Arc<dyn Shutdownable>> = Vec::new();
        if let Some(source) = self.broadcasters_factory.take() {
            // Whether its step goes with the listeners' steps.
            let mut with_listeners = hosting == Hosting::Embedded;
            if self.config.broadcasts("http") {
                match http_broadcast_listener(&self.config, shared_metrics_port(&self.config)) {
                    BroadcastListener::Shared(_) => {
                        // The other endpoint's server, with its host, before
                        // the broadcast endpoint asks for the port.
                        server::for_port(&self.config.http_broadcast.port.to_string())
                            .map_err(|e| decorate(e, "failed to initialize the HTTP broadcast server"))?;
                    }
                    BroadcastListener::Own(host) => {
                        self.config.http_broadcast.host = host;
                        with_listeners = true;
                    }
                }
            }
            let handler = Arc::new(NodeHandler(node.clone()));
            let broadcasters = match source {
                BroadcastersSource::Custom(factory) => factory(handler as Arc<dyn BroadcastHandler>, &self.config),
                BroadcastersSource::Default => self.default_broadcasters(handler),
            }
            .map_err(|e| decorate(e, BROADCASTERS_FAILED))?;
            for broadcaster in broadcasters {
                broadcaster.start().map_err(|e| decorate(e, "failed to start broadcaster"))?;
                if !broadcaster.is_http_endpoint() {
                    node_shutdownables.push(broadcaster);
                    continue;
                }
                // Its server stops as the others do, waiting for its listener
                // and its requests within the time left. A stop that runs out
                // of time is logged and the shutdown goes on: an embedded
                // shutdown ends at the first failed step, and the node and the
                // broker are still to stop.
                let srv = server::for_port(&self.config.http_broadcast.port.to_string()).map_err(|e| CliError(e.0))?;
                held.broadcast = Some(srv.clone());
                let stop_server = self.server_shutdown(srv);
                let step: Arc<dyn Shutdownable> = Arc::new(ShutdownFn(move || {
                    if let Err(e) = stop_server.shutdown() {
                        let attrs = [Attr::new("error", LogValue::String(e.0))];
                        crate::metrics::log(Level::Warn, "failed to stop the HTTP broadcast server", &attrs);
                    }
                    broadcaster.shutdown()
                }));
                if with_listeners { listener_steps.push(step) } else { node_shutdownables.push(step) }
            }
        }

        // Drain broadcasters before closing the broker, and keep pub/sub
        // available until both stop.
        node_shutdownables.push(runner_broker);
        node_shutdownables.push(subscriber.runner);

        controller.start().map_err(|e| decorate(e.message, "failed to initialize RPC controller"))?;

        // Shared services, such as embedded NATS, must outlive the components using them.
        node_shutdownables.append(&mut self.shutdownables);
        // Listeners first, also when embedded; `serve` puts the main server
        // and the API servers ahead of them (`stop_listeners_first`).
        listener_steps.append(&mut node_shutdownables);
        self.shutdownables = listener_steps;

        self.announce_go_pools();
        self.node = Some(node.clone());
        Ok(node)
    }

    /// Components to shut down, in shutdown order (upstream unexported `shutdownables`).
    pub fn shutdownables(&self) -> Vec<Arc<dyn Shutdownable>> {
        self.shutdownables.clone()
    }

    /// Upstream `Embed`: starts the node without the HTTP endpoints and signal
    /// handling, for embedding the server into another application.
    pub fn embed(mut self) -> Result<Embedded, CliError> {
        self.announce_debug_mode();
        log_info(&format!(
            "Starting embedded {} {}{} (open file limit: {})",
            self.name,
            crate::version::label(),
            mruby_support(),
            open_file_limit()
        ));
        let built = self.build_node(Hosting::Embedded);
        self.clean_up_after(&built);
        let node = built?;
        let metrics = self.metrics.clone();
        let events = self.events.clone();
        self.runtime.spawn(async move {
            if let Err(e) = metrics.run().await {
                let _ = events.send(Err(CliError(format!("!!! Metrics module failed to start !!!\n{e}"))));
            }
        });
        Ok(Embedded { node, runner: self })
    }

    fn announce_debug_mode(&self) {
        if self.config.log.debug {
            crate::metrics::log(Level::Debug, "🔧 🔧 🔧 Debug mode is on 🔧 🔧 🔧", &[]);
        }
    }

    /// Logs the records of [`startup_warnings`] for `stage`.
    fn log_startup_warnings(&mut self, stage: Stage) {
        let (now, later) = std::mem::take(&mut self.startup_warnings).into_iter().partition(|w| w.stage == stage);
        self.startup_warnings = later;
        for record in now {
            crate::metrics::log(record.level, &record.message, &record.attrs);
        }
    }

    /// The adapters the runner builds itself rather than through a factory
    /// of the embedding application.
    fn built_adapters(&self) -> BuiltAdapters {
        BuiltAdapters {
            pubsub: !matches!(self.subscriber_factory, Some(SubscriberSource::Custom(_))),
            broker: !matches!(self.broker_factory, Some(BrokerSource::Custom(_))),
            broadcasters: matches!(self.broadcasters_factory, Some(BroadcastersSource::Default)),
        }
    }

    fn announce_go_pools(&self) {
        let pools: Vec<String> = all_pools().iter().map(|p| format!("{}: {}", p.name, p.size)).collect();
        crate::metrics::log(Level::Debug, &format!("Go pools initialized ({})", pools.join(", ")), &[]);
    }

    // --- Components ---------------------------------------------------------------

    /// Upstream `newController`: the controller from the factory, wrapped with
    /// the identifiers (JWT, public) and the channels router.
    fn new_controller(&mut self, metrics: Arc<Metrics>) -> Result<Arc<dyn Controller>, CliError> {
        let factory = self.controller_factory.take().ok_or_else(|| assertion_failed("Controller is blank"))?;
        let mut controller =
            factory(metrics, &self.config).map_err(|e| decorate(e, "!!! Failed to initialize controller !!!"))?;
        let c = &self.config;

        let mut ids: Vec<Arc<dyn Identifier>> = Vec::new();
        if c.jwt.enabled() {
            ids.push(Arc::new(JwtIdentifier::new(&c.jwt)));
            log_info(&format!("JWT authentication is enabled (param: {}, enforced: {})", c.jwt.param, c.jwt.force));
        }
        if c.skip_auth {
            ids.push(Arc::new(PublicIdentifier::new()));
            log_info("connection authentication is disabled");
        }
        if ids.len() > 1 {
            let pipeline: Arc<dyn Identifier> = Arc::new(IdentifierPipeline::new(ids));
            controller = Arc::new(IdentifiableController::new(controller, pipeline));
        } else if let Some(id) = ids.pop() {
            controller = Arc::new(IdentifiableController::new(controller, id));
        }

        let mut router = RouterController::new(Arc::new(NullController));
        let mut routes = Vec::new();
        if !c.streams.pubsub_channel.is_empty() {
            let _ = router.route(&c.streams.pubsub_channel, Arc::new(StreamsController::for_config(&c.streams)));
            routes.push(c.streams.pubsub_channel.clone());
        }
        // An empty key (`none`) rejects every name.
        if c.streams.turbo
            && let Some(key) = c.streams.turbo_key()
        {
            let _ = router.route("Turbo::StreamsChannel", Arc::new(StreamsController::turbo(key)));
            routes.push("Turbo::StreamsChannel".to_owned());
        }
        if c.streams.cable_ready
            && let Some(key) = c.streams.cable_ready_key()
        {
            let _ = router.route("CableReady::Stream", Arc::new(StreamsController::cable_ready(key)));
            routes.push("CableReady::Stream".to_owned());
        }
        // Upstream routes the Pusher channel after the node and broker exist; the
        // route is registered now and its controller attached in `run`. It is not
        // part of the "Using channels router" line, as upstream logs that earlier.
        if c.pusher.enabled() {
            let deferred = Arc::new(DeferredController::default());
            let _ = router.route(crate::pusher::CHANNEL_NAME, deferred.clone());
            self.pusher_controller = Some(deferred);
        }
        if !router.empty() {
            router.set_default(controller);
            if !routes.is_empty() {
                log_info(&format!("Using channels router: {}", routes.join(", ")));
            }
            controller = Arc::new(router);
        }

        Ok(controller)
    }

    fn new_subscriber(&mut self, node: &Arc<Node>) -> Result<RunnerSubscriber, CliError> {
        let handler: Arc<dyn SubscriberHandler> = node.weak();
        match self.subscriber_factory.take() {
            Some(SubscriberSource::Custom(factory)) => {
                let runner = factory(handler, &self.config)?;
                Ok(RunnerSubscriber {
                    broadcaster: Arc::new(SubscriberBroadcaster(runner.clone())),
                    runner,
                    redis: None,
                })
            }
            Some(SubscriberSource::Default) | None => {
                // Upstream `WithDefaultSubscriber`.
                let c = &self.config;
                let inner: Arc<dyn core_pubsub::Subscriber> = match c.pubsub_adapter.as_str() {
                    "" | "none" => Arc::new(core_pubsub::LegacySubscriber::new(handler)),
                    // The pub/subs that refuse streams: the node asks them
                    // which (D-178, D-194).
                    "redis" => refusing(
                        node,
                        crate::pubsub::RedisSubscriber::new(handler, &c.redis_pubsub)
                            .map_err(|e| CliError(e.0))?
                            .with_broadcast_channel(&c.legacy_redis_broadcast.channel)
                            .with_metrics(self.metrics.clone()),
                    ),
                    "nats" => refusing(
                        node,
                        crate::pubsub::NatsSubscriber::new(handler, &c.nats_pubsub)
                            .map_err(|e| CliError(e.0))?
                            .with_broadcast_channel(&c.nats_broadcast.channel),
                    ),
                    // Cabby only (D-070).
                    "postgres" => Arc::new(
                        crate::postgres::PostgresSubscriber::new(
                            handler,
                            &c.postgres,
                            crate::postgres::Metrics::register_once(&self.metrics),
                        )
                        .map_err(|e| CliError(e.0))?,
                    ),
                    other => return Err(unsupported("subscriber", other)),
                };
                let redis =
                    (c.pubsub_adapter == "redis").then(|| crate::redis::or_defaults(c.redis_pubsub.redis.as_ref()));
                let core = Arc::new(CoreSubscriber { inner, events: self.events.clone() });
                Ok(RunnerSubscriber { runner: core.clone(), broadcaster: Arc::new(SubscriberBroadcaster(core)), redis })
            }
        }
    }

    fn new_broker(
        &mut self,
        node: &Arc<Node>,
        subscriber: &RunnerSubscriber,
        hosting: Hosting,
    ) -> Result<BrokerPair, CliError> {
        match self.broker_factory.take() {
            Some(BrokerSource::Custom(factory)) => {
                let broker = factory(subscriber.runner.clone(), &self.config)?;
                let node_broker = Arc::new(NodeBroker {
                    broker: broker.clone(),
                    legacy: core_broker::Legacy::new(subscriber.broadcaster.clone()),
                });
                Ok((broker, node_broker))
            }
            Some(BrokerSource::Default) | None => {
                if self.config.broker.adapter == "sqlite" {
                    return self.new_sqlite_broker(node, subscriber.broadcaster.clone());
                }
                // Upstream `WithDefaultBroker`.
                let br = subscriber.broadcaster.clone();
                let c = &mut self.config;
                let inner: Arc<dyn core_broker::Broker> = match c.broker.adapter.as_str() {
                    "" | "none" => Arc::new(core_broker::Legacy::new(br)),
                    "memory" => Arc::new(core_broker::Memory::new(
                        Some(br),
                        Some(node.weak() as Arc<dyn core_broker::Presenter>),
                        &c.broker,
                        Arc::new(core_broker::SystemClock),
                    )),
                    "nats" => {
                        // Upstream: JetStream is only needed when NATS is the broker.
                        c.embedded_nats.jetstream = true;
                        let nats = core_broker::Nats::new(Some(br), &c.broker, &c.nats);
                        // Upstream `Start(r.errChan)`: a JetStream that never
                        // becomes available stops the server.
                        nats.set_done(forward_errors_verbatim::<core_broker::BrokerError>(&self.events));
                        Arc::new(nats)
                    }
                    // Cabby only (D-069).
                    "redis" => {
                        let broker = crate::broker::RedisBroker::new(
                            Some(br),
                            Some(node.weak() as Arc<dyn core_broker::Presenter>),
                            &c.broker,
                            &c.redis,
                            &c.redis_broker,
                            Some(self.metrics.clone() as Arc<dyn Instrumenter>),
                        )
                        .map_err(|e| CliError(e.message))?;
                        // Redis pub/sub on the same Redis: the broadcast script
                        // publishes (D-144), what pub/sub carries only (D-194).
                        let same_redis = subscriber.redis.as_ref() == Some(&c.redis);
                        let broker = Arc::new(if same_redis {
                            broker.publishing().channel_prefix(&c.redis_pubsub.channel_prefix)
                        } else {
                            broker
                        });
                        // Before the broker starts, see there. An embedded
                        // node has no Pusher endpoint, and so no part in it.
                        if c.pusher.enabled() && hosting == Hosting::Served {
                            broker.pusher_cluster();
                        }
                        self.redis_broker = Some(broker.clone());
                        broker
                    }
                    // Cabby only (D-071).
                    "postgres" => Arc::new(
                        crate::postgres::PostgresBroker::new(
                            Some(br),
                            &c.broker,
                            &c.postgres,
                            crate::postgres::Metrics::register_once(&self.metrics),
                        )
                        .map_err(|e| CliError(e.message))?,
                    ),
                    other => return Err(unsupported("broker", other)),
                };
                Ok((Arc::new(CoreBroker(inner.clone())), inner))
            }
        }
    }

    /// `--broker=sqlite` (Cabby only, D-065): the memory broker with a
    /// write-behind SQLite copy, loaded before the server accepts connections.
    fn new_sqlite_broker(
        &mut self,
        node: &Arc<Node>,
        broadcaster: Arc<dyn core_broker::Broadcaster>,
    ) -> Result<BrokerPair, CliError> {
        let options = super::sqlite::sqlite_options(&self.config)?;
        let observer = Arc::new(super::sqlite::MetricsObserver::new(self.metrics.clone() as Arc<dyn Instrumenter>));
        let broker = Arc::new(
            core_broker::SqliteBroker::open(
                Some(broadcaster),
                Some(node.weak() as Arc<dyn core_broker::Presenter>),
                &self.config.broker,
                &options,
                Arc::new(core_broker::SystemClock),
                observer,
            )
            .map_err(|e| CliError(e.message))?,
        );
        let runner =
            Arc::new(super::sqlite::SqliteRunnerBroker { broker: broker.clone(), ctx: self.shutdown_ctx.clone() });
        self.startup_cleanup = Some(runner.clone());
        let runner: Arc<dyn Broker> = runner;
        let node_broker: Arc<dyn core_broker::Broker> = broker;
        Ok((runner, node_broker))
    }

    /// Upstream `WithDefaultBroadcaster`: one broadcaster per configured adapter.
    fn default_broadcasters(&self, handler: Arc<NodeHandler>) -> Result<Vec<Arc<dyn Broadcaster>>, CliError> {
        let c = &self.config;
        let h: Arc<dyn cabby_core::broadcast::Handler> = handler;
        let mut out: Vec<Arc<dyn Broadcaster>> = Vec::new();
        for adapter in &c.broadcast_adapters {
            let inner: Arc<dyn cabby_core::broadcast::Broadcaster> = match adapter.as_str() {
                "http" => Arc::new(crate::broadcast::HttpBroadcaster::new(h.clone(), &c.http_broadcast)),
                "redis" => Arc::new(
                    crate::broadcast::LegacyRedisBroadcaster::new(h.clone(), &c.legacy_redis_broadcast)
                        .with_metrics(self.metrics.clone()),
                ),
                "redisx" => Arc::new(crate::broadcast::RedisBroadcaster::new(h.clone(), &c.redis_broadcast)),
                "nats" => Arc::new(crate::broadcast::LegacyNatsBroadcaster::new(h.clone(), &c.nats_broadcast)),
                // Cabby only (D-070).
                "postgres" => Arc::new(
                    crate::postgres::PostgresBroadcaster::new(
                        h.clone(),
                        &c.postgres,
                        crate::postgres::Metrics::register_once(&self.metrics),
                    )
                    .map_err(|e| CliError(e.0))?,
                ),
                other => return Err(unsupported("broadcast", other)),
            };
            let http_endpoint = adapter == "http";
            out.push(Arc::new(CoreBroadcaster { inner, events: self.events.clone(), http_endpoint }));
        }
        Ok(out)
    }

    /// Upstream: the Pusher WebSocket endpoint, the `$pusher` channel controller
    /// and the Pusher REST API (on the main port, or its own when `api_port` is set).
    fn mount_pusher(&mut self, node: &Arc<Node>, ws_server: &server::HttpServer) -> Result<(), CliError> {
        let c = self.config.clone();
        let broker = self.node_broker.clone().ok_or_else(|| assertion_failed("broker is not initialized"))?;

        // The `$pusher` channel only accepts subscriptions from the Pusher endpoint.
        node.reserve_pusher_channel();

        let ws_path = c.pusher.websocket_path();
        let extractor: Option<crate::ws::SharedHeadersExtractor> =
            Some(Arc::new(super::session_options::headers_extractor(&c)));
        // The WebSocket endpoint's handler has warned about the settings
        // already (compression); this one shares them.
        let ws = crate::ws::Config { enable_compression: false, ..c.ws.clone() };
        ws_server.setup_handler(
            &ws_path,
            crate::pusher::websocket_handler(node.clone(), &c.pusher, &ws, extractor, c.broker.presence_ttl),
        );
        if let Some(deferred) = &self.pusher_controller {
            deferred.attach(Arc::new(crate::pusher::Controller::new(Some(broker.clone()), c.pusher.clone())));
        }
        log_info(&format!("Handle Pusher WebSocket connections at {}{ws_path}", ws_server.address()));

        let handler: Arc<dyn cabby_core::broadcast::Handler> =
            Arc::new(crate::pusher::NodeBroadcastHandler(node.clone()));
        // Nodes that share a Redis broker share their channels too.
        let cluster = self.redis_broker.as_ref().map(|broker| broker.pusher_cluster());
        if let Some(cluster) = &cluster {
            cluster.observe(node.hub());
        }
        if !c.pusher.webhook_url.is_empty() {
            let (runtime, ctx) = (self.runtime.clone(), self.shutdown_ctx.clone());
            let worker =
                crate::pusher::webhooks::Worker::start(&c.pusher, node, cluster.as_deref(), &self.metrics, &runtime)
                    .map_err(CliError)?;
            // Drain after the node has detached its sockets and before metrics flush.
            let step = Arc::new(ShutdownFn(move || shut_down_server(&runtime, &ctx, |left| worker.shutdown(left))));
            let tail = if c.embedded_nats.enabled { 2 } else { 1 };
            let pos = self.shutdownables.len().saturating_sub(tail);
            self.shutdownables.insert(pos, step);
        }
        let query: Arc<dyn crate::pusher::ChannelQuery> = match cluster {
            Some(cluster) => {
                // From here on, the other nodes leave webhooks to this one:
                // the worker has to be there.
                cluster.start().map_err(|e| decorate(e, "failed to start the Pusher cluster thread"))?;
                cluster
            }
            None => Arc::new(crate::pusher::NodeChannelQuery(node.clone())),
        };
        if c.pusher.api_port == 0 {
            let api_path = c.pusher.api_path();
            let rest =
                Arc::new(crate::pusher::RestApi::new(handler, broker, c.pusher.clone()).with_channel_query(query));
            ws_server.setup_handler(&api_path, rest.into_handler());
            log_info(&format!("Handle Pusher API requests at {}{api_path}", ws_server.address()));
        } else {
            let api = Arc::new(crate::pusher::Server::new(handler, broker, c.pusher.clone()).with_channel_query(query));
            api.start().map_err(|e| {
                decorate(
                    CliError(e.to_string()),
                    &format!("failed to initialize Pusher API server at port {}", c.pusher.api_port),
                )
            })?;
            api.run().map_err(|e| CliError(e.to_string()))?;
            let (srv, runtime, ctx) = (api.clone(), self.runtime.clone(), self.shutdown_ctx.clone());
            self.listener_shutdownables.push(Arc::new(ShutdownFn(move || {
                shut_down_server(&runtime, &ctx, |time_left| srv.shutdown(time_left))
            })));
        }
        Ok(())
    }

    /// Upstream `startAPIServer`.
    fn start_api_server(&mut self, node: &Arc<Node>, held: &mut HeldServers) -> Result<(), CliError> {
        if !api_enabled(&self.config) {
            return Ok(());
        }
        let c = &mut self.config;
        if c.api.secret.is_empty() && !c.secret.is_empty() {
            c.api.secret_base = c.secret.clone();
        }
        if c.api.port == 0 {
            c.api.port = u16::try_from(c.server.port).unwrap_or(0);
        }

        let broker = self.node_broker.clone().unwrap_or_else(|| node.broker());
        let handler = Arc::new(NodeHandler(node.clone()));
        let api = Arc::new(
            crate::api::Server::new(&mut c.api, broker, handler)
                .map_err(|e| decorate(e, "failed to initialize API server"))?,
        );
        let port = c.api.port.to_string();
        let shared = api_on_main_server(c) || api_shares_broadcast(c);
        let srv = if shared {
            server::for_port(&port)
        } else {
            ServerDefaults::from(&c.server).new_server(api_host(c), &port)
        }
        .map_err(|e| decorate(format!("failed to initialize API server: {e}"), "failed to start API server"))?;
        api.start().map_err(|e| decorate(e, "failed to start API server"))?;
        srv.setup_handler(&format!("{}/*", c.api.path), server::api_handler(api.clone(), c.api.max_body_size));
        if !shared {
            held.extra.push(srv.clone());
        }
        self.log_startup_warnings(Stage::Api);
        srv.start_and_announce("API server")
            .map_err(|e| CliError(format!("API HTTP server at {} stopped: {e}", srv.address())))?;

        let (ctx, runtime, a, s) = (self.shutdown_ctx.clone(), self.runtime.clone(), api.clone(), srv.clone());
        // The API keeps answering the requests its server still takes while
        // the server stops.
        self.listener_shutdownables.push(Arc::new(ShutdownFn(move || {
            let stopped = shut_down_server(&runtime, &ctx, |time_left| s.shutdown_graceful(time_left));
            let _ = a.shutdown();
            stopped
        })));

        if !api.authenticator().is_enabled() {
            log_info("API server is running without authentication");
        }
        Ok(())
    }

    /// The debug console (D-248), on a listener of its own or the main server.
    fn start_debug_console(
        &mut self,
        node: &Arc<Node>,
        main: &Arc<HttpServer>,
        held: &mut HeldServers,
    ) -> Result<(), CliError> {
        let Some(tape) = node.debug_tape().cloned() else { return Ok(()) };
        let c = &self.config;
        let d = &c.debug_console;
        let failed = |e: String| decorate(e, "failed to start the debug console");
        let srv = if d.port == 0 {
            main.clone()
        } else {
            let srv = ServerDefaults::from(&c.server).new_server(&d.host, &d.port.to_string());
            srv.map_err(|e| failed(e.0))?
        };
        let facts = debug_console::Facts {
            protocols: [
                (!c.ws.paths.is_empty(), "action_cable"),
                (c.sse.enabled, "sse"),
                (c.poll.enabled, "poll"),
                (c.graphql.enabled, "graphql"),
                (c.pusher.enabled(), "pusher"),
                (c.ds.enabled, "ds"),
            ]
            .into_iter()
            .filter_map(|(on, name)| on.then_some(name))
            .collect(),
            broker: c.broker.adapter.clone(),
            pubsub: c.pubsub_adapter.clone(),
            broadcast_adapters: c.broadcast_adapters.clone(),
            pusher: c.pusher.enabled(),
            webhooks: c.pusher.enabled() && !c.pusher.webhook_url.is_empty(),
        };
        let port = if d.port == 0 { u16::try_from(c.server.port).unwrap_or(0) } else { d.port };
        debug_console::Console::mount(
            d,
            (&srv, d.listen_host(&c.server.host), port),
            (node.clone(), tape, self.metrics.clone()),
            facts,
        )
        .map_err(failed)?;
        log_info(&format!("Serve the debug console at {}{}", srv.address(), d.path));
        if d.port != 0 {
            held.extra.push(srv.clone());
            srv.start_and_announce("Debug console")
                .map_err(|e| failed(format!("HTTP server at {} stopped: {e}", srv.address())))?;
            let step = self.server_shutdown(srv);
            self.listener_shutdownables.push(step);
        }
        Ok(())
    }

    /// The shutdown step of `srv`: it stops accepting connections, then waits
    /// for the open ones within the time left.
    fn server_shutdown(&self, srv: Arc<HttpServer>) -> Arc<dyn Shutdownable> {
        let (runtime, ctx) = (self.runtime.clone(), self.shutdown_ctx.clone());
        Arc::new(ShutdownFn(move || shut_down_server(&runtime, &ctx, |time_left| srv.shutdown_graceful(time_left))))
    }

    /// Mounts the Prometheus endpoint on the server for its port, unless a
    /// dedicated metrics server (run by `Metrics::run`) serves it. This happens
    /// before any other route, as upstream mounts it in `NewRunner`, so a route
    /// mounted later at the same path (health, WebSocket, SSE, API) replaces it.
    fn mount_metrics(&self) -> Result<Option<(Arc<HttpServer>, String)>, CliError> {
        let Some(endpoint) = shared_metrics_endpoint(&self.metrics) else {
            return Ok(None);
        };
        let srv = server::for_port(&endpoint.port.to_string()).map_err(|e| CliError(e.0))?;
        srv.setup_handler(&endpoint.path, server::metrics_handler(self.metrics.clone()));
        Ok(Some((srv, endpoint.path.clone())))
    }

    /// Starts the server of the Prometheus endpoint mounted by
    /// [`Runner::mount_metrics`], if any, and the metrics task.
    /// A server for another port than the `main` one is shut down after the
    /// other steps (as upstream's metrics shut theirs down).
    fn start_metrics(
        &mut self,
        mounted: Option<(Arc<HttpServer>, String)>,
        main: &Arc<HttpServer>,
    ) -> Result<(), CliError> {
        if let Some((srv, path)) = mounted {
            crate::metrics::log(
                Level::Info,
                &format!("Serve metrics at {}{path}", srv.address()),
                &[Attr::new("context", LogValue::String("metrics".into()))],
            );
            srv.start_and_announce("Metrics server")
                .map_err(|e| CliError(format!("metrics HTTP server at {} stopped: {e}", srv.address())))?;
            if !Arc::ptr_eq(&srv, main) {
                let step = self.server_shutdown(srv);
                self.shutdownables.push(step);
            }
        }
        let metrics = self.metrics.clone();
        let events = self.events.clone();
        self.runtime.spawn(async move {
            if let Err(e) = metrics.run().await {
                let _ = events.send(Err(CliError(e.0)));
            }
        });
        Ok(())
    }
}

/// The default controller (upstream `WithDefaultRPCController`): the RPC
/// controller, or a null one with `rpc.implementation = "none"`.
fn default_rpc_controller() -> ControllerFactory {
    Box::new(|metrics: Arc<Metrics>, c: &Config| {
        if c.rpc.implementation == "none" {
            return Ok(Arc::new(NullController) as Arc<dyn Controller>);
        }
        let controller = crate::rpc::Controller::new(metrics as Arc<dyn Instrumenter>, c.rpc.clone())
            .map_err(|e| CliError(e.to_string()))?;
        Ok(Arc::new(RpcController::new(controller, server::runtime_handle())) as Arc<dyn Controller>)
    })
}

/// What applying the presets found out that the startup warnings depend on
/// ([`apply_presets`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Preparation {
    /// The broadcast adapters were set (flag, variable or file) rather than
    /// left at the default or filled in by a preset.
    pub(crate) broadcast_adapters_set: bool,
    /// The detected Fly preset left embedded NATS off (D-139).
    pub(crate) embedded_nats_skipped: bool,
}

/// Applies the presets for `env` to `c`, as the server does before anything
/// starts, and refreshes the adapters' copies of `[redis]` and `[nats]`.
pub(crate) fn apply_presets(c: &mut Config, env: &EnvMap) -> Result<Preparation, CliError> {
    let broadcast_adapters_set = broadcast_adapters_set(c);
    let (redis, nats) = (c.redis.clone(), c.nats.clone());
    // Only detected presets depend on it (D-139): skip the lookup otherwise.
    let nats_server_found =
        c.presets(env).is_empty() || c.user_presets.is_some() || crate::enats::server_binary_found();
    let embedded_nats_skipped =
        c.load_presets_with(env, nats_server_found).map_err(|e| decorate(e, "failed to load configuration presets"))?;
    refresh_copy(&mut c.redis_broadcast.redis, &redis, &c.redis);
    refresh_copy(&mut c.legacy_redis_broadcast.redis, &redis, &c.redis);
    refresh_copy(&mut c.redis_pubsub.redis, &redis, &c.redis);
    refresh_copy(&mut c.nats_broadcast.nats, &nats, &c.nats);
    refresh_copy(&mut c.nats_pubsub.nats, &nats, &c.nats);
    Ok(Preparation { broadcast_adapters_set, embedded_nats_skipped })
}

/// When the server logs a record of [`startup_warnings`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Once the presets are applied.
    Presets,
    /// When the server starts, before its components.
    Start,
    /// When the API is mounted.
    Api,
    /// Never: the component that has the record logs it when it starts
    /// (the RPC controller, the WebSocket handler, the HTTP broadcast
    /// endpoint), embedded or not. Listed for `cabby doctor`.
    Component,
}

/// A startup warning, or a record logged with them at another level.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StartupWarning {
    pub(crate) stage: Stage,
    pub(crate) level: Level,
    pub(crate) message: String,
    pub(crate) attrs: Vec<Attr>,
}

/// Every startup warning of `c` (with `prepared` from [`apply_presets`]), in
/// the order the server logs them, with the records logged among them at
/// other levels. The server logs each at its [`Stage`]; `cabby doctor`
/// prints the warnings.
pub(crate) fn startup_warnings(c: &Config, prepared: &Preparation) -> Vec<StartupWarning> {
    let attr = |key, value: &str| Attr::new(key, LogValue::String(value.into()));
    let context = || vec![attr("context", "config")];
    let record = |stage, level, message: String, attrs| StartupWarning { stage, level, message, attrs };
    let warn = |message: String| record(Stage::Start, Level::Warn, message, context());
    let mut out = Vec::new();
    if prepared.embedded_nats_skipped {
        out.push(record(Stage::Presets, Level::Warn, EMBEDDED_NATS_SKIPPED.to_owned(), context()));
    }
    if c.config_file_path.is_some() && !c.unknown_config_keys.is_empty() {
        let message = format!("Unknown keys in configuration file (ignored): {}", c.unknown_config_keys.join(", "));
        out.push(record(Stage::Start, Level::Warn, message, Vec::new()));
    }
    out.extend(c.startup_notes.iter().map(|note| {
        let (level, message, attrs) = note_record(note);
        record(Stage::Start, level, message, attrs)
    }));
    out.extend(allowed_origins_warnings(c).into_iter().map(warn));
    out.extend(redis_broadcast_warning(c).map(warn));
    if let Some(warning) = live_only_broadcast_warning(c) {
        out.push(record(Stage::Start, live_only_level(prepared.broadcast_adapters_set), warning, context()));
    }
    out.extend(redis_channel_prefix_warning(c).map(|w| warn(w.to_owned())));
    out.extend(stream_stall_timeout_warnings(c).into_iter().map(warn));
    out.extend(c.streams.shared_key_warning().map(warn));
    if c.graphql.enabled && c.rpc.implementation == "none" && !c.jwt.enabled() && !c.skip_auth {
        out.push(warn("GraphQL connections without RPC need JWT authentication or --noauth".into()));
    }
    if c.graphql.enabled && c.rpc.implementation == "none" && c.skip_auth && c.streams.secret.is_empty() {
        out.push(warn("GraphQL connections allow anonymous clients and no stream signing secret is configured".into()));
    }
    if let Some(message) = c.pusher.public_channel_warning(c.rpc.implementation != "none", &c.streams) {
        out.push(warn(message.to_owned()));
    }
    if c.streams.public && !c.streams.pubsub_channel.is_empty() && !c.streams.no_whisper {
        out.push(warn("Public streams allow clients to whisper to all subscriptions that take whispers on the stream. Set --no_streams_whisper to turn this off".to_owned()));
    }
    out.extend(crate::node::Limits::warnings(&c.app).into_iter().map(warn));
    out.extend(c.debug_console.exposure_warning(&c.server.host, c.server.ssl.available()).map(warn));
    if let Some((warning, config_context)) = access_warning(c) {
        out.push(record(Stage::Start, Level::Warn, warning, if config_context { context() } else { Vec::new() }));
    }
    out.extend(redis_tls_warnings(c).into_iter().map(|w| record(Stage::Start, Level::Warn, w, Vec::new())));
    if let Some((level, note)) = redis_sentinel_tls_note(c) {
        out.push(record(Stage::Start, level, note.to_owned(), Vec::new()));
    }
    if c.rpc.implementation != "none" && c.rpc.concurrency <= 0 {
        // Without `context`, as upstream logs it.
        out.push(record(Stage::Component, Level::Warn, crate::rpc::CONCURRENCY_REVERTED.to_owned(), Vec::new()));
    }
    if c.embedded_nats.enabled {
        for warning in c.embedded_nats.anonymous_warnings() {
            out.push(record(Stage::Component, Level::Warn, warning.to_owned(), vec![attr("context", "enats")]));
        }
    }
    if c.ws.enable_compression {
        let attrs = vec![attr("context", "ws")];
        out.push(record(Stage::Component, Level::Warn, crate::ws::COMPRESSION_NOT_SUPPORTED.to_owned(), attrs));
    }
    if c.broadcasts("http") {
        let (level, message) = c.http_broadcast.startup_record(&http_broadcast_url(c));
        let attrs = vec![attr("context", "broadcast"), attr("provider", "http")];
        out.push(record(Stage::Component, level, message, attrs));
    }
    if api_enabled(c) {
        let (level, message) = api_record(c);
        out.push(record(Stage::Api, level, message, vec![attr("context", "api")]));
    }
    out
}

/// One configuration for each startup warning, and a part of its text.
#[cfg(test)]
pub(super) fn startup_warning_cases() -> Vec<(Config, Preparation, &'static str)> {
    let cli = |args: &[&str]| {
        let args = [&["cabby"], args].concat();
        super::options::new_config_from_cli(&args, &EnvMap::new(), Vec::new()).expect("valid flags").0
    };
    let with = |set: fn(&mut Config)| {
        let mut c = Config::new();
        set(&mut c);
        c
    };
    let none = Preparation::default();
    let chosen = Preparation { broadcast_adapters_set: true, ..none };
    let skipped = Preparation { embedded_nats_skipped: true, ..none };
    vec![
        (Config::new(), skipped, "no nats-server executable was found"),
        (
            with(|c| {
                c.config_file_path = Some("cabby.toml".into());
                c.unknown_config_keys = vec!["server.bogus".into()];
            }),
            none,
            "Unknown keys in configuration file (ignored): server.bogus",
        ),
        (
            with(|c| {
                let (cabby, anycable) = ("CABBY_SECRET".into(), "ANYCABLE_SECRET".into());
                c.startup_notes = vec![StartupNote::EnvConflict { cabby, anycable }];
            }),
            none,
            "both CABBY_SECRET and ANYCABLE_SECRET are set; using CABBY_SECRET",
        ),
        (with(|c| c.startup_notes = vec![StartupNote::NoneSecret]), none, "the application secret is \"none\""),
        (
            with(|c| c.startup_notes = vec![StartupNote::NoneSecretBase { section: "rpc" }]),
            none,
            "SecretBase is \"none\" in the [rpc] section",
        ),
        (
            cli(&["--allowed_origins=FTP://files.example.com"]),
            none,
            "allowed_origins entry \"FTP://files.example.com\"",
        ),
        (
            cli(&["--redis_url=redis://redis:6379", "--broadcast_adapter=http"]),
            none,
            "Redis is configured but broadcasts are HTTP only",
        ),
        (cli(&["--broker=memory", "--broadcast_adapter=http,redis"]), chosen, "are delivered live and not stored"),
        (cli(&["--broker=redis", "--pubsub=redis", "--redis_broker_key_prefix=app1"]), none, "key prefix separates"),
        (cli(&["--stream_stall_timeout=-1"]), none, "stream_stall_timeout is -1"),
        (cli(&["--secret=s3cr3t", "--turbo_streams"]), none, "Turbo Streams"),
        (cli(&["--public_streams"]), none, "Public streams allow clients to whisper"),
        (
            cli(&["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s"]),
            none,
            "--pusher_public_channel_prefix",
        ),
        (cli(&["--max_subscriptions_per_session=-1"]), none, "max_subscriptions_per_session is -1"),
        (cli(&["--public"]), none, "Server is running in the public mode"),
        (Config::new(), none, "allowed_origins allows every origin"),
        (cli(&["--redis_url=rediss://redis:6379", "--redis_tls_verify=false"]), none, "certificate is not verified"),
        (
            cli(&["--redis_url=rediss://redis:6379?skip_verify=true"]),
            none,
            "certificate is not verified; remove skip_verify from the Redis URL",
        ),
        (cli(&["--rpc_concurrency=0"]), none, "RPC concurrency must be positive"),
        (cli(&["--embed_nats", "--enats_addr=nats://0.0.0.0:4242"]), none, "takes clients without credentials"),
        (
            cli(&["--embed_nats", "--enats_cluster=nats://0.0.0.0:5222"]),
            none,
            "cluster accepts connections without credentials",
        ),
        (
            cli(&["--embed_nats", "--enats_gateway=nats://0.0.0.0:7222"]),
            none,
            "gateway accepts connections without credentials",
        ),
        (cli(&["--enable_ws_compression"]), none, "WebSocket compression is not supported"),
        (cli(&["--broadcast_adapter=http"]), none, "Accept broadcast requests at http://127.0.0.1:8090/_broadcast (no"),
        (
            cli(&["--debug_console", "--debug_console_secret=s", "--debug_console_host=0.0.0.0"]),
            none,
            "The debug console listens on 0.0.0.0 without TLS",
        ),
        (
            cli(&["--debug_console", "--debug_console_secret=s", "--debug_console_port=0", "--host=192.0.2.1"]),
            none,
            "The debug console listens on 192.0.2.1 without TLS",
        ),
        (cli(&["--api_port=8091"]), none, "Handle API requests at http://127.0.0.1:8091/api (no authorization)"),
    ]
}

/// The warnings about Redis TLS settings at startup: connections that use TLS
/// without verification (`--redis_tls_verify=false`, D-138), or that do not
/// use TLS although a URL asks for it (D-081).
///
/// An adapter's own Redis section (`[redis_pubsub.Redis]`,
/// `[redis_stream_broadcast.redis]`, `[redis_pubsub_broadcast.redis]` in a
/// configuration file) is not `[redis]`: TLS without verification there is
/// reported on its own, naming the section, when the adapter is in use.
fn redis_tls_warnings(c: &Config) -> Vec<String> {
    let mut warnings: Vec<String> = redis_tls_warning(c).into_iter().collect();
    let adapters = [
        (c.pubsub_adapter == "redis", &c.redis_pubsub.redis, "Redis pub/sub", "redis_pubsub.Redis"),
        (c.broadcasts("redisx"), &c.redis_broadcast.redis, "the redisx broadcaster", "redis_stream_broadcast.redis"),
        (
            c.broadcasts("redis"),
            &c.legacy_redis_broadcast.redis,
            "the redis broadcaster",
            "redis_pubsub_broadcast.redis",
        ),
    ];
    // A copy of `[redis]` (the adapter has no section of its own) is reported above.
    let own = |r: &&crate::redis::RedisConfig| {
        (&r.url, &r.sentinels, r.tls_verify, r.sentinel_tls)
            != (&c.redis.url, &c.redis.sentinels, c.redis.tls_verify, c.redis.sentinel_tls)
    };
    for (used, redis, what, section) in adapters {
        if let Some(r) = redis.as_ref().filter(own).filter(|r| used && r.tls_verification_skipped()) {
            let key = if r.tls_from_redis_url() { "url" } else { "sentinels" };
            let fix = verification_fix(r, "set tls_verify = true", key);
            warnings.push(format!(
                "Redis server TLS certificate is not verified for {what}; {fix} in [{section}] to enable verification"
            ));
        }
    }
    warnings
}

/// How to turn verification on again for `r`, which skips it: `enable` turns
/// its `tls_verify` on, and `url` names the deciding URL, whose `skip_verify`
/// turns verification off whatever `tls_verify` says (D-223).
fn verification_fix(r: &crate::redis::RedisConfig, enable: &str, url: &str) -> String {
    let mut verifying = r.clone();
    verifying.tls_verify = true;
    match (r.tls_verify, verifying.tls_verification_skipped()) {
        (true, _) => format!("remove skip_verify from {url}"),
        (false, true) => format!("{enable} and remove skip_verify from {url}"),
        (false, false) => enable.to_owned(),
    }
}

/// The warning for `[redis]` (D-081).
fn redis_tls_warning(c: &Config) -> Option<String> {
    let r = &c.redis;
    if r.tls_verification_skipped() {
        let url = if r.tls_from_redis_url() { "the Redis URL" } else { "the first of --redis_sentinels" };
        let fix = verification_fix(r, "set --redis_tls_verify=true", url);
        Some(format!("Redis server TLS certificate is not verified; {fix} to enable verification"))
    } else if !r.tls_request_unused() {
        None
    } else if r.is_sentinel() {
        Some(
            "Redis connections do not use TLS; use rediss:// in the first of --redis_sentinels to enable it".to_owned(),
        )
    } else {
        Some("Redis connections do not use TLS; use rediss:// in the first URL of --redis_url to enable it".to_owned())
    }
}

/// An info record when the master is reached over TLS and the Sentinel
/// nodes are not, because `--redis_sentinel_tls`
/// is off (D-115). Cabby 0.4.2 and earlier used TLS for both; AnyCable, for the
/// master only. That is a valid configuration, so the record is not a warning.
fn redis_sentinel_tls_note(c: &Config) -> Option<(Level, &'static str)> {
    if !c.redis.sentinel_tls_off_for_tls_master() {
        return None;
    }
    let note = if c.redis.tls_from_redis_url() {
        "Redis Sentinel connections do not use TLS; rediss:// in --redis_url applies to the master only (set --redis_sentinel_tls=true to use TLS with the Sentinel nodes)"
    } else {
        "Redis Sentinel connections do not use TLS; rediss:// in --redis_sentinels applies to the master only (set --redis_sentinel_tls=true to use TLS with the Sentinel nodes)"
    };
    Some((Level::Info, note))
}

/// A warning when a Redis URL is configured (after presets) but no broadcast
/// adapter reads from Redis: the release image defaults to HTTP-only
/// broadcasts, so an AnyCable set-up that broadcasts through Redis would
/// silently receive nothing. With the Redis broker (D-069), Redis is used
/// whatever the URL, and the warning says that the broker does not read
/// broadcasts.
fn redis_broadcast_warning(c: &Config) -> Option<String> {
    let redis_broker = c.broker.adapter == "redis";
    let redis_configured = redis_broker || c.redis.url != Config::new().redis.url;
    let redis_broadcasts = c.broadcasts("redis") || c.broadcasts("redisx");
    if !redis_configured || redis_broadcasts {
        return None;
    }
    let adapters = if c.broadcast_adapters == ["http"] { "HTTP".to_owned() } else { c.broadcast_adapters.join(",") };
    if redis_broker {
        return Some(format!(
            "broadcasts are {adapters} only; the Redis broker does not read broadcasts from Redis (set CABBY_BROADCAST_ADAPTER to add redisx)"
        ));
    }
    Some(format!(
        "Redis is configured but broadcasts are {adapters} only; set CABBY_BROADCAST_ADAPTER to add redis or redisx"
    ))
}

/// A warning when a broker that keeps history runs with broadcast adapters
/// whose messages skip it (D-069): the legacy `redis` (PUBLISH) and `nats`
/// adapters deliver to the node directly, as upstream does, so their
/// messages are delivered live but not stored in history.
fn live_only_broadcast_warning(c: &Config) -> Option<String> {
    if !matches!(c.broker.adapter.as_str(), "memory" | "sqlite" | "nats" | "redis" | "postgres") {
        return None;
    }
    let live: Vec<&str> = ["redis", "nats"].into_iter().filter(|a| c.broadcasts(a)).collect();
    let adapters = match live.as_slice() {
        [] => return None,
        [one] => format!("the {one} adapter"),
        many => format!("the {} adapters", many.join(" and ")),
    };
    Some(format!(
        "broadcasts through {adapters} are delivered live and not stored in history; use http or redisx to keep history"
    ))
}

/// A warning when the Redis broker has a key prefix of its own and Redis
/// pub/sub no channel prefix: the key prefix separates the application's
/// keys, while its pub/sub channels are the stream names and the internal
/// channel, shared by every client of the Redis server.
fn redis_channel_prefix_warning(c: &Config) -> Option<&'static str> {
    let shared_channels = c.broker.adapter == "redis"
        && c.pubsub_adapter == "redis"
        && c.redis_broker.key_prefix != crate::broker::redis::DEFAULT_KEY_PREFIX
        && c.redis_pubsub.channel_prefix.is_empty();
    shared_channels.then_some(
        "the Redis broker's key prefix separates this application's keys, not its Redis pub/sub channels; to share one Redis with another application, set --redis_pubsub_channel_prefix on every server of this application",
    )
}

/// D-202: the warnings for `stream_stall_timeout` at start-up: a negative
/// value (no limit), a value under the write timeout, and no value while the
/// sessions have no pending limit (`ws_max_pending_size` 0) and SSE or
/// Durable Streams are on, when live streams keep the stall limit of a
/// finished response.
fn stream_stall_timeout_warnings(c: &Config) -> Vec<String> {
    let seconds = c.server.stream_stall_timeout;
    let write_timeout = server::WRITE_TIMEOUT.as_secs();
    let mut warnings = Vec::new();
    if seconds < 0 {
        warnings.push(format!("stream_stall_timeout is {seconds}: a negative value is no limit"));
    } else if seconds > 0 && seconds.unsigned_abs() < write_timeout {
        warnings.push(format!(
            "stream_stall_timeout is {seconds}s: SSE and Durable Streams clients that take no bytes for {seconds}s, as clients that read slowly do between reads, are closed as slow clients; use {write_timeout} seconds or more"
        ));
    }
    if seconds <= 0 && c.ws.max_pending_size == 0 && (c.sse.enabled || c.ds.enabled) {
        let limit = write_timeout * u64::from(server::STALL_WRITE_TIMEOUTS);
        warnings.push(format!(
            "ws_max_pending_size is 0 and stream_stall_timeout is no limit: SSE and Durable Streams clients that take no bytes for {limit}s while data waits for them are closed as slow clients, so that what waits stays bounded"
        ));
    }
    warnings
}

/// Whether the broadcast adapters differ from the default list (checked
/// before presets apply).
fn broadcast_adapters_set(c: &Config) -> bool {
    c.broadcast_adapters != Config::new().broadcast_adapters
}

/// The level of the live-only warning: a warning for adapters the user
/// chose, debug for the default list or a preset's.
fn live_only_level(adapters_set: bool) -> Level {
    if adapters_set { Level::Warn } else { Level::Debug }
}

/// D-086: the warning for the application secret given as `none`.
const NONE_SECRET_WARNING: &str = "the application secret is \"none\": treated as not set, and no other secret is \
derived from it. Remove the setting to silence this warning";

/// D-128: one warning for each entry of `allowed_origins` (and of the API's
/// `cors_hosts`) that can never match, logged at startup.
fn allowed_origins_warnings(c: &Config) -> Vec<String> {
    [("allowed_origins", &c.server.allowed_origins), ("api.cors_hosts", &c.api.cors_hosts)]
        .into_iter()
        .flat_map(|(setting, value)| {
            server::AllowedOrigins::parse(value).1.into_iter().map(move |invalid| {
                format!(
                    "{setting} entry {:?} never matches and is ignored: {}. Fix or remove the entry to silence this \
warning",
                    invalid.entry, invalid.problem
                )
            })
        })
        .collect()
}

/// What the API's startup record says when it requires no authorization.
const OPEN_API: &str = "anyone who can reach it can broadcast to any stream, disconnect clients and read \
presence; set --api_secret or --secret to require authorization";

/// The startup record of the API: where it is mounted (as
/// `Runner::start_api_server` mounts it), whether it requires authorization
/// (its own secret, or one derived from `--secret`) and whether CORS is on.
fn api_record(c: &Config) -> (Level, String) {
    let host = api_host(c);
    let port = if c.api.port == 0 { c.server.port.to_string() } else { c.api.port.to_string() };
    let url = format!("{}{}", server::address(c.server.ssl.available(), host, &port), c.api.path);
    let authorized = c.api.is_secured() || !c.secret.is_empty();
    server::endpoint_record(&format!("Handle API requests at {url}"), authorized, c.api.add_cors_headers, OPEN_API)
}

/// Where the HTTP broadcast endpoint is mounted ([`http_broadcast_listener`]).
fn http_broadcast_url(c: &Config) -> String {
    let b = &c.http_broadcast;
    let host = match http_broadcast_listener(c, shared_metrics_port(c)) {
        BroadcastListener::Shared(_) => c.server.host.clone(),
        BroadcastListener::Own(host) => host,
    };
    format!("{}{}", server::address(c.server.ssl.available(), &host, &b.port.to_string()), b.path)
}

/// Upstream's public mode warning.
const PUBLIC_MODE_WARNING: &str = "Server is running in the public mode";

/// The warning when the WebSocket endpoint accepts every origin: a browser
/// sends the user's cookies with a WebSocket upgrade whatever page opens it,
/// and only `allowed_origins` turns other sites' pages away. The HTTP
/// endpoints that take their CORS hosts from it answer such pages too, for
/// requests without cookies (D-186); the warning names those this
/// configuration serves.
fn every_origin_warning(c: &Config) -> String {
    let reads = match cors_endpoints(c).as_slice() {
        [] => String::new(),
        [one] => format!(", and read {one} responses, without them"),
        [names @ .., last] => format!(", and read {} and {last} responses, without them", names.join(", ")),
    };
    let open = if c.poll.enabled {
        "open WebSocket connections and send HTTP long polling requests"
    } else {
        "open WebSocket connections"
    };
    format!(
        "allowed_origins allows every origin: pages on any site can {open} in a user's browser, \
with the user's cookies{reads}. Set allowed_origins (--allowed_origins, CABBY_ALLOWED_ORIGINS) to your \
application's origins to silence this warning"
    )
}

/// The HTTP endpoints served with CORS headers for the origins of
/// `allowed_origins`: SSE, polling and Durable Streams when enabled, the HTTP
/// broadcast endpoint and the Pusher REST API with `--http_broadcast_cors`.
/// The API takes its CORS hosts from its own setting.
fn cors_endpoints(c: &Config) -> Vec<&'static str> {
    [
        (c.sse.enabled, "SSE"),
        (c.poll.enabled, "HTTP long polling"),
        (c.ds.enabled, "Durable Streams"),
        (c.http_broadcast.add_cors_headers && c.broadcasts("http"), "HTTP broadcast"),
        (c.pusher.add_cors_headers && c.pusher.enabled(), "Pusher REST API"),
    ]
    .into_iter()
    .filter_map(|(served, name)| served.then_some(name))
    .collect()
}

/// [`PUBLIC_MODE_WARNING`] when every origin is allowed too.
const PUBLIC_MODE_EVERY_ORIGIN_WARNING: &str = "Server is running in the public mode; allowed_origins allows every \
origin, so pages on any site can open WebSocket connections too (set allowed_origins to limit them)";

/// The Prometheus endpoint when it is served by the server for its port, not
/// by a dedicated metrics server (`--metrics_host`).
fn shared_metrics_endpoint(metrics: &Metrics) -> Option<&crate::metrics::HttpEndpoint> {
    metrics.http_endpoint().filter(|e| e.dedicated_host.is_none())
}

fn metrics_endpoint(c: &Config) -> Option<crate::metrics::HttpEndpoint> {
    crate::metrics::HttpEndpoint::for_config(&crate::metrics::Config::from(&c.metrics), &c.server.host)
}

/// The port of the Prometheus endpoint `c` serves on the server for its
/// port ([`shared_metrics_endpoint`] of the metrics made from `c`).
fn shared_metrics_port(c: &Config) -> Option<i64> {
    metrics_endpoint(c).filter(|e| e.dedicated_host.is_none()).map(|e| e.port)
}

/// Whether the API server runs (upstream `startAPIServer`).
fn api_enabled(c: &Config) -> bool {
    c.public_mode || c.api.port != 0 || !c.api.secret.is_empty() || !c.secret.is_empty()
}

/// Resolve the listener after presets, for both startup and doctor.
fn api_host(c: &Config) -> &str {
    if !c.api.host.is_empty() {
        &c.api.host
    } else if c.api.port != 0 && i64::from(c.api.port) != c.server.port && !c.api.is_secured() && c.secret.is_empty() {
        crate::broadcast::LOOPBACK_HOST
    } else {
        &c.server.host
    }
}

/// Whether the API uses the port server on the main host.
fn api_on_main_server(c: &Config) -> bool {
    api_host(c) == c.server.host
}

/// Reuse the broadcaster's listener only if both endpoints chose the same
/// address independently. Never put a loopback API on a wildcard listener.
fn api_shares_broadcast(c: &Config) -> bool {
    !api_on_main_server(c)
        && c.broadcasts("http")
        && c.api.port != 0
        && i64::from(c.api.port) == c.http_broadcast.port
        && matches!(http_broadcast_listener(c, shared_metrics_port(c)), BroadcastListener::Own(host) if host == api_host(c))
}

/// Refuse at startup when an API listener on its own host (such as the
/// loopback default without a secret) would collide on the same port with
/// another endpoint bound to a different host.
fn check_api_port_conflict(c: &Config) -> Result<(), CliError> {
    if !api_enabled(c) || api_on_main_server(c) || c.api.port == 0 {
        return Ok(());
    }
    let port = i64::from(c.api.port);
    let host = api_host(c);
    fn display(h: &str) -> &str {
        if h.is_empty() { "all interfaces" } else { h }
    }
    let metrics_port = shared_metrics_port(c);
    if let Some((_, _, endpoint)) = port_servers(c, metrics_port).into_iter().find(|&(on, p, _)| on && p == port) {
        return Err(CliError(format!(
            "API server on {host}:{port} cannot share port {port} with {endpoint} on {}:{port}: \
             set --api_secret, --api_host, or use a different port",
            display(&c.server.host)
        )));
    }
    if let Some(ep) = metrics_endpoint(c)
        && ep.port == port
        && let Some(mhost) = ep.dedicated_host.as_deref()
        && mhost != host
    {
        return Err(CliError(format!(
            "API server on {host}:{port} cannot share port {port} with the metrics endpoint on {}:{port}: \
             set --api_secret, --api_host, or use a different port",
            display(mhost)
        )));
    }
    if c.broadcasts("http")
        && c.http_broadcast.port == port
        && let BroadcastListener::Own(bhost) = http_broadcast_listener(c, metrics_port)
        && bhost != host
    {
        return Err(CliError(format!(
            "API server on {host}:{port} cannot share port {port} with the HTTP broadcast endpoint on {}:{port}: \
             set --http_broadcast_host={host} or use a different --http_broadcast_port",
            display(&bhost)
        )));
    }
    Ok(())
}

/// Where the HTTP broadcast endpoint listens (D-211).
#[derive(Debug, PartialEq, Eq)]
enum BroadcastListener {
    /// On the named endpoint's server, bound to --host.
    Shared(&'static str),
    /// On a server of its own, on this host.
    Own(String),
}

/// Servers held from accepting ([`HttpServer::hold`]) while the runner
/// mounts the routes. Released, they accept; dropped unreleased (the start
/// failed), they shut down first, so that no connection waiting in a backlog
/// reaches a server set up halfway.
#[derive(Default)]
struct HeldServers {
    servers: Vec<(Arc<HttpServer>, server::AcceptHold)>,
    // The broadcast listener may start on its own port, including when embedded.
    broadcast: Option<Arc<HttpServer>>,
    // Standalone listeners started outside `port_servers` (e.g. dedicated `--api_host`).
    extra: Vec<Arc<HttpServer>>,
    node: Option<Arc<Node>>,
}

impl HeldServers {
    fn new(servers: impl IntoIterator<Item = Arc<HttpServer>>) -> Self {
        let servers = servers
            .into_iter()
            .map(|server| {
                let hold = server.hold();
                (server, hold)
            })
            .collect();
        Self { servers, broadcast: None, extra: Vec::new(), node: None }
    }

    /// Lets the servers accept and leaves shutdown to the runner.
    fn release(mut self) {
        self.servers.clear();
        self.broadcast = None;
        self.extra.clear();
        self.node = None;
    }
}

impl Drop for HeldServers {
    fn drop(&mut self) {
        // A failed start can leave routes even on a server that never bound.
        for server in self.servers.iter().map(|(server, _)| server).chain(&self.broadcast).chain(&self.extra) {
            server.shutdown();
            server.release_handlers();
        }
        if let Some(node) = &self.node {
            let _ = node.shutdown(&Context::default());
        }
    }
}

/// The endpoints on the server for their port, which other endpoints on that
/// port share, the main server first: whether each is configured, its port,
/// and its name.
/// `metrics_port`: as for [`http_broadcast_listener`].
fn port_servers(c: &Config, metrics_port: Option<i64>) -> [(bool, i64, &'static str); 4] {
    [
        (true, c.server.port, "the main server"),
        (api_enabled(c) && api_on_main_server(c), i64::from(c.api.port), "the API"),
        (c.pusher.enabled(), c.pusher.api_port, "the Pusher API"),
        (metrics_port.is_some(), metrics_port.unwrap_or(0), "the metrics endpoint"),
    ]
}

/// Where the HTTP broadcast endpoint listens (D-211). On a port another
/// endpoint is configured on (the main server, the API, the Pusher API, the
/// metrics endpoint, each on the server for its port rather than on a host
/// of its own) it shares that endpoint's server; elsewhere it listens on
/// [`HttpConfig::listen_host`](crate::broadcast::HttpConfig::listen_host).
/// `metrics_port`: the port of a metrics endpoint on the server for its port.
fn http_broadcast_listener(c: &Config, metrics_port: Option<i64>) -> BroadcastListener {
    let b = &c.http_broadcast;
    match port_servers(c, metrics_port).into_iter().find(|&(on, port, _)| on && port == b.port) {
        Some((_, _, endpoint)) => BroadcastListener::Shared(endpoint),
        None => BroadcastListener::Own(b.listen_host(&c.server.host).to_owned()),
    }
}

/// The port registry keeps the first listener's host. Check it before
/// mounting the broadcast route, even when the node is embedded.
fn check_http_broadcast_port_conflict(c: &Config) -> Result<(), CliError> {
    if !c.broadcasts("http") {
        return Ok(());
    }
    let b = &c.http_broadcast;
    let port = b.port;
    let host = b.listen_host(&c.server.host);
    let bhost = if host.is_empty() { "all interfaces" } else { host };
    let metrics = metrics_endpoint(c);
    if let Some(ep) = &metrics
        && ep.port == port
        && let Some(mhost) = &ep.dedicated_host
    {
        return Err(CliError(format!(
            "HTTP broadcast endpoint on {bhost}:{port} cannot share port {port} with the dedicated metrics endpoint \
             on {mhost}:{port}: use a different --http_broadcast_port or --metrics_port"
        )));
    }
    let metrics_port = metrics.filter(|ep| ep.dedicated_host.is_none()).map(|ep| ep.port);
    let BroadcastListener::Shared(endpoint) = http_broadcast_listener(c, metrics_port) else {
        return Ok(());
    };
    let shared = &c.server.host;
    let default_loopback = b.host.is_empty() && !b.is_secured();
    if host == shared || (default_loopback && crate::enats::is_loopback_host(shared)) {
        return Ok(());
    }
    let address = if shared.is_empty() { "all interfaces" } else { shared };
    let secure = if default_loopback && !c.public_mode { "set --broadcast_key or --secret, " } else { "" };
    Err(CliError(format!(
        "HTTP broadcast endpoint on {host}:{port} cannot share port {port} with {endpoint} on {address}:{port}: \
         {secure}set --http_broadcast_host to match --host or use a different --http_broadcast_port"
    )))
}

/// The routes of the main server, with the name of each in messages: an exact
/// path, or `prefix/*`. Not `--poll_path`, `--graphql_path`, or the debug
/// console's path, which are checked against these and each other.
fn main_server_routes(c: &Config) -> Vec<(String, &'static str)> {
    let mut routes: Vec<_> = c.ws.paths.iter().map(|path| (path.clone(), "WebSocket")).collect();
    routes.push((c.server.health_path.clone(), "health"));
    if c.sse.enabled {
        routes.push((c.sse.path.clone(), "SSE"));
    }
    if c.ds.enabled {
        routes.push((format!("{}/*", c.ds.path), "Durable Streams"));
    }
    if c.pusher.enabled() {
        routes.push((c.pusher.websocket_path(), "Pusher WebSocket"));
        if c.pusher.api_port == 0 {
            routes.push((c.pusher.api_path(), "Pusher API"));
        }
    }
    if api_enabled(c) && api_on_main_server(c) && (c.api.port == 0 || i64::from(c.api.port) == c.server.port) {
        routes.push((format!("{}/*", c.api.path), "API"));
    }
    if let Some(ep) = metrics_endpoint(c)
        && ep.dedicated_host.is_none()
        && ep.port == c.server.port
    {
        routes.push((ep.path, "metrics"));
    }
    if c.broadcasts("http")
        && c.http_broadcast.port == c.server.port
        && matches!(http_broadcast_listener(c, shared_metrics_port(c)), BroadcastListener::Shared(_))
    {
        routes.push((c.http_broadcast.path.clone(), "HTTP broadcast"));
    }
    routes
}

/// Whether `path` is `base` or under it.
fn is_under(path: &str, base: &str) -> bool {
    path.strip_prefix(base).is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Refuse `--poll_path` when it would replace or be shadowed by another route
/// mounted on the main listener.
fn check_poll_path_conflict(c: &Config) -> Result<(), CliError> {
    if c.poll.enabled {
        check_endpoint_path(c, "--poll_path", &c.poll.path)?;
    }
    Ok(())
}

/// Exact routes must be distinct from other routes on the main listener.
fn check_endpoint_path(c: &Config, flag: &str, path: &str) -> Result<(), CliError> {
    let conflicts = |route: &str| route.strip_suffix("/*").map_or(path == route, |prefix| is_under(path, prefix));
    match main_server_routes(c).into_iter().find(|(route, _)| conflicts(route)) {
        Some((route, name)) => {
            Err(CliError(format!("{flag} ({path}) conflicts with the {name} path ({route}): choose a distinct {flag}")))
        }
        None => Ok(()),
    }
}

/// Refuse a debug console that would share a port with another endpoint, or,
/// on the main server (`--debug_console_port=0`), a path.
fn check_debug_console_conflict(c: &Config) -> Result<(), CliError> {
    let d = &c.debug_console;
    if !d.enabled {
        return Ok(());
    }
    if d.port == 0 {
        let base = &d.path;
        let mut routes = main_server_routes(c);
        if c.poll.enabled {
            routes.push((c.poll.path.clone(), "HTTP long-polling"));
        }
        if c.graphql.enabled {
            routes.push((c.graphql.path.clone(), "GraphQL"));
        }
        let conflicts = |route: &str| {
            let prefix = route.strip_suffix("/*");
            is_under(prefix.unwrap_or(route), base) || prefix.is_some_and(|prefix| is_under(base, prefix))
        };
        return match routes.into_iter().find(|(route, _)| conflicts(route)) {
            Some((route, name)) => Err(CliError(format!(
                "--debug_console_path ({base}) conflicts with the {name} path ({route}): choose a distinct \
                 --debug_console_path"
            ))),
            None => Ok(()),
        };
    }
    let port = i64::from(d.port);
    let mut used = port_servers(c, metrics_endpoint(c).map(|ep| ep.port)).to_vec();
    used.push((api_enabled(c), i64::from(c.api.port), "the API"));
    used.push((c.broadcasts("http"), c.http_broadcast.port, "the HTTP broadcast endpoint"));
    match used.into_iter().find(|&(on, p, _)| on && p == port) {
        Some((_, _, endpoint)) => Err(CliError(format!(
            "The debug console cannot share port {port} with {endpoint}: use a different --debug_console_port, or 0 \
             to use the main server"
        ))),
        None => Ok(()),
    }
}

/// The startup warning about who may connect, with whether it carries
/// `context=config`: upstream's public mode line, which also says when every
/// origin is allowed, or else [`every_origin_warning`] when every origin is.
fn access_warning(c: &Config) -> Option<(String, bool)> {
    let every_origin = (!c.ws.paths.is_empty() || c.poll.enabled || c.graphql.enabled)
        && server::AllowedOrigins::new(&c.server.allowed_origins).allows_every_site();
    match (c.public_mode, every_origin) {
        (true, true) => Some((PUBLIC_MODE_EVERY_ORIGIN_WARNING.to_owned(), false)),
        (true, false) => Some((PUBLIC_MODE_WARNING.to_owned(), false)),
        (false, true) => Some((every_origin_warning(c), true)),
        (false, false) => None,
    }
}

/// The log record of a start-up note (D-060, D-061, D-086). An environment conflict
/// names both variables and never their values, which may be secrets.
fn note_record(note: &StartupNote) -> (Level, String, Vec<Attr>) {
    let context = Attr::new("context", LogValue::String("config".into()));
    match note {
        StartupNote::IgnoredConfigFile { path, used } => (
            Level::Debug,
            "configuration file ignored".to_owned(),
            vec![
                Attr::new("path", LogValue::String(path.clone())),
                Attr::new("used", LogValue::String(used.clone())),
                context,
            ],
        ),
        StartupNote::EnvConflict { cabby, anycable } => {
            (Level::Warn, format!("both {cabby} and {anycable} are set; using {cabby}"), vec![context])
        }
        StartupNote::NoneSecret => (Level::Warn, NONE_SECRET_WARNING.to_owned(), vec![context]),
        StartupNote::NoneSecretBase { section } => (
            Level::Warn,
            format!(
                "SecretBase is \"none\" in the [{section}] section of the configuration file: treated as not set. \
Remove the key to silence this warning"
            ),
            vec![context],
        ),
    }
}

/// Upstream `initMRuby`: the mruby version suffix of the start line, e.g.
/// ` (with mruby 1.2.0 (2015-11-17))`; empty without mruby support.
fn mruby_support() -> String {
    if !crate::mrb::supported() {
        return String::new();
    }
    match crate::mrb::version() {
        Ok(v) => format!(" (with {v})"),
        Err(e) => {
            crate::metrics::log(Level::Error, &format!("mruby failed to initialize: {e}"), &[]);
            String::new()
        }
    }
}

/// Upstream `utils.OpenFileLimit`: the soft limit of open files (from
/// `/proc/self/limits`), or `unknown`.
fn open_file_limit() -> String {
    std::fs::read_to_string("/proc/self/limits")
        .ok()
        .and_then(|limits| {
            limits
                .lines()
                .find(|l| l.starts_with("Max open files"))
                .and_then(|l| l.trim_start_matches("Max open files").split_whitespace().next().map(str::to_owned))
        })
        .unwrap_or_else(|| "unknown".to_owned())
}

/// A started node without its HTTP server (upstream `cli.Embedded`).
pub struct Embedded {
    node: Arc<Node>,
    runner: Runner,
}

impl std::fmt::Debug for Embedded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Embedded").field("node", &self.node).finish_non_exhaustive()
    }
}

impl Embedded {
    /// The node.
    pub fn node(&self) -> Arc<Node> {
        self.node.clone()
    }

    /// The WebSocket endpoint, to mount on the embedding application's server
    /// (upstream `WebSocketHandler`).
    pub fn websocket_handler(&self) -> crate::ws::WebsocketHandler {
        default_websocket_handler(self.node.clone(), &self.runner.config)
    }

    /// The HTTP broadcast endpoint (upstream `HTTPBroadcastHandler`).
    pub fn http_broadcast_handler(&self) -> Result<impl server::Handler, CliError> {
        let broadcaster = crate::broadcast::HttpBroadcaster::new(
            Arc::new(NodeHandler(self.node.clone())),
            &self.runner.config.http_broadcast,
        );
        broadcaster.prepare().map_err(|e| CliError(e.0))?;
        Ok(broadcaster.http_handler())
    }

    /// Stops the node gracefully: every shutdownable in order, within `ctx`,
    /// stopping at the first error (upstream `Shutdown(ctx)`).
    pub fn shutdown(&self, ctx: &Context) -> Result<(), CliError> {
        self.runner.shutdown_ctx.set(ctx.clone());
        for shutdownable in &self.runner.shutdownables {
            shutdownable.shutdown()?;
        }
        Ok(())
    }
}

/// The adapters a [`Runner`] builds itself, whose names
/// [`check_before_start`] checks.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BuiltAdapters {
    pub(crate) pubsub: bool,
    pub(crate) broker: bool,
    pub(crate) broadcasters: bool,
}

impl BuiltAdapters {
    /// Every adapter, as `cabby` builds them.
    pub(crate) const ALL: Self = Self { pubsub: true, broker: true, broadcasters: true };
}

const SUBSCRIBER_ADAPTERS: &[&str] = &["", "none", "redis", "nats", "postgres"];
const BROKER_ADAPTERS: &[&str] = &["", "none", "memory", "nats", "redis", "postgres", "sqlite"];
const BROADCAST_ADAPTERS: &[&str] = &["http", "redis", "redisx", "nats", "postgres"];

fn unsupported(kind: &str, adapter: &str) -> CliError {
    illegal_argument(&format!("Unsupported {kind} adapter: {adapter}"))
}

/// What the server refuses before anything starts, with the errors it would
/// stop with later: settings that contradict each other and adapters it
/// cannot build. `cabby doctor` runs the same checks.
pub(crate) fn check_before_start(c: &Config, built: BuiltAdapters) -> Result<(), CliError> {
    c.rpc.check_concurrency().map_err(CliError)?;
    c.poll.validate().map_err(CliError)?;
    check_poll_path_conflict(c)?;
    if c.graphql.enabled {
        c.graphql.validate().map_err(CliError)?;
        check_endpoint_path(c, "--graphql_path", &c.graphql.path)?;
        if c.poll.enabled && c.graphql.path == c.poll.path {
            return Err(CliError("--graphql_path conflicts with --poll_path".into()));
        }
    }
    check_pusher_secret(c)?;
    crate::pusher::webhooks::validate(&c.pusher).map_err(CliError)?;
    check_api_port_conflict(c)?;
    check_http_broadcast_port_conflict(c)?;
    c.debug_console.validate().map_err(CliError)?;
    check_debug_console_conflict(c)?;
    drain::validate(c.app.shutdown_delay, c.app.shutdown_drain_window, c.app.shutdown_timeout)?;
    if c.server.ssl.available() {
        server::check_tls(&c.server.ssl).map_err(|e| decorate(e, &ws_server_failed(c)))?;
    }
    let postgres_names =
        |context| crate::postgres::Names::from_config(&c.postgres).map(drop).map_err(|e| decorate(e, context));
    if built.pubsub {
        let context = PUBSUB_FAILED;
        if !SUBSCRIBER_ADAPTERS.contains(&c.pubsub_adapter.as_str()) {
            return Err(decorate(unsupported("subscriber", &c.pubsub_adapter), context));
        }
        if c.pubsub_adapter == "postgres" {
            postgres_names(context)?;
        }
    }
    if built.broker {
        let (adapter, context) = (c.broker.adapter.as_str(), BROKER_FAILED);
        if !BROKER_ADAPTERS.contains(&adapter) {
            return Err(decorate(unsupported("broker", adapter), context));
        }
        match adapter {
            "sqlite" => super::sqlite::sqlite_options(c).map(drop).map_err(|e| decorate(e, context))?,
            "postgres" => postgres_names(context)?,
            _ => {}
        }
    }
    check_pusher_cache_channels(c, built.broker)?;
    check_disconnector(c)?;
    if built.broadcasters {
        let context = BROADCASTERS_FAILED;
        if let Some(other) = c.broadcast_adapters.iter().find(|a| !BROADCAST_ADAPTERS.contains(&a.as_str())) {
            return Err(decorate(unsupported("broadcast", other), context));
        }
        if c.broadcasts("postgres") {
            postgres_names(context)?;
        }
    }
    Ok(())
}

/// The process logger's settings, which the runner reads first when it is
/// made (before the presets).
pub(crate) fn check_log_settings(c: &Config) -> Result<(), CliError> {
    crate::metrics::log_settings(&c.log.log_format, &c.log.log_level).map(drop).map_err(|e| decorate(e, LOGGER_FAILED))
}

/// The metrics settings, which the runner reads when it is made (after the
/// presets, before [`check_before_start`]).
pub(crate) fn check_metrics_settings(c: &Config) -> Result<(), CliError> {
    new_metrics(c).map(drop)
}

const LOGGER_FAILED: &str = "failed to initialize default logger";
const DISCONNECTOR_FAILED: &str = "failed to initialize disconnector";
const PUBSUB_FAILED: &str = "couldn't configure pub/sub";
const BROKER_FAILED: &str = "failed to initialize broker";
const BROADCASTERS_FAILED: &str = "couldn't configure broadcasters";

/// The runner's metrics, with the StatsD writer when it is enabled; nothing
/// starts until the metrics run.
fn new_metrics(c: &Config) -> Result<Metrics, CliError> {
    let config = crate::metrics::Config::from(&c.metrics);
    let m = Metrics::from_config_with_server_host(&config, &c.server.host)
        .map_err(|e| decorate(e, "failed to initialize metrics writer"))?;
    if config.statsd.enabled() {
        m.register_writer(Arc::new(StatsdWriter::new(config.statsd.clone(), config.tags.clone())));
    }
    Ok(m)
}

/// The disconnect rate, unless the disconnector is disabled.
fn check_disconnector(c: &Config) -> Result<(), CliError> {
    if c.disconnector_disabled {
        return Ok(());
    }
    c.disconnect_queue.validate().map_err(|e| decorate(e, DISCONNECTOR_FAILED))
}

/// The cause's context when the WebSocket server cannot be made.
fn ws_server_failed(c: &Config) -> String {
    format!("failed to initialize WebSocket server at {}:{}", c.server.host, c.server.port)
}

/// Pusher is mounted only with a secret, its own or the `--secret` fallback (D-066).
fn check_pusher_secret(c: &Config) -> Result<(), CliError> {
    if c.pusher.enabled() && c.pusher.secret.is_empty() {
        return Err(illegal_argument("Pusher requires a secret (--pusher_secret or --secret)"));
    }
    Ok(())
}

/// Pusher cache channels are served from the broker's history (D-252). One
/// the runner does not build (`built_broker`) has none for the node, which
/// only publishes through it ([`NodeBroker`]).
fn check_pusher_cache_channels(c: &Config, built_broker: bool) -> Result<(), CliError> {
    if !c.pusher.enabled() || !c.pusher.cache_channels {
        return Ok(());
    }
    let missing = if !built_broker {
        "a broker that keeps history: a custom broker (RunnerOption::Broker) has none"
    } else if matches!(c.broker.adapter.as_str(), "" | "none") {
        "a broker that keeps history (--broker=memory, sqlite, redis, postgres or nats)"
    } else if c.broker.history_limit == 0 {
        "--history_limit of at least 1"
    } else if c.broker.history_ttl <= 0 {
        "--history_ttl of at least 1 second"
    } else {
        return Ok(());
    };
    Err(CliError(format!("--pusher_cache_channels requires {missing}")))
}

/// A subscriber that refuses streams, given to the node too.
fn refusing<S: core_pubsub::Subscriber + 'static>(node: &Node, subscriber: S) -> Arc<dyn core_pubsub::Subscriber> {
    let subscriber: Arc<dyn core_pubsub::Subscriber> = Arc::new(subscriber);
    node.set_subscriber(subscriber.clone());
    subscriber
}

#[cfg(test)]
mod tests {
    use std::io::{Read as _, Write as _};
    use std::sync::Mutex;
    use std::time::Instant;

    use cabby_core::common::{CommandResult, ConnectResult, ControllerError, Outcome, SessionEnv, Status};

    use super::*;
    use crate::node::test_support::{TestDatabase, assert_node_dropped, prepare_shutdown};
    use crate::server::tests::support;

    fn cli_config(args: &[&str]) -> Config {
        let (c, _) = super::super::options::new_config_from_cli(args, &EnvMap::new(), Vec::new()).expect("valid flags");
        c
    }

    /// Pins D-252: the node only publishes through a custom broker, which has
    /// no last event for cache channels: the runner refuses the setting before
    /// it makes the broker, whatever `--broker` says.
    #[test]
    fn deviation_d252_a_custom_broker_has_no_cache_channels() {
        let start = |args: &[&str]| {
            let c = cli_config(
                &[&["cabby", "--ignore-config-path", "--port=0", "--rpc_impl=none", "--broker=memory"], args].concat(),
            );
            let options = vec![
                RunnerOption::Name("Cabby".into()),
                RunnerOption::Logger(LogSink::Default),
                RunnerOption::DefaultRpcController,
                RunnerOption::DefaultSubscriber,
                RunnerOption::Broker(Box::new(|_, _| Err(CliError("the broker is made".into())))),
            ];
            Runner::new(c, options).expect("a runner").start_serving().unwrap_err().0
        };
        let pusher = ["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s"];
        let refused = start(&[&pusher[..], &["--pusher_cache_channels"]].concat());
        assert!(refused.starts_with("--pusher_cache_channels requires a broker that keeps history"), "{refused}");
        assert!(refused.contains("RunnerOption::Broker"), "{refused}");
        for args in [&pusher[..], &["--pusher_cache_channels"]] {
            let made = start(args);
            assert!(made.contains("the broker is made"), "{args:?}: {made}");
        }
    }

    #[test]
    fn dynamic_rpc_bounds_use_the_effective_initial_limit() {
        let config = |args: &[&str]| cli_config(&[&["cabby", "--ignore-config-path"][..], args].concat());
        for args in [
            &["--rpc_min_concurrency=0", "--rpc_max_concurrency=-1"][..],
            &[
                "--rpc_dynamic_concurrency",
                "--rpc_concurrency=0",
                "--rpc_min_concurrency=28",
                "--rpc_max_concurrency=28",
            ],
            &["--rpc_dynamic_concurrency", "--rpc_concurrency=101"],
        ] {
            check_before_start(&config(args), BuiltAdapters::ALL).unwrap();
        }
        for arg in [
            "--rpc_min_concurrency=0",
            "--rpc_max_concurrency=-1",
            "--rpc_min_concurrency=29",
            "--rpc_max_concurrency=27",
            "--rpc_max_concurrency=9223372036854775807",
            "--rpc_concurrency=9223372036854775807",
        ] {
            let config = config(&["--rpc_dynamic_concurrency", arg]);
            let err = check_before_start(&config, BuiltAdapters::ALL).unwrap_err();
            assert!(err.0.contains("--rpc_"), "{arg}: {err}");
        }
    }

    #[test]
    fn dedicated_api_defaults_to_loopback_without_a_secret() {
        let config = |args: &[&str]| {
            cli_config(&[&["cabby", "--host=0.0.0.0", "--port=8080", "--api_port=8090"], args].concat())
        };
        let open = config(&[]);
        assert_eq!(api_host(&open), "127.0.0.1");
        assert!(api_record(&open).1.contains("http://127.0.0.1:8090/api"));
        assert!(api_shares_broadcast(&open));
        assert!(!api_shares_broadcast(&config(&["--http_broadcast_host=0.0.0.0"])));
        for arg in ["--api_port=0", "--api_port=8080", "--api_secret=s", "--secret=s", "--api_host=0.0.0.0"] {
            assert_eq!(api_host(&config(&[arg])), "0.0.0.0", "{arg}");
        }
        for secret in ["--secret=s", "--secret="] {
            assert_eq!(api_host(&config(&[secret, "--api_host=10.0.0.5"])), "10.0.0.5");
        }
        let mut based = open;
        based.api.secret_base = "base".into();
        assert_eq!(api_host(&based), "0.0.0.0");
    }

    #[test]
    fn loopback_api_refuses_port_collision_with_wildcard_endpoints() {
        let base = ["cabby", "--host=0.0.0.0", "--port=8080", "--api_port=18092"];
        let conflicts = [
            (
                &["--metrics_port=18092", "--metrics_http=/metrics", "--noauth"][..],
                "with the metrics endpoint on 0.0.0.0:18092",
            ),
            (
                &["--pusher_api_port=18092", "--pusher_app_id=1", "--pusher_app_key=k", "--pusher_secret=s"][..],
                "with the Pusher API on 0.0.0.0:18092",
            ),
            (
                &["--http_broadcast_port=18092", "--broadcast_key=k"][..],
                "with the HTTP broadcast endpoint on 0.0.0.0:18092",
            ),
            (
                &["--http_broadcast_port=18092", "--http_broadcast_host=0.0.0.0"][..],
                "with the HTTP broadcast endpoint on 0.0.0.0:18092",
            ),
        ];
        for (extra, expected) in conflicts {
            let args = [&base[..], extra].concat();
            let err = check_before_start(&cli_config(&args), BuiltAdapters::ALL).unwrap_err();
            assert!(err.0.contains(expected), "args={args:?} err={}", err.0);
        }

        // Sharing works when both endpoints resolve to the same host.
        for extra in [
            &["--http_broadcast_port=18092"][..],
            &["--metrics_port=18092", "--metrics_http=/metrics", "--api_secret=s"][..],
            &["--metrics_port=18092", "--metrics_http=/metrics", "--api_host=0.0.0.0"][..],
        ] {
            let args = [&base[..], extra].concat();
            check_before_start(&cli_config(&args), BuiltAdapters::ALL).unwrap_or_else(|e| panic!("{args:?}: {e}"));
        }
    }

    #[test]
    fn deviation_d211_where_the_http_broadcast_endpoint_listens() {
        let listener = |args: &[&str]| {
            let args = [&["cabby", "--host=0.0.0.0", "--port=8080"][..], args].concat();
            let c = cli_config(&args);
            check_before_start(&c, BuiltAdapters::ALL).unwrap_or_else(|e| panic!("{args:?}: {e}"));
            http_broadcast_listener(&c, shared_metrics_port(&c))
        };
        let own = |host: &str| BroadcastListener::Own(host.to_owned());
        assert_eq!(own("127.0.0.1"), listener(&[]));
        assert_eq!(own("0.0.0.0"), listener(&["--broadcast_key=k", "--http_broadcast_port=8091"]));
        for secret in [&[][..], &["--broadcast_key=k", "--http_broadcast_port=8091"][..]] {
            let args = [&["--http_broadcast_host=10.0.0.5"][..], secret].concat();
            assert_eq!(own("10.0.0.5"), listener(&args));
        }
        assert_eq!(own("127.0.0.1"), listener(&["--api_port=8090"]));
        assert_eq!(own("127.0.0.1"), listener(&["--metrics_port=8090"]));
        assert_eq!(
            own("127.0.0.1"),
            listener(&["--metrics_port=8091", "--metrics_http=/metrics", "--metrics_host=127.0.0.1"])
        );
        assert_eq!(own("127.0.0.1"), listener(&["--pusher_api_port=8090"]));
        assert_eq!(BroadcastListener::Shared("the main server"), listener(&["--secret=s"]));
        for host in ["localhost", "LOCALHOST", "127.0.0.1", "::1"] {
            assert_eq!(
                BroadcastListener::Shared("the main server"),
                listener(&[&format!("--host={host}"), "--http_broadcast_port=8080"])
            );
        }
    }

    #[test]
    fn broadcast_requires_compatible_hosts_on_a_shared_port() {
        let base = ["cabby", "--host=0.0.0.0", "--port=8080", "--http_broadcast_port=8090"];
        for (flags, endpoint) in [
            (&["--port=8090"][..], "the main server"),
            (&["--api_port=8090", "--api_secret=s"], "the API"),
            (
                &["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s", "--pusher_api_port=8090"],
                "the Pusher API",
            ),
            (&["--metrics_port=8090", "--metrics_http=/metrics"], "the metrics endpoint"),
        ] {
            let config = |extra: &[&str]| cli_config(&[&base[..], flags, extra].concat());
            for extra in [
                &[][..],
                &["--http_broadcast_host=127.0.0.1"],
                &["--secret=s", "--http_broadcast_host=10.0.0.5"],
                &["--host=localhost", "--http_broadcast_host=127.0.0.1"],
            ] {
                let err = check_before_start(&config(extra), BuiltAdapters::ALL).unwrap_err();
                assert!(err.0.contains(&format!("cannot share port 8090 with {endpoint}")), "{err}");
                assert!(err.0.contains("--http_broadcast_host") && err.0.contains("--http_broadcast_port"), "{err}");
                assert_eq!(err.0.contains("--broadcast_key"), extra.is_empty(), "{err}");
            }
            for extra in [
                &["--broadcast_key=k"][..],
                &["--secret=s"],
                &["--http_broadcast_host=0.0.0.0"],
                &["--host=127.0.0.1"],
                &["--host=localhost"],
            ] {
                let c = config(extra);
                check_before_start(&c, BuiltAdapters::ALL).unwrap_or_else(|e| panic!("{flags:?} {extra:?}: {e}"));
                assert_eq!(BroadcastListener::Shared(endpoint), http_broadcast_listener(&c, shared_metrics_port(&c)));
            }
            for extra in [&["--broadcast_adapter=redisx"][..], &["--http_broadcast_port=8091"]] {
                check_before_start(&config(extra), BuiltAdapters::ALL).unwrap();
            }
        }
    }

    #[test]
    fn broadcast_rejects_other_non_loopback_hosts() {
        for mhost in ["0.0.0.0", "127.0.0.1"] {
            let c = cli_config(&[
                "cabby",
                "--host=localhost",
                "--metrics_port=8090",
                "--metrics_http=/metrics",
                &format!("--metrics_host={mhost}"),
            ]);
            let err = check_before_start(&c, BuiltAdapters::ALL).unwrap_err();
            assert!(err.0.contains(&format!("dedicated metrics endpoint on {mhost}:8090")), "{err}");
        }
        // Empty --host with a secret formats the broadcast listener address as "all interfaces".
        let c = cli_config(&[
            "cabby",
            "--host=",
            "--secret=s",
            "--http_broadcast_port=8090",
            "--metrics_port=8090",
            "--metrics_http=/metrics",
            "--metrics_host=127.0.0.1",
        ]);
        let err = check_before_start(&c, BuiltAdapters::ALL).unwrap_err();
        assert!(err.0.contains("HTTP broadcast endpoint on all interfaces:8090"), "{err}");

        for host in ["", "::", "10.0.0.5", "example.org"] {
            let c = cli_config(&["cabby", &format!("--host={host}"), "--port=8090"]);
            let err = check_before_start(&c, BuiltAdapters::ALL).unwrap_err();
            let address = if host.is_empty() { "all interfaces" } else { host };
            assert!(err.0.contains(&format!("the main server on {address}:8090")), "{err}");
        }
    }

    /// Pins D-066: Pusher without a secret stops the server at startup, before
    /// any component starts.
    #[test]
    fn deviation_d066_pusher_without_a_secret_stops_the_server() {
        let c = cli_config(&["cabby", "--pusher_app_id=app", "--pusher_app_key=key"]);
        assert!(c.pusher.enabled() && c.pusher.secret.is_empty());
        let mut runner = Runner::new(c, super::super::default_runner_options()).expect("a runner");

        let err = runner.run().expect_err("the server must not start");

        assert!(err.0.contains("Pusher requires a secret (--pusher_secret or --secret)"), "{}", err.0);
        assert!(runner.node.is_none(), "nothing was started");
        for args in [
            &["cabby", "--pusher_app_id=app", "--pusher_app_key=key", "--secret=s3cr3t"][..],
            &["cabby", "--pusher_app_id=app", "--pusher_app_key=key", "--pusher_secret=s3cr3t"],
            &["cabby"],
        ] {
            assert!(check_pusher_secret(&cli_config(args)).is_ok(), "{args:?}");
        }
    }

    /// Accepts every subscription: what reaches it was not routed to a
    /// channel controller. Its start waits until `released` gets a message
    /// or its sender is dropped (when set), and fails when `start_fails`.
    #[derive(Default)]
    struct AcceptAll {
        released: Mutex<Option<Receiver<()>>>,
        start_fails: bool,
    }

    impl Controller for AcceptAll {
        fn start(&self) -> Result<(), ControllerError> {
            if let Some(released) = self.released.lock().unwrap_or_else(|e| e.into_inner()).take() {
                let _ = released.recv();
            }
            if self.start_fails { Err(ControllerError::new("the test's controller fails")) } else { Ok(()) }
        }
        fn shutdown(&self) -> Result<(), ControllerError> {
            Ok(())
        }
        fn authenticate(&self, _: &str, _: Option<&SessionEnv>) -> Outcome<ConnectResult> {
            Outcome { result: None, error: None }
        }
        fn subscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
            Outcome { result: Some(CommandResult { status: Status::Success, ..Default::default() }), error: None }
        }
        fn unsubscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
            Outcome { result: None, error: None }
        }
        fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str, _: &str) -> Outcome<CommandResult> {
            Outcome { result: None, error: None }
        }
        fn disconnect(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &[String]) -> Result<(), ControllerError> {
            Ok(())
        }
    }

    /// The status of subscribing with `identifier` through the controller
    /// the runner builds from `c` in front of [`AcceptAll`].
    fn subscription_status(c: Config, identifier: &serde_json::Value) -> Status {
        let mut options = super::super::default_runner_options();
        options.retain(|o| !matches!(o, RunnerOption::DefaultRpcController));
        options
            .push(RunnerOption::Controller(Box::new(|_, _| Ok(Arc::new(AcceptAll::default()) as Arc<dyn Controller>))));
        let mut runner = Runner::new(c, options).expect("a runner");
        let controller = runner.new_controller(Arc::new(Metrics::new(Vec::new(), 0))).expect("a controller");
        controller.subscribe("sid", None, "{}", &identifier.to_string()).result.expect("an answer").status
    }

    /// `none` turns the Turbo Streams and CableReady keys off: Cabby still
    /// handles those channels and rejects every name, those signed with
    /// `none` and those signed with `--secret` alike (no fallback to it),
    /// whether the flag, its variable or its configuration key says `none`.
    #[test]
    fn none_turns_the_turbo_streams_and_cable_ready_keys_off() {
        let sign = |key: &str| cabby_core::utils::MessageVerifier::new(key).generate(&serde_json::json!("s")).unwrap();
        let turbo =
            |key: &str| serde_json::json!({"channel": "Turbo::StreamsChannel", "signed_stream_name": sign(key)});
        let cable_ready = |key: &str| serde_json::json!({"channel": "CableReady::Stream", "identifier": sign(key)});

        let turbo_on = ["cabby", "--secret=s3cr3t", "--turbo_streams"];
        assert_eq!(Status::Success, subscription_status(cli_config(&turbo_on), &turbo("s3cr3t")));
        let turbo_off = ["cabby", "--secret=s3cr3t", "--turbo_streams", "--turbo_streams_secret=none"];
        assert_eq!(Status::Failure, subscription_status(cli_config(&turbo_off), &turbo("none")));
        assert_eq!(Status::Failure, subscription_status(cli_config(&turbo_off), &turbo("s3cr3t")));
        let env: EnvMap = [("CABBY_TURBO_STREAMS_SECRET".to_owned(), "none".to_owned())].into();
        let (c, _) = super::super::options::new_config_from_cli(&turbo_on, &env, Vec::new()).expect("valid flags");
        assert_eq!(Status::Failure, subscription_status(c, &turbo("s3cr3t")));

        let cr_on = ["cabby", "--secret=s3cr3t", "--cable_ready"];
        assert_eq!(Status::Success, subscription_status(cli_config(&cr_on), &cable_ready("s3cr3t")));
        let cr_off = ["cabby", "--secret=s3cr3t", "--cable_ready", "--cable_ready_secret=none"];
        assert_eq!(Status::Failure, subscription_status(cli_config(&cr_off), &cable_ready("none")));
        assert_eq!(Status::Failure, subscription_status(cli_config(&cr_off), &cable_ready("s3cr3t")));
        let file = std::env::temp_dir().join(format!("cabby-runner-cable-ready-none-{}.toml", std::process::id()));
        std::fs::write(&file, "[streams]\ncable_ready_secret = \"none\"\n").unwrap();
        let c = cli_config(&["cabby", "--config-path", file.to_str().unwrap(), "--secret=s3cr3t", "--cable_ready"]);
        std::fs::remove_file(&file).unwrap();
        assert_eq!(Status::Failure, subscription_status(c, &cable_ready("s3cr3t")));
    }

    /// With one key (`--secret`), Turbo Streams and CableReady names are also
    /// `$pubsub` signed names, and signed `$pubsub` streams give presence by
    /// default: the startup warning says so. A key of their own, or neither
    /// presence nor whispers, leaves it out.
    #[test]
    fn one_key_for_turbo_streams_or_cable_ready_and_pubsub_is_warned_about() {
        let warning = |args: &[&str]| cli_config(args).streams.shared_key_warning();
        let names = |args: &[&str], setting: &str| warning(args).is_some_and(|w| w.contains(setting));
        assert!(names(&["cabby", "--secret=s3cr3t", "--turbo_streams"], "set --turbo_streams_secret"));
        assert!(names(&["cabby", "--secret=s3cr3t", "--cable_ready"], "set --cable_ready_secret"));
        assert!(names(&["cabby", "--streams_secret=s3cr3t", "--turbo_streams", "--streams_whisper"], "whispers"));
        assert_eq!(None, warning(&["cabby", "--secret=s3cr3t", "--turbo_streams", "--turbo_streams_secret=t"]));
        assert_eq!(None, warning(&["cabby", "--secret=s3cr3t", "--turbo_streams", "--streams_presence=false"]));
        assert_eq!(None, warning(&["cabby", "--secret=s3cr3t"]));
    }

    #[test]
    fn deviation_d249_graphql_startup_warnings() {
        let warning = |args: &[&str]| {
            let config = cli_config(&[&["cabby", "--graphql"][..], args].concat());
            startup_warnings(&config, &Preparation::default())
                .into_iter()
                .find(|w| w.message.starts_with("GraphQL connections"))
                .map(|w| w.message)
        };
        assert!(warning(&["--norpc"]).unwrap().contains("JWT authentication or --noauth"));
        assert!(warning(&["--norpc", "--noauth"]).unwrap().contains("anonymous clients"));
        assert_eq!(None, warning(&["--norpc", "--jwt_secret=local"]));
        assert_eq!(None, warning(&["--noauth"]));
    }

    #[test]
    fn direct_stream_routes_and_warnings() {
        let config = |extra: &[&str]| {
            let args =
                [&["cabby", "--public", "--secret=key", "--turbo_streams", "--streams_whisper"][..], extra].concat();
            cli_config(&args)
        };
        let warnings = |c: &Config| {
            startup_warnings(c, &Preparation::default())
                .into_iter()
                .filter(|w| w.message.contains("whisper") || w.message.contains("signed names"))
                .map(|w| w.message)
                .collect::<Vec<_>>()
        };
        let enabled = warnings(&config(&[]));
        assert_eq!(2, enabled.len());
        assert!(enabled[0].contains("presence and whispers"));
        assert!(enabled[1].contains("--no_streams_whisper"));
        let presence = warnings(&config(&["--no_streams_whisper"]));
        assert_eq!(1, presence.len());
        assert!(presence[0].contains("presence") && !presence[0].contains("whispers"));
        assert!(warnings(&config(&["--no_streams_whisper", "--streams_presence=false"])).is_empty());

        // The test application accepts everything. Only a built-in route
        // rejects this name signed with the wrong key.
        let disabled = config(&["--no_pubsub_channel"]);
        assert!(warnings(&disabled).is_empty());
        let direct = serde_json::json!({"channel": "$pubsub", "signed_stream_name": "invalid"});
        let turbo = serde_json::json!({"channel": "Turbo::StreamsChannel", "signed_stream_name": "invalid"});
        assert_eq!(Status::Failure, subscription_status(config(&[]), &direct));
        assert_eq!(Status::Success, subscription_status(disabled.clone(), &direct));
        assert_eq!(Status::Failure, subscription_status(disabled, &turbo));
    }

    /// With the Pusher endpoint configured, the public path refuses the names
    /// Pusher authorizes (`private-`, which covers `private-encrypted-`, and
    /// `presence-`), through `$pubsub` (WebSocket and SSE) and the Durable
    /// Streams check alike; a signed name of that form, and other public
    /// names, are accepted. Without Pusher, those names are public streams
    /// like any other.
    #[test]
    fn public_streams_refuse_pusher_private_and_presence_channels() {
        let pusher = ["--pusher_app_id=app", "--pusher_app_key=key", "--pusher_secret=psecret"];
        let with_pusher: Vec<&str> =
            ["cabby", "--public_streams", "--streams_secret=s3cr3t"].into_iter().chain(pusher).collect();
        let without_pusher = ["cabby", "--public_streams", "--streams_secret=s3cr3t"];
        let public = |name: &str| serde_json::json!({"channel": "$pubsub", "stream_name": name});
        let signed = |name: &str| {
            let signed = cabby_core::utils::MessageVerifier::new("s3cr3t").generate(&serde_json::json!(name)).unwrap();
            serde_json::json!({"channel": "$pubsub", "signed_stream_name": signed})
        };
        let refused = ["private-orders", "private-encrypted-orders", "presence-room"];
        for name in refused {
            assert_eq!(Status::Failure, subscription_status(cli_config(&with_pusher), &public(name)), "{name}");
            assert_eq!(Status::Success, subscription_status(cli_config(&with_pusher), &signed(name)), "{name}");
            assert_eq!(Status::Success, subscription_status(cli_config(&without_pusher), &public(name)), "{name}");
        }
        for name in ["orders", "privateorders", "presence"] {
            assert_eq!(Status::Success, subscription_status(cli_config(&with_pusher), &public(name)), "{name}");
        }

        // The Durable Streams check (the runner's streams settings).
        let ds = |args: &[&str], name: &str| {
            let identifier = serde_json::json!({"channel": "$pubsub", "stream_name": name}).to_string();
            StreamsController::for_config(&cli_config(args).streams).verified_stream(&identifier).is_ok()
        };
        assert!(!ds(&with_pusher, "private-orders"));
        assert!(!ds(&with_pusher, "presence-room"));
        assert!(ds(&with_pusher, "orders"));
        assert!(ds(&without_pusher, "private-orders"));
    }

    /// A disconnect rate outside 1 to 1000000000 stops the server at startup, as
    /// in AnyCable 1.6.23.
    #[test]
    fn a_disconnect_rate_out_of_range_stops_the_server() {
        let c = cli_config(&["cabby", "--disconnect_rate=0"]);
        let mut runner = Runner::new(c, super::super::default_runner_options()).expect("a runner");

        let err = runner.run().expect_err("the server must not start");

        assert_eq!(
            "failed to initialize disconnector, cause: disconnect rate must be between 1 and 1000000000, got 0",
            err.0
        );
    }

    /// A delay and a drain window that leave the shutdown steps after them
    /// less than 20 % of the shutdown timeout (or 5 s) stop the server at
    /// startup.
    #[test]
    fn a_drain_window_too_long_for_the_shutdown_timeout_stops_the_server() {
        let c = cli_config(&["cabby", "--shutdown_delay=5", "--shutdown_drain_window=20", "--shutdown_timeout=30"]);
        let mut runner = Runner::new(c, super::super::default_runner_options()).expect("a runner");

        let err = runner.run().expect_err("the server must not start");

        assert!(
            err.0.starts_with(
                "--shutdown_delay (5s) plus --shutdown_drain_window (20s) is 25s, more than the 24s that \
                 --shutdown_timeout (30s) allows"
            ),
            "{}",
            err.0
        );
    }

    /// A node the runner built is dropped once it is shut down and the runner
    /// is let go of: neither its broker (which reports presence to it), nor its
    /// pub/sub subscriber, nor its disconnect queue keeps it.
    #[test]
    fn a_shut_down_node_is_dropped() {
        for broker in ["--broker=memory", "--broker=none"] {
            let options = vec![
                RunnerOption::Name("Cabby".into()),
                RunnerOption::Controller(Box::new(|_, _| Ok(Arc::new(NullController)))),
                RunnerOption::DefaultBroker,
                RunnerOption::DefaultSubscriber,
            ];
            let mut runner = Runner::new(cli_config(&["cabby", broker]), options).expect("a runner");
            runner.run_node().expect("the node starts");
            let node = Arc::downgrade(&runner.node().expect("the node"));
            for step in runner.shutdownables() {
                step.shutdown().expect("a shutdown step");
            }
            drop(runner);

            assert_node_dropped(&node, support::IO_DEADLINE);
        }
    }

    fn shutdown_runner(port: u16, db: Option<&TestDatabase>) -> Runner {
        let mut config = cli_config(&[
            "cabby",
            "--host=127.0.0.1",
            &format!("--port={port}"),
            "--public",
            "--public_streams",
            "--sse",
            "--poll",
            "--ds",
            "--pusher_app_id=a",
            "--pusher_app_key=k",
            "--pusher_secret=s",
            "--disconnect_rate=1",
            "--disconnect_workers_num=1",
            "--broadcast_adapter=http",
            &format!("--http_broadcast_port={port}"),
            "--broker=memory",
        ]);
        if let Some(db) = db {
            config.broker.adapter = "sqlite".into();
            config.sqlite.path = db.path().display().to_string();
        }
        Runner::new(config, null_runner_options()).unwrap()
    }

    fn open_websocket(
        addr: std::net::SocketAddr,
        path: &str,
        welcome: &str,
    ) -> tungstenite::WebSocket<std::net::TcpStream> {
        let (mut socket, _) = tungstenite::client(format!("ws://{addr}{path}"), support::connect(addr)).unwrap();
        let message = socket.read().unwrap();
        assert!(message.to_text().is_ok_and(|text| text.contains(welcome)), "{message:?}");
        socket
    }

    fn publish(port: u16) {
        let post = Probe { request: "POST /_broadcast", headers: "", body: PUBLISH, status: 201 };
        assert_eq!(201, support::read_response(&mut send(port, &post)).status);
    }

    fn embedded_shutdown(db: Option<&TestDatabase>) {
        let port = cabby_bench::ports::reserve();
        let embedded = shutdown_runner(port.get(), db).embed().unwrap();
        let weak = Arc::downgrade(&embedded.node);
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler("/cable", embedded.websocket_handler());
        let _ws = open_websocket(support::start(&server), "/cable", "welcome");
        publish(port.get());
        prepare_shutdown(&embedded.node);
        let sessions = embedded.node.hub().sessions();
        embedded.shutdown(&Context::default().with_timeout(support::IO_DEADLINE)).unwrap();
        server::runtime_handle().block_on(server.shutdown_graceful(support::IO_DEADLINE)).unwrap();
        drop(embedded);
        assert_node_dropped(&weak, support::IO_DEADLINE);
        assert!(!sessions.is_empty() && sessions.iter().all(|s| s.is_closed()));
    }

    #[test]
    fn an_embedded_node_is_dropped_after_shutdown_memory() {
        embedded_shutdown(None);
    }

    #[test]
    fn an_embedded_node_is_dropped_after_shutdown_sqlite() {
        embedded_shutdown(Some(&TestDatabase::new()));
    }

    fn served_shutdown(db: Option<&TestDatabase>) {
        let port = cabby_bench::ports::reserve();
        let mut runner = shutdown_runner(port.get(), db);
        runner.start_serving().unwrap();
        let server = server::for_port(&port.get().to_string()).unwrap();
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port.get()));
        let _ws = open_websocket(addr, "/cable", "welcome");
        let _pusher = open_websocket(addr, "/app/k", "pusher:connection_established");
        let mut events =
            send(port.get(), &Probe { request: "GET /events?stream=s", headers: "", body: "", status: 200 });
        assert_eq!(200, support::read_response(&mut events).status);
        publish(port.get());
        assert_eq!(200, support::get(addr, "/ds/s?offset=-1").status);
        let poll = support::request(addr, "POST /lp HTTP/1.1\r\nHost: localhost", b"");
        assert_eq!(200, poll.status);
        assert!(poll.header("x-cabby-poll-id").is_some());
        let node = runner.node().unwrap();
        let weak = Arc::downgrade(&node);
        let sessions = node.hub().sessions();
        assert!(sessions.iter().any(|s| s.is_pusher()));
        prepare_shutdown(&node);
        for step in runner.shutdownables() {
            step.shutdown().unwrap();
        }
        assert_eq!(0, node.disconnector().size());
        drop(node);
        drop(runner);
        assert_node_dropped(&weak, support::IO_DEADLINE);
        assert!(server.stopped());
        assert!(sessions.iter().all(|s| s.is_closed()));
    }

    #[test]
    fn a_stopped_runner_lets_go_of_its_node_memory() {
        served_shutdown(None);
    }

    #[test]
    fn a_stopped_runner_lets_go_of_its_node_sqlite() {
        served_shutdown(Some(&TestDatabase::new()));
    }

    /// The Prometheus server of a `--metrics_port` other than the main port
    /// (without `--metrics_host`) is one of the shutdown steps, as the main
    /// server is. Before, it kept listening after the shutdown, until the
    /// process ended.
    #[test]
    fn the_metrics_port_server_shuts_down_with_the_others() {
        let free_port = || std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port().to_string();
        let (main_port, metrics_port) = (free_port(), free_port());
        let c = cli_config(&[
            "cabby",
            "--host=127.0.0.1",
            &format!("--port={main_port}"),
            &format!("--metrics_port={metrics_port}"),
            "--metrics_http=/metrics",
        ]);
        let mut runner = Runner::new(c, super::super::default_runner_options()).expect("a runner");
        let main = server::for_port(&main_port).expect("the main server");
        let mounted = runner.mount_metrics().expect("mounted").expect("on a server for its port");
        let metrics_server = Arc::clone(&mounted.0);
        assert!(!Arc::ptr_eq(&metrics_server, &main));

        runner.start_metrics(Some(mounted), &main).expect("started");
        assert!(metrics_server.running());
        for step in runner.shutdownables() {
            step.shutdown().expect("a shutdown step");
        }

        assert!(metrics_server.stopped(), "the metrics server is shut down");
    }

    /// Pins D-228: a server accepts once every route of its port is
    /// mounted. With the HTTP broadcast endpoint on the port of another
    /// endpoint (the main server, with health, metrics, SSE and Durable
    /// Streams; the metrics endpoint; the API; the Pusher API), which starts
    /// that server while the node is built, requests sent while the RPC
    /// controller starts get the answers of their routes once the server is
    /// up. Before, they were answered 404 at once.
    #[test]
    fn deviation_d228_a_shared_port_accepts_once_every_route_is_mounted() {
        const UPGRADE: &str = "\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                               Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==";
        type Case = (fn(u16, u16) -> Vec<String>, bool, Vec<Probe>);
        let get = |path, status| Probe { request: path, headers: "", body: "", status };
        // The arguments for the main port and another one, whether the
        // requests go to the main port, and the requests.
        let cases: [Case; 5] = [
            (
                |main, _| {
                    let more = ["--metrics_http=/metrics", "--sse", "--ds"].map(String::from);
                    [&[format!("--http_broadcast_port={main}")][..], &more].concat()
                },
                true,
                vec![
                    get("GET /health", 200),
                    Probe { request: "GET /cable", headers: UPGRADE, body: "", status: 101 },
                    get("GET /metrics", 200),
                    get("GET /events", 400),
                    get("GET /ds/s", 401),
                ],
            ),
            (
                |_, other| {
                    let metrics = [format!("--metrics_port={other}"), "--metrics_http=/metrics".into()];
                    [&[format!("--http_broadcast_port={other}")][..], &metrics].concat()
                },
                false,
                vec![get("GET /metrics", 200)],
            ),
            (
                |_, other| {
                    vec![
                        "--host=localhost".into(),
                        format!("--http_broadcast_port={other}"),
                        format!("--api_port={other}"),
                    ]
                },
                false,
                vec![get("GET /api/publish", 422), get("GET /_broadcast", 422)],
            ),
            (
                |_, other| vec![format!("--http_broadcast_port={other}"), format!("--api_port={other}")],
                false,
                vec![get("GET /api/publish", 422)],
            ),
            (
                |_, other| {
                    let pusher = ["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s"].map(String::from);
                    [&[format!("--http_broadcast_port={other}"), format!("--pusher_api_port={other}")][..], &pusher]
                        .concat()
                },
                false,
                vec![get("GET /apps/a/channels/presence-c/users", 401)],
            ),
        ];
        let mut unexpected = Vec::new();
        for (args, on_main, probes) in cases {
            let ports = cabby_bench::ports::reserve_n::<2>();
            let [main, other] = ports.each_ref().map(cabby_bench::ports::Port::get);
            let args = args(main, other);
            let port = if on_main { main } else { other };
            let (release, controller) = gated(false);
            let starting = once_listening(port, start_serving(main, &args, controller));
            let mut sent: Vec<_> = probes.iter().map(|probe| (probe, send(port, probe))).collect();
            for (probe, stream) in &sent {
                if !unanswered(stream) {
                    unexpected.push(format!("{args:?}: {} answered while the start waits", probe.request));
                }
            }
            drop(release);
            for (probe, stream) in &mut sent {
                let status = support::read_response(stream).status;
                if status != probe.status {
                    unexpected.push(format!("{args:?}: {} answered {status}, not {}", probe.request, probe.status));
                }
            }
            stop(starting);
        }
        assert!(unexpected.is_empty(), "{unexpected:#?}");
    }

    /// The HTTP broadcast endpoint on a port of its own is not held: it
    /// takes broadcasts as soon as it starts, while the RPC controller is
    /// still starting.
    #[test]
    fn an_http_broadcast_endpoint_on_its_own_port_answers_while_the_server_starts() {
        let ports = cabby_bench::ports::reserve_n::<2>();
        let [main, own] = ports.each_ref().map(cabby_bench::ports::Port::get);
        let (release, controller) = gated(false);
        let starting = once_listening(own, start_serving(main, &[format!("--http_broadcast_port={own}")], controller));
        let post = Probe { request: "POST /_broadcast", headers: "", body: PUBLISH, status: 201 };
        assert_eq!(201, support::read_response(&mut send(own, &post)).status, "answered while the start waits");
        drop(release);
        stop(starting);
    }

    /// The first shutdown step (the delay and the drain) fails when a second
    /// signal or the shutdown timeout cuts it short, and the steps after it
    /// still run. Before, it returned `Ok` however it ended.
    #[test]
    fn the_drain_step_fails_when_cut_short() {
        let reserved = cabby_bench::ports::reserve();
        let main = reserved.get();
        let args = [
            format!("--http_broadcast_port={main}"),
            "--shutdown_delay=10".into(),
            "--shutdown_drain_window=5".into(),
            "--shutdown_timeout=30".into(),
        ];
        let starting = start_serving(main, &args, Arc::new(AcceptAll::default()));
        let runner = starting.join().expect("the start").unwrap_or_else(|e| panic!("the start failed: {e:?}"));
        let cancelled = Context::default();
        cancelled.cancel.cancel();
        runner.shutdown_ctx.set(cancelled);

        let steps = runner.shutdownables();
        assert_eq!(Err(CliError("shutdown delay cut short".into())), steps[0].shutdown());
        for step in &steps[1..] {
            let _ = step.shutdown();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::net::TcpStream::connect(("127.0.0.1", main)).is_ok() {
            assert!(Instant::now() < deadline, "the next steps stop the server");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A server held while it starts and whose start then fails shuts down
    /// before it would accept: a connection waiting in its backlog is
    /// closed unanswered. A later start gets a fresh server in either case.
    #[test]
    fn a_held_server_whose_start_fails_closes_unanswered() {
        let reserved = cabby_bench::ports::reserve();
        let main = reserved.get();
        let (release, controller) = gated(true);
        let starting =
            once_listening(main, start_serving(main, &[format!("--http_broadcast_port={main}")], controller));
        let mut waiting = send(main, &Probe { request: "GET /health", headers: "", body: "", status: 200 });
        assert!(unanswered(&waiting), "answered while the start waits");
        drop(release);
        let Err(err) = starting.join().expect("the start") else { panic!("the start fails") };
        assert!(err.0.contains("the test's controller fails"), "{err:?}");
        let mut read = Vec::new();
        // Closed, or reset, without a byte of an answer.
        let _ = waiting.read_to_end(&mut read);
        assert!(read.is_empty(), "{}", String::from_utf8_lossy(&read));
        let fresh = server::for_port(&main.to_string()).expect("a fresh server");
        assert!(!fresh.stopped());
        fresh.start().expect("the same port can be reused");
        server::runtime_handle().block_on(fresh.shutdown_graceful(support::IO_DEADLINE)).unwrap();

        let ports = cabby_bench::ports::reserve_n::<2>();
        let [main, own] = ports.each_ref().map(cabby_bench::ports::Port::get);
        let (release, controller) = gated(true);
        drop(release);
        let starting = start_serving(main, &[format!("--http_broadcast_port={own}")], controller);
        assert!(starting.join().expect("the start").is_err(), "the start fails");
        for port in [main, own] {
            let fresh = server::for_port(&port.to_string()).unwrap();
            assert!(!fresh.stopped() && !fresh.running());
            fresh.shutdown();
        }
    }

    /// A request: its request line without the version, its header lines
    /// (each after a line break), its body, and the status that answers it
    /// once the server is up.
    struct Probe {
        request: &'static str,
        headers: &'static str,
        body: &'static str,
        status: u16,
    }

    /// A controller whose start waits until the returned sender sends or is
    /// dropped, then fails when `start_fails`.
    fn gated(start_fails: bool) -> (mpsc::Sender<()>, Arc<AcceptAll>) {
        let (release, released) = mpsc::channel();
        (release, Arc::new(AcceptAll { released: Mutex::new(Some(released)), start_fails }))
    }

    type Starting = std::thread::JoinHandle<Result<Runner, CliError>>;

    /// A thread starting the servers of a runner on `main` with the HTTP
    /// broadcast endpoint, `args` and `controller`: the runner once started.
    fn start_serving(main: u16, args: &[String], controller: Arc<AcceptAll>) -> Starting {
        let mut all = vec![
            "cabby".to_owned(),
            "--host=127.0.0.1".into(),
            format!("--port={main}"),
            "--broadcast_adapter=http".into(),
        ];
        all.extend_from_slice(args);
        let mut options = null_runner_options();
        options.retain(|o| !matches!(o, RunnerOption::Controller(_)));
        options.push(RunnerOption::Controller(Box::new(move |_, _| Ok(controller.clone() as Arc<dyn Controller>))));
        let mut runner =
            Runner::new(cli_config(&all.iter().map(String::as_str).collect::<Vec<_>>()), options).expect("a runner");
        std::thread::spawn(move || runner.start_serving().map(|()| runner))
    }

    /// `starting`, once `port` takes connections (within 10 s); panics with
    /// the start's error if it ends first.
    fn once_listening(port: u16, starting: Starting) -> Starting {
        let deadline = Instant::now() + Duration::from_secs(10);
        while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
            if starting.is_finished() {
                let ended = starting.join().map(|result| result.err());
                panic!("the start ended before port {port} listened: {ended:?}");
            }
            assert!(Instant::now() < deadline, "port {port} does not listen");
            std::thread::sleep(Duration::from_millis(1));
        }
        starting
    }

    /// A connection to `port` that sent `probe`, waiting for its answer.
    fn send(port: u16, probe: &Probe) -> std::net::TcpStream {
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connected");
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let Probe { request, headers, body, .. } = probe;
        write!(stream, "{request} HTTP/1.1\r\nHost: x{headers}\r\nContent-Length: {}\r\n\r\n{body}", body.len())
            .unwrap();
        stream
    }

    /// Whether `stream` gets no answer within 50 ms (a server that takes the
    /// connection answers within microseconds).
    fn unanswered(stream: &std::net::TcpStream) -> bool {
        stream.set_read_timeout(Some(Duration::from_millis(50))).unwrap();
        let unanswered = stream.peek(&mut [0; 1]).is_err();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        unanswered
    }

    /// Waits for `starting` and runs the shutdown steps of the runner.
    fn stop(starting: Starting) {
        let runner = starting.join().expect("the start").unwrap_or_else(|e| panic!("the start failed: {e:?}"));
        for step in runner.shutdownables() {
            step.shutdown().expect("a shutdown step");
        }
    }

    /// The options of a runner with a null controller, and the default
    /// broker, subscriber and broadcasters.
    fn null_runner_options() -> Vec<RunnerOption> {
        vec![
            RunnerOption::Name("Cabby".into()),
            RunnerOption::Controller(Box::new(|_, _| Ok(Arc::new(NullController)))),
            RunnerOption::DefaultBroker,
            RunnerOption::DefaultSubscriber,
            RunnerOption::DefaultBroadcaster,
        ]
    }

    /// The body of the POSTs of [`partial_post`].
    const PUBLISH: &str = r#"{"stream":"s","data":"{}"}"#;

    /// Where [`partial_post`] stops sending: before the `Content-Length`
    /// header, or 5 bytes into the body.
    #[derive(Clone, Copy)]
    enum Cut {
        Head,
        Body,
    }

    /// A POST of [`PUBLISH`] to `path` on `port`, sent up to `cut`: the
    /// connection, once the server has had time to read that much, and
    /// what is left to send.
    fn partial_post(port: u16, path: &str, cut: Cut) -> (std::net::TcpStream, String) {
        let mut request =
            format!("POST {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n{PUBLISH}", PUBLISH.len());
        let at = match cut {
            Cut::Head => request.find("Content-Length").expect("the header"),
            Cut::Body => request.len() - PUBLISH.len() + 5,
        };
        let rest = request.split_off(at);
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connected");
        stream.write_all(request.as_bytes()).unwrap();
        stream.flush().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        (stream, rest)
    }

    /// Runs `stop` on another thread while the request of [`partial_post`]
    /// is unfinished: `stop` waits for it, `while_waiting` runs, and once the
    /// rest is sent the request is answered `201`. What `stop` returns.
    fn stop_during<T: Send + 'static>(
        stop: impl FnOnce() -> T + Send + 'static,
        (mut request, rest): (std::net::TcpStream, String),
        while_waiting: impl FnOnce(),
    ) -> T {
        let stopping = std::thread::spawn(stop);
        std::thread::sleep(Duration::from_millis(300));
        assert!(!stopping.is_finished(), "the stop waits for the request");
        while_waiting();
        request.write_all(rest.as_bytes()).unwrap();
        assert_eq!(201, support::read_response(&mut request).status);
        stopping.join().expect("the stop")
    }

    /// Pins D-201: the servers of the API, the Pusher API and the HTTP
    /// broadcast endpoint on their own ports stop right after the main
    /// server, before the node and the broker: no request reaches a node
    /// being shut down. Embedded (no main server), the broadcast endpoint's
    /// step is the first, on whatever port.
    #[test]
    fn deviation_d201_the_api_servers_stop_before_the_node() {
        // Reserved ports, below the ephemeral range: no other test's server
        // or connection takes one while this test holds it.
        let accepts = |port: u16| std::net::TcpStream::connect(("127.0.0.1", port)).is_ok();
        let config = |args: &[String]| {
            let all: Vec<&str> =
                ["cabby", "--host=127.0.0.1"].into_iter().chain(args.iter().map(String::as_str)).collect();
            cli_config(&all)
        };
        let broadcasts = |port: u16| ["--broadcast_adapter=http".to_owned(), format!("--http_broadcast_port={port}")];

        let ports = cabby_bench::ports::reserve_n::<4>();
        let [main_port, api_port, pusher_port, broadcast_port] = ports.each_ref().map(cabby_bench::ports::Port::get);
        let mut args = vec![
            format!("--port={main_port}"),
            format!("--api_port={api_port}"),
            "--pusher_app_id=a".to_owned(),
            "--pusher_app_key=k".to_owned(),
            "--pusher_secret=s".to_owned(),
            format!("--pusher_api_port={pusher_port}"),
        ];
        args.extend(broadcasts(broadcast_port));
        let mut runner = Runner::new(config(&args), null_runner_options()).expect("a runner");
        let node = runner.build_node(Hosting::Served).expect("the node starts");
        let main = server::for_port(&main_port.to_string()).expect("the main server");
        runner.mount_pusher(&node, &main).expect("the Pusher API server starts");
        let mut held = HeldServers::default();
        runner.start_api_server(&node, &mut held).expect("the API server starts");
        held.release();
        runner.stop_listeners_first(Arc::new(ShutdownFn(|| Ok(()))), main);

        let listeners =
            [(api_port, "the API"), (pusher_port, "the Pusher API"), (broadcast_port, "the HTTP broadcast")];
        for (port, what) in listeners {
            assert!(accepts(port), "{what} server listens");
        }
        for step in runner.shutdownables() {
            if node.is_shutting_down() {
                for (port, what) in listeners {
                    assert!(!accepts(port), "{what} server stopped before the node");
                }
            }
            step.shutdown().expect("a shutdown step");
        }
        assert!(node.is_shutting_down());

        // Embedded, on its own port or on the server port, which no other
        // step stops then.
        let ports = cabby_bench::ports::reserve_n::<2>();
        let [own, shared] = ports.each_ref().map(cabby_bench::ports::Port::get);
        for (p, args) in [
            (own, broadcasts(own).to_vec()),
            (shared, [&broadcasts(shared)[..], &[format!("--port={shared}")]].concat()),
        ] {
            let embedded =
                Runner::new(config(&args), null_runner_options()).expect("a runner").embed().expect("embedded");
            assert!(accepts(p), "the HTTP broadcast server listens: {args:?}");
            embedded.runner.shutdownables[0].shutdown().expect("the first step");
            assert!(!accepts(p), "the first step stops the HTTP broadcast server: {args:?}");
            embedded.shutdown(&Context::default().with_timeout(Duration::from_secs(10))).expect("a shutdown");
        }
    }

    /// Pins D-201: the API answers a request that arrives on an open
    /// connection while its server stops, rather than a not-found page.
    #[test]
    fn deviation_d201_the_api_answers_while_its_server_stops() {
        let ports = cabby_bench::ports::reserve_n::<2>();
        let [api_port, broadcast_port] = ports.each_ref().map(cabby_bench::ports::Port::get);
        let args = [
            "cabby",
            "--host=127.0.0.1",
            &format!("--api_port={api_port}"),
            &format!("--http_broadcast_port={broadcast_port}"),
        ];
        let mut runner = Runner::new(cli_config(&args), null_runner_options()).expect("a runner");
        let node = runner.build_node(Hosting::Served).expect("the node starts");
        let mut held = HeldServers::default();
        runner.start_api_server(&node, &mut held).expect("the API server starts");
        held.release();

        let request = partial_post(api_port, "/api/publish", Cut::Head);
        let step = Arc::clone(&runner.listener_shutdownables[0]);
        stop_during(move || step.shutdown(), request, || ()).expect("the step succeeds");
        for step in runner.shutdownables() {
            step.shutdown().expect("a shutdown step");
        }
    }

    /// Pins D-201: the HTTP broadcast endpoint on the metrics port stops
    /// after the node, waiting for a request in progress, before the broker.
    #[test]
    fn deviation_d201_the_broadcast_step_on_the_metrics_port_waits() {
        let ports = cabby_bench::ports::reserve_n::<2>();
        let [main_port, metrics_port] = ports.each_ref().map(cabby_bench::ports::Port::get);
        let args = [
            "cabby",
            "--host=127.0.0.1",
            &format!("--port={main_port}"),
            &format!("--metrics_port={metrics_port}"),
            "--metrics_http=/metrics",
            "--broadcast_adapter=http",
            &format!("--http_broadcast_port={metrics_port}"),
        ];
        let mut runner = Runner::new(cli_config(&args), null_runner_options()).expect("a runner");
        let node = runner.build_node(Hosting::Served).expect("the node starts");

        let request = partial_post(metrics_port, "/_broadcast", Cut::Body);
        let steps = runner.shutdownables();
        let stop = move || steps.iter().try_for_each(|step| step.shutdown());
        stop_during(stop, request, || assert!(node.is_shutting_down(), "the node stops first"))
            .expect("the steps succeed");
    }

    /// Pins D-201: the step that stops the HTTP broadcast endpoint on a port
    /// of its own waits for a request in progress (its body still coming),
    /// which is then answered; a stop that runs out of time is logged, and
    /// the step still succeeds, so the steps after it run.
    #[test]
    fn deviation_d201_the_broadcast_step_waits_for_a_request_in_progress() {
        let started = |extra: &[&str]| {
            let port = cabby_bench::ports::reserve();
            let broadcasts = format!("--http_broadcast_port={}", port.get());
            let args: Vec<&str> =
                ["cabby", "--broadcast_adapter=http", &broadcasts].into_iter().chain(extra.iter().copied()).collect();
            let mut runner = Runner::new(cli_config(&args), null_runner_options()).expect("a runner");
            runner.run_node().expect("the node starts");
            (port, runner.shutdownables())
        };

        let (port, steps) = started(&[]);
        let request = partial_post(port.get(), "/_broadcast", Cut::Body);
        let first = Arc::clone(&steps[0]);
        stop_during(move || first.shutdown(), request, || ()).expect("the step succeeds");
        for step in &steps[1..] {
            step.shutdown().expect("a shutdown step");
        }

        // Out of time: logged, and the step goes on.
        let (port, steps) = started(&["--shutdown_timeout=1"]);
        let _stalled = partial_post(port.get(), "/_broadcast", Cut::Body);
        steps[0].shutdown().expect("the step goes on after the deadline");
        for step in &steps[1..] {
            let _ = step.shutdown();
        }
    }

    /// An embedded start that fails after the SQLite broker opened its file
    /// shuts the broker down, as a failed `run` or `run_node` does: the file
    /// is released and marked clean, so the next start keeps the epoch.
    #[test]
    fn a_failed_embedded_start_shuts_the_sqlite_broker_down() {
        let dir = std::env::temp_dir().join(format!("cabby-runner-embed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = dir.join("cabby.db");
        let sqlite_path = format!("--sqlite_path={}", db.display());
        // The disconnector's settings are checked after the broker is open.
        let c = cli_config(&["cabby", "--broker=sqlite", &sqlite_path, "--disconnect_rate=0"]);
        let runner = Runner::new(c, super::super::default_runner_options()).expect("a runner");

        let err = runner.embed().expect_err("the node must not start");

        assert!(err.0.starts_with("failed to initialize disconnector"), "{}", err.0);
        let options = core_broker::SqliteOptions {
            lock_timeout: Duration::from_millis(200),
            ..core_broker::SqliteOptions::new(&db)
        };
        let reopened = core_broker::SqliteBroker::open(
            None,
            None,
            &core_broker::Config::new(),
            &options,
            Arc::new(core_broker::SystemClock),
            Arc::new(core_broker::NoopObserver),
        )
        .expect("the file is released");
        let report = reopened.report();
        assert!(matches!(report.previous, core_broker::Previous::Clean), "{}", report.summary());
        assert!(reopened.shutdown_within(Duration::from_secs(5)));
        std::fs::remove_dir_all(&dir).expect("removing the database directory");
    }

    /// The WebSocket endpoint of an embedded node serves on the embedding
    /// application's own hyper server. The handshake succeeds and frames go both ways.
    #[test]
    fn the_embedded_websocket_endpoint_serves_on_a_plain_hyper_server() {
        use tungstenite::Message;

        let mut config = cli_config(&["cabby", "--public"]);
        // No HTTP broadcast endpoint, which would take its fixed port.
        config.broadcast_adapters.clear();
        let runner = Runner::new(config, super::super::default_runner_options()).expect("a runner");
        let embedded = runner.embed().expect("embedded");
        let handler = Arc::new(embedded.websocket_handler());
        let rt = server::runtime_handle();
        let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).expect("a listener");
        let addr = listener.local_addr().expect("its address");
        rt.spawn(async move {
            let (io, _) = listener.accept().await.expect("a connection");
            let service = hyper::service::service_fn(move |req| {
                let response = server::Handler::call(handler.as_ref(), req);
                async move { Ok::<_, std::convert::Infallible>(response.await) }
            });
            let conn = hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(io), service)
                .with_upgrades();
            let _ = conn.await;
        });

        let socket = std::net::TcpStream::connect(addr).expect("connected");
        socket.set_read_timeout(Some(Duration::from_secs(10))).expect("a read timeout");
        let (mut ws, response) = tungstenite::client(format!("ws://{addr}/cable"), socket).expect("the handshake");
        assert_eq!(101, response.status().as_u16());
        let welcome = ws.read().expect("the welcome");
        assert!(welcome.to_text().is_ok_and(|text| text.contains(r#""type":"welcome""#)), "{welcome:?}");
        ws.send(Message::Ping("are you there".into())).expect("a ping");
        assert_eq!(Message::Pong("are you there".into()), ws.read().expect("its pong"));
        embedded.shutdown(&Context::default().with_timeout(Duration::from_secs(5))).expect("shut down");
    }

    /// Embedded, the RPC controller and the WebSocket handler log their
    /// warnings themselves (the runner logs no start stage there). The
    /// process logger writes to stdout, so a child test process embeds a
    /// node with `rpc.concurrency = 0` and `ws.enable_compression`, and its
    /// output has each warning once.
    #[test]
    fn an_embedded_node_logs_the_warnings_of_its_components() {
        const CHILD: &str = "CABBY_TEST_EMBEDDED_WARNINGS";
        const NAME: &str = "cli::runner::tests::an_embedded_node_logs_the_warnings_of_its_components";
        if std::env::var_os(CHILD).is_some() {
            let mut c = cli_config(&["cabby", "--rpc_host=127.0.0.1:1"]);
            c.rpc.concurrency = 0;
            c.ws.enable_compression = true;
            c.broadcast_adapters.clear();
            let embedded =
                Runner::new(c, super::super::default_runner_options()).expect("a runner").embed().expect("embedded");
            let _handler = embedded.websocket_handler();
            embedded.shutdown(&Context::default().with_timeout(Duration::from_secs(5))).expect("shut down");
            return;
        }
        let out = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([NAME, "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .expect("running the child test");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "{stdout}{}", String::from_utf8_lossy(&out.stderr));
        for warning in [crate::rpc::CONCURRENCY_REVERTED, crate::ws::COMPRESSION_NOT_SUPPORTED] {
            assert_eq!(1, stdout.matches(&format!(" WRN {warning}")).count(), "{warning}:\n{stdout}");
        }
    }

    /// Pins D-066: with `--secret` alone, Pusher is mounted with that secret.
    #[test]
    fn deviation_d066_the_secret_fallback_mounts_pusher() {
        let c = cli_config(&["cabby", "--pusher_app_id=app", "--pusher_app_key=key", "--secret=s3cr3t"]);
        assert_eq!("s3cr3t", c.pusher.secret);
        let mut runner = Runner::new(c, super::super::default_runner_options()).expect("a runner");
        let node = Node::new(crate::node::Config::new(), Vec::new());
        let broker: Arc<dyn core_broker::Broker> = Arc::new(core_broker::Memory::new(
            None,
            Some(node.weak_presenter()),
            &core_broker::Config::new(),
            Arc::new(core_broker::SystemClock),
        ));
        broker.start().expect("broker");
        node.set_broker(broker.clone());
        node.set_controller(Arc::new(NullController));
        node.start().expect("node");
        runner.node_broker = Some(broker);
        let server = HttpServer::new("127.0.0.1", "0", None, 0).expect("server");

        runner.mount_pusher(&node, &server).expect("Pusher is mounted");

        let addr = support::start(&server);
        let ts = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        let path = "/apps/app/channels/presence-room/users";
        let params = format!("auth_key=key&auth_timestamp={ts}&auth_version=1.0");
        let signature = crate::pusher::Verifier::new("key", "s3cr3t").sign(&format!("GET\n{path}\n{params}"));
        let mut stream = support::connect(addr);
        write!(stream, "GET {path}?{params}&auth_signature={signature} HTTP/1.1\r\nHost: {addr}\r\n\r\n").unwrap();
        let response = support::read_response(&mut stream);
        assert_eq!(200, response.status, "{}", String::from_utf8_lossy(&response.body));

        let mut stream = support::connect(addr);
        write!(stream, "GET {path}?{params}&auth_signature=00 HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut text = String::new();
        let _ = stream.read_to_string(&mut text);
        assert!(text.starts_with("HTTP/1.1 401"), "{text}");
    }

    /// The arguments of a server with Pusher on the Redis at `url`, and the
    /// prefix of its keys, which no other test has.
    fn redis_pusher_args(url: &str) -> (Vec<String>, String) {
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let prefix = format!("cabby_test_{}_{nanos}", std::process::id());
        let args = [
            "cabby",
            "--norpc",
            "--broker=redis",
            "--broadcast_adapter=redis",
            &format!("--redis_url={url}"),
            &format!("--redis_broker_key_prefix={prefix}"),
            "--pusher_app_id=app",
            "--pusher_app_key=key",
            "--pusher_secret=secret",
            // Refused without a connection: an address of this machine.
            "--pusher_webhook_url=http://127.0.0.1:9/",
        ];
        (args.map(str::to_owned).into(), prefix)
    }

    /// D-250: an embedded node with Pusher configured has no Pusher endpoint
    /// and does not join the others. It acknowledges its presence
    /// announcements as a node without Pusher. Needs `CABBY_TEST_REDIS_URL`;
    /// skipped without.
    #[test]
    fn deviation_d250_redis_an_embedded_node_acknowledges_presence() {
        let Some(url) = std::env::var("CABBY_TEST_REDIS_URL").ok().filter(|url| !url.is_empty()) else { return };
        let (args, prefix) = redis_pusher_args(&url);
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        let mut runner = Runner::new(cli_config(&args), null_runner_options()).expect("a runner");
        runner.run_node().expect("the node starts");
        let mut redis = redis::Client::open(url).unwrap().get_connection().unwrap();
        let mut exists = |keys: &[&str]| -> usize {
            let keys: Vec<_> = keys.iter().map(|key| format!("{prefix}:{{s:presence-room}}:{key}")).collect();
            redis::cmd("EXISTS").arg(keys).query(&mut redis).unwrap()
        };
        let broker = runner.node().expect("the node").broker();
        for joins in [true, false] {
            if joins {
                broker.presence_add("presence-room", "session", "42", serde_json::Value::Null).unwrap();
            } else {
                broker.presence_remove("presence-room", "session").unwrap();
            }
            let deadline = std::time::Instant::now() + support::IO_DEADLINE;
            while exists(&["pout", "pdue"]) > 0 {
                assert!(std::time::Instant::now() < deadline, "not acknowledged, a join: {joins}");
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!((usize::from(joins), 0), (exists(&["pinfo"]), exists(&["pmem", "pmev"])));
        }
        for step in runner.shutdownables() {
            step.shutdown().expect("a shutdown step");
        }
    }

    /// D-250: with `--broker=redis`, the REST API of one server counts the
    /// Pusher subscriptions of another. Each has its webhooks ready before it
    /// joins the other (`Cluster::set_events` checks it). Needs
    /// `CABBY_TEST_REDIS_URL`; skipped without.
    #[test]
    fn deviation_d250_redis_servers_share_their_pusher_channels() {
        let Some(url) = std::env::var("CABBY_TEST_REDIS_URL").ok().filter(|url| !url.is_empty()) else { return };
        let ts = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
        let (args, _) = redis_pusher_args(&url);
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        let start = || {
            let mut runner = Runner::new(cli_config(&args), null_runner_options()).expect("a runner");
            let node = runner.build_node(Hosting::Served).expect("the node starts");
            let server = HttpServer::new("127.0.0.1", "0", None, 0).expect("server");
            runner.mount_pusher(&node, &server).expect("Pusher is mounted");
            let addr = support::start(&server);
            (runner, server, addr)
        };
        let [(one, _one_server, one_addr), (two, _two_server, two_addr)] = [start(), start()];
        let channels = |addr| {
            let path = "/apps/app/channels";
            let params =
                format!("auth_key=key&auth_timestamp={}&auth_version=1.0&info=subscription_count", ts.as_secs());
            let signature = crate::pusher::Verifier::new("key", "secret").sign(&format!("GET\n{path}\n{params}"));
            let response = support::get(addr, &format!("{path}?{params}&auth_signature={signature}"));
            assert_eq!(200, response.status);
            String::from_utf8(response.body).expect("UTF-8")
        };
        let wait_for = |addr, expected: &str| {
            let deadline = std::time::Instant::now() + support::IO_DEADLINE;
            while channels(addr) != expected {
                assert!(std::time::Instant::now() < deadline, "{}, want {expected}", channels(addr));
                std::thread::sleep(Duration::from_millis(5));
            }
        };

        let clients = [one_addr, two_addr].map(|addr| {
            let (mut ws, _) = tungstenite::client(format!("ws://{addr}/app/key"), support::connect(addr)).unwrap();
            ws.send(r#"{"event":"pusher:subscribe","data":{"channel":"room"}}"#.into()).unwrap();
            ws
        });
        for addr in [one_addr, two_addr] {
            wait_for(addr, r#"{"channels":{"room":{"subscription_count":2}}}"#);
        }
        // A server that shuts down is no longer counted.
        for step in one.shutdownables() {
            step.shutdown().expect("a shutdown step");
        }
        assert_eq!(r#"{"channels":{"room":{"subscription_count":1}}}"#, channels(two_addr));
        drop(clients);
        wait_for(two_addr, r#"{"channels":{}}"#);
        for step in two.shutdownables() {
            step.shutdown().expect("a shutdown step");
        }
    }

    /// Pins D-060: an ignored configuration file is logged at debug level.
    #[test]
    fn startup_notes_are_logged() {
        let (level, message, attrs) = note_record(&StartupNote::IgnoredConfigFile {
            path: "./anycable.toml".into(),
            used: "/etc/cabby/cabby.toml".into(),
        });
        assert_eq!((level, message.as_str()), (Level::Debug, "configuration file ignored"));
        assert_eq!(
            attrs,
            vec![
                Attr::new("path", LogValue::String("./anycable.toml".into())),
                Attr::new("used", LogValue::String("/etc/cabby/cabby.toml".into())),
                Attr::new("context", LogValue::String("config".into())),
            ]
        );
    }

    /// Pins D-061: a conflict names both variables and never their values.
    #[test]
    fn env_conflicts_are_warnings_without_values() {
        let (level, message, attrs) =
            note_record(&StartupNote::EnvConflict { cabby: "CABBY_SECRET".into(), anycable: "ANYCABLE_SECRET".into() });
        assert_eq!(level, Level::Warn);
        assert_eq!(message, "both CABBY_SECRET and ANYCABLE_SECRET are set; using CABBY_SECRET");
        assert_eq!(attrs, vec![Attr::new("context", LogValue::String("config".into()))]);
    }

    /// Pins D-086: an application secret or a secret base given as `none` is
    /// reported as a warning.
    #[test]
    fn deviation_d086_none_secrets_are_warnings() {
        let context = vec![Attr::new("context", LogValue::String("config".into()))];
        let (level, message, attrs) = note_record(&StartupNote::NoneSecret);
        assert_eq!((level, attrs), (Level::Warn, context.clone()));
        assert_eq!(
            message,
            "the application secret is \"none\": treated as not set, and no other secret is derived from it. \
Remove the setting to silence this warning"
        );
        let (level, message, attrs) = note_record(&StartupNote::NoneSecretBase { section: "rpc" });
        assert_eq!((level, attrs), (Level::Warn, context));
        assert_eq!(
            message,
            "SecretBase is \"none\" in the [rpc] section of the configuration file: treated as not set. Remove the \
key to silence this warning"
        );
    }

    /// Pins D-128: each entry of `allowed_origins` or of the API's `cors_hosts`
    /// that can never match is named in a warning, with the reason.
    #[test]
    fn deviation_d128_entries_that_never_match_are_warnings() {
        let mut c = Config::new();
        assert_eq!(allowed_origins_warnings(&c), Vec::<String>::new());

        c.server.allowed_origins =
            "example.com,https://app.example.com/,https://app.example.com/path, ,FTP://files.example.com".into();
        c.api.cors_hosts = "https://api.example.com,http://exa mple.com".into();
        assert_eq!(
            allowed_origins_warnings(&c),
            vec![
                "allowed_origins entry \"https://app.example.com/path\" never matches and is ignored: it has a path, \
query or fragment. Fix or remove the entry to silence this warning",
                "allowed_origins entry \"FTP://files.example.com\" never matches and is ignored: its scheme is not \
http or https. Fix or remove the entry to silence this warning",
                "api.cors_hosts entry \"http://exa mple.com\" never matches and is ignored: it contains whitespace. \
Fix or remove the entry to silence this warning",
            ]
        );

        c.server.allowed_origins = "*.example.com, http://localhost:3000,https://*.example.com".into();
        c.api.cors_hosts = String::new();
        assert_eq!(allowed_origins_warnings(&c), Vec::<String>::new());
    }

    /// When the WebSocket endpoint accepts every origin (`allowed_origins`
    /// empty, the default, or with a `*` host), one warning at startup says
    /// that pages on any site can open connections with the user's cookies,
    /// and read without them the responses of the HTTP endpoints this
    /// configuration answers them from (D-186), and names the setting; none
    /// when the setting names the allowed origins. In the public mode,
    /// upstream's warning says it instead of a second line.
    #[test]
    fn a_startup_warning_says_when_every_origin_is_allowed() {
        const WEBSOCKET: &str = "allowed_origins allows every origin: pages on any site can open WebSocket \
connections in a user's browser, with the user's cookies";
        const SET: &str = ". Set allowed_origins (--allowed_origins, CABBY_ALLOWED_ORIGINS) to your application's \
origins to silence this warning";
        let warning = |args: &[&str]| access_warning(&cli_config(&[&["cabby"], args].concat()));
        let every_origin = |reads: &str| Some((format!("{WEBSOCKET}{reads}{SET}"), true));

        for every in ["", "--allowed_origins=*", "--allowed_origins=https://*"] {
            let args: &[&str] = if every.is_empty() { &[] } else { &[every] };
            assert_eq!(every_origin(""), warning(args), "{every:?}");
        }
        for limited in ["app.example.com", "https://app.example.com,*.example.com"] {
            assert_eq!(None, warning(&[&format!("--allowed_origins={limited}")]), "{limited:?}");
        }

        let pusher = ["--pusher_app_id=app", "--pusher_app_key=key", "--secret=s3cr3t"];
        for (args, reads) in [
            (&["--sse"][..], ", and read SSE responses, without them"),
            (&["--sse", "--ds"][..], ", and read SSE and Durable Streams responses, without them"),
            (&["--http_broadcast_cors"][..], ", and read HTTP broadcast responses, without them"),
            (&["--http_broadcast_cors", "--broadcast_adapter=redisx"][..], ""),
            (&pusher[..], ""),
            (
                &[&["--http_broadcast_cors", "--broadcast_adapter=redisx"][..], &pusher[..]].concat()[..],
                ", and read Pusher REST API responses, without them",
            ),
            (
                &[&["--sse", "--ds", "--http_broadcast_cors"][..], &pusher[..]].concat()[..],
                ", and read SSE, Durable Streams, HTTP broadcast and Pusher REST API responses, without them",
            ),
        ] {
            assert_eq!(every_origin(reads), warning(args), "{args:?}");
        }
        // The API takes its CORS hosts from its own setting.
        let mut api_cors = cli_config(&["cabby"]);
        api_cors.api.add_cors_headers = true;
        assert_eq!(every_origin(""), access_warning(&api_cors));

        assert_eq!(
            Some((
                format!(
                    "allowed_origins allows every origin: pages on any site can open WebSocket connections and send \
HTTP long polling requests in a user's browser, with the user's cookies, and read HTTP long polling responses, \
without them{SET}"
                ),
                true
            )),
            warning(&["--poll"])
        );

        // Poll path collisions are refused when polling is enabled and ignored when off.
        for args in [
            &["--poll", "--poll_path=/cable"][..],
            &["--poll", "--poll_path=/health"][..],
            &["--poll", "--sse", "--poll_path=/events"][..],
            &["--poll", "--ds", "--poll_path=/ds/stream"][..],
            &["--poll", "--public", "--poll_path=/api/v1"][..],
            &["--poll", "--poll_path=/lp/*"][..],
        ] {
            let c = cli_config(&[&["cabby"], args].concat());
            let res = c.poll.validate().map_err(CliError).and_then(|()| check_poll_path_conflict(&c));
            assert!(res.is_err(), "expected collision error for {args:?}");
        }

        assert_eq!(
            Some((
                "Server is running in the public mode; allowed_origins allows every origin, so pages on any site \
can open WebSocket connections too (set allowed_origins to limit them)"
                    .to_owned(),
                false
            )),
            warning(&["--public"])
        );
        assert_eq!(
            Some(("Server is running in the public mode".to_owned(), false)),
            warning(&["--public", "--allowed_origins=app.example.com"])
        );
    }

    /// The API's startup record says where it is mounted and whether
    /// requests need authorization: at info level when they do (its own
    /// secret, or one derived from `--secret`); at warn level when they
    /// don't, with what anyone who can reach the API can do and the settings
    /// that require authorization.
    #[test]
    fn an_api_without_authorization_is_announced_as_a_warning() {
        let config = |args: &[&str]| cli_config(&[&["cabby", "--host=0.0.0.0", "--api_port=8080"], args].concat());
        let record = |args: &[&str], cors: bool| {
            let mut c = config(args);
            c.api.add_cors_headers = cors;
            api_record(&c)
        };
        assert_eq!(
            (
                Level::Warn,
                "Handle API requests at http://0.0.0.0:8080/api (no authorization): anyone who can reach it can \
broadcast to any stream, disconnect clients and read presence; set --api_secret or --secret to require authorization"
                    .to_owned()
            ),
            record(&[], false)
        );
        assert_eq!(
            (
                Level::Warn,
                "Handle API requests at http://0.0.0.0:8080/api (no authorization, CORS enabled): anyone who can \
reach it can broadcast to any stream, disconnect clients and read presence; set --api_secret or --secret to require \
authorization"
                    .to_owned()
            ),
            record(&[], true)
        );
        for secret in ["--api_secret=s", "--secret=s"] {
            assert_eq!(
                (
                    Level::Info,
                    "Handle API requests at http://0.0.0.0:8080/api (authorization required, CORS enabled)".to_owned()
                ),
                record(&[secret], true),
                "{secret}"
            );
        }
        // On a host of its own; on the main server's port when it has none.
        let mut own_host = config(&[]);
        own_host.api.host = "127.0.0.1".into();
        assert!(api_record(&own_host).1.starts_with("Handle API requests at http://127.0.0.1:8080/api "));
        let main_port = cli_config(&["cabby", "--host=0.0.0.0", "--port=9000", "--public"]);
        assert!(api_record(&main_port).1.starts_with("Handle API requests at http://0.0.0.0:9000/api "));
    }

    #[test]
    fn embedded_nats_credentials_reach_the_server_and_fly_adapters() {
        let mut c = cli_config(&["cabby", "--embed_nats", "--enats_cluster=nats://0.0.0.0:5222", "--secret=appSecret"]);
        let prepared = apply_presets(&mut c, &EnvMap::new()).unwrap();
        assert!(!startup_warnings(&c, &prepared).iter().any(|w| w.message.contains("--enats_cluster")));
        let text = crate::enats::Service::new(&c.embedded_nats).server_config().unwrap();
        assert!(text.contains("  authorization: {"));
        assert!(!text.contains("appSecret"));

        let mut fly = cli_config(&["cabby", "--presets=fly", "--secret=appSecret"]);
        let env = EnvMap::from([("FLY_REGION".into(), "iad".into()), ("FLY_APP_NAME".into(), "demo".into())]);
        apply_presets(&mut fly, &env).unwrap();
        assert!(fly.nats.servers.contains('@'));
        assert_eq!(fly.nats.servers, fly.embedded_nats.service_addr);
        assert_eq!(Some(&fly.nats), fly.nats_pubsub.nats.as_ref());
        assert_eq!(Some(&fly.nats), fly.nats_broadcast.nats.as_ref());
    }

    #[test]
    fn pusher_public_channel_warning_requires_rpc_or_signed_streams() {
        let warns = |c: &Config| {
            startup_warnings(c, &Preparation::default()).iter().any(|w| {
                w.stage == Stage::Start
                    && w.level == Level::Warn
                    && w.message.contains("--pusher_public_channel_prefix")
            })
        };
        let config = |args: &[&str]| {
            cli_config(&[&["cabby", "--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s"], args].concat())
        };
        assert!(!warns(&Config::new()));
        assert!(warns(&config(&[])));
        assert!(!warns(&config(&["--public_streams"])), "public streams already expose every stream name");
        assert!(!warns(&config(&["--pusher_public_channel_prefix=public-"])));
        for flag in ["--public_streams", "--public"] {
            assert!(!warns(&config(&["--norpc", flag])));
        }
        assert!(warns(&config(&["--norpc", "--secret=s"])));
        assert!(!warns(&config(&["--norpc", "--secret=s", "--no_pubsub_channel"])));
        assert!(warns(&config(&["--norpc", "--turbo_streams", "--turbo_streams_secret=s"])));
    }

    /// Pins D-081: TLS without verification (turned off, D-138), and TLS asked
    /// for but not used, are reported.
    #[test]
    fn deviation_d081_redis_tls_settings_are_reported() {
        let warning = |url: &str, sentinels: &str| {
            let mut c = Config::new();
            c.redis.url = url.to_owned();
            c.redis.sentinels = sentinels.to_owned();
            c.redis.tls_verify = false;
            redis_tls_warnings(&c).join("\n")
        };
        assert_eq!("", warning("redis://redis", ""));
        assert!(warning("valkeys://redis", "").contains("set --redis_tls_verify=true"));
        assert!(warning("REDISS://redis", "").contains("set --redis_tls_verify=true"));
        assert!(warning("rediss://master", "redis://sentinel").contains("set --redis_tls_verify=true"));
        assert!(warning("redis://a,rediss://b", "").contains("first URL of --redis_url"));
    }

    /// Pins D-138: TLS connections verify by default, so the warning that a
    /// certificate is not verified appears only when verification is turned
    /// off, in `[redis]` (`--redis_tls_verify=false`) or in the Redis section
    /// of an adapter in use (`[redis_pubsub.Redis]`, `[redis_stream_broadcast.redis]`,
    /// `[redis_pubsub_broadcast.redis]` in a configuration file), which names it.
    #[test]
    fn deviation_d138_unverified_tls_is_reported_when_turned_off() {
        const MAIN: &str =
            "Redis server TLS certificate is not verified; set --redis_tls_verify=true to enable verification";
        let config = |url: &str, sentinels: &str| {
            let mut c = Config::new();
            c.redis.url = url.to_owned();
            c.redis.sentinels = sentinels.to_owned();
            c
        };
        for (url, sentinels) in
            [("rediss://redis:6380", ""), ("valkeys://a,valkeys://b", ""), ("redis://m", "rediss://s")]
        {
            let mut c = config(url, sentinels);
            assert_eq!(Vec::<String>::new(), redis_tls_warnings(&c), "{url} {sentinels}");
            c.redis.tls_verify = false;
            assert_eq!(vec![MAIN.to_owned()], redis_tls_warnings(&c), "{url} {sentinels}");
        }

        // An adapter's own section (read from a file) is reported when that
        // adapter is in use and its section turns verification off.
        let adapter = |pubsub: &str, broadcast: &[&str], file: &str| {
            let mut c = config("rediss://redis:6380", "");
            let unknown = cabby_core::toml_config::decode(&mut c, file).unwrap();
            assert!(unknown.is_empty(), "{unknown:?}");
            c.pubsub_adapter = pubsub.to_owned();
            c.broadcast_adapters = broadcast.iter().map(|a| (*a).to_owned()).collect();
            redis_tls_warnings(&c)
        };
        let off = "url = \"rediss://other:6380\"\ntls_verify = false\n";
        assert_eq!(
            vec![
                "Redis server TLS certificate is not verified for Redis pub/sub; set tls_verify = true in [redis_pubsub.Redis] to enable verification"
                    .to_owned()
            ],
            adapter("redis", &["http"], &format!("[redis_pubsub.Redis]\n{off}"))
        );
        assert_eq!(
            vec![
                "Redis server TLS certificate is not verified for the redisx broadcaster; set tls_verify = true in [redis_stream_broadcast.redis] to enable verification"
                    .to_owned()
            ],
            adapter("", &["redisx"], &format!("[redis_stream_broadcast.redis]\n{off}"))
        );
        assert_eq!(
            vec![
                "Redis server TLS certificate is not verified for the redis broadcaster; set tls_verify = true in [redis_pubsub_broadcast.redis] to enable verification"
                    .to_owned()
            ],
            adapter("", &["redis"], &format!("[redis_pubsub_broadcast.redis]\n{off}"))
        );
        // Not in use, plain, or verified: nothing.
        assert!(adapter("", &["http"], &format!("[redis_pubsub.Redis]\n{off}")).is_empty());
        assert!(
            adapter("redis", &["http"], "[redis_pubsub.Redis]\nurl = \"redis://other:6379\"\ntls_verify = false\n")
                .is_empty()
        );
        assert!(
            adapter("redis", &["redis", "redisx"], "[redis_pubsub.Redis]\nurl = \"rediss://other:6380\"\n").is_empty()
        );
    }

    /// Pins D-223: TLS left unverified by the URL's `skip_verify` is
    /// reported, naming the URL's setting (and `tls_verify` too when it is
    /// off as well).
    #[test]
    fn deviation_d223_skip_verify_in_the_url_is_reported() {
        let mut c = Config::new();
        c.redis.url = "rediss://redis:6380?skip_verify=true".to_owned();
        assert_eq!(
            vec![
                "Redis server TLS certificate is not verified; remove skip_verify from the Redis URL to enable verification"
                    .to_owned()
            ],
            redis_tls_warnings(&c)
        );
        c.redis.tls_verify = false;
        assert_eq!(
            vec![
                "Redis server TLS certificate is not verified; set --redis_tls_verify=true and remove skip_verify from the Redis URL to enable verification"
                    .to_owned()
            ],
            redis_tls_warnings(&c),
            "both settings named"
        );

        let mut c = Config::new();
        c.redis.url = "redis://mymaster".to_owned();
        c.redis.sentinels = "rediss://s1:26379?skip_verify=true".to_owned();
        assert_eq!(
            vec![
                "Redis server TLS certificate is not verified; remove skip_verify from the first of --redis_sentinels to enable verification"
                    .to_owned()
            ],
            redis_tls_warnings(&c)
        );

        for (section, key) in [
            ("url = \"rediss://other:6380?skip_verify=true\"", "url"),
            ("url = \"rediss://mymaster?skip_verify=true\"\nsentinels = \"redis://s1:26379\"", "url"),
            ("url = \"redis://mymaster\"\nsentinels = \"rediss://s1:26379?skip_verify=true\"", "sentinels"),
        ] {
            let mut c = Config::new();
            c.pubsub_adapter = "redis".to_owned();
            let file = format!("[redis_pubsub.Redis]\n{section}\n");
            assert!(cabby_core::toml_config::decode(&mut c, &file).unwrap().is_empty());
            assert_eq!(
                vec![format!(
                    "Redis server TLS certificate is not verified for Redis pub/sub; remove skip_verify from {key} in [redis_pubsub.Redis] to enable verification"
                )],
                redis_tls_warnings(&c)
            );
            assert!(
                cabby_core::toml_config::decode(&mut c, "[redis_pubsub.Redis]\ntls_verify = false\n")
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                vec![format!(
                    "Redis server TLS certificate is not verified for Redis pub/sub; set tls_verify = true and remove skip_verify from {key} in [redis_pubsub.Redis] to enable verification"
                )],
                redis_tls_warnings(&c),
                "both settings named"
            );
        }
    }

    /// Pins D-115: a master over TLS with plain Sentinel connections is
    /// reported once at startup, at info level, naming `--redis_sentinel_tls`.
    #[test]
    fn deviation_d115_master_only_tls_is_reported() {
        let note = |url: &str, sentinels: &str, sentinel_tls: bool, verify: bool| {
            let mut c = Config::new();
            c.redis.url = url.to_owned();
            c.redis.sentinels = sentinels.to_owned();
            c.redis.sentinel_tls = sentinel_tls;
            c.redis.tls_verify = verify;
            redis_sentinel_tls_note(&c)
        };
        let listed = "Redis Sentinel connections do not use TLS; rediss:// in --redis_sentinels applies to the master only (set --redis_sentinel_tls=true to use TLS with the Sentinel nodes)";
        let implicit = "Redis Sentinel connections do not use TLS; rediss:// in --redis_url applies to the master only (set --redis_sentinel_tls=true to use TLS with the Sentinel nodes)";
        for verify in [false, true] {
            assert_eq!(
                Some((Level::Info, listed)),
                note("redis://mymaster", "rediss://s1:26379,rediss://s2:26379", false, verify)
            );
            assert_eq!(Some((Level::Info, listed)), note("redis://mymaster", "valkeys://s1:26379", false, verify));
            assert_eq!(Some((Level::Info, implicit)), note("rediss://s1:26379?master_set=mymaster", "", false, verify));
            assert_eq!(None, note("redis://mymaster", "rediss://s1:26379", true, verify));
            assert_eq!(None, note("rediss://s1:26379?master_set=mymaster", "", true, verify));
            assert_eq!(None, note("redis://mymaster", "redis://s1:26379", false, verify));
            assert_eq!(None, note("redis://mymaster", "redis://s1:26379", true, verify));
            assert_eq!(Some((Level::Info, implicit)), note("rediss://mymaster", "redis://s1:26379", false, verify));
            assert_eq!(None, note("valkeys://mymaster", "redis://s1:26379", true, verify));
            assert_eq!(None, note("rediss://redis:6379", "", false, verify));
        }
    }

    /// A Redis URL without a Redis broadcast adapter is reported once: the
    /// release image defaults to HTTP-only broadcasts.
    #[test]
    fn redis_without_a_redis_broadcast_adapter_is_reported() {
        let config = |url: &str, adapters: &[&str]| {
            let mut c = Config::new();
            c.redis.url = url.to_owned();
            c.broadcast_adapters = adapters.iter().map(|a| (*a).to_owned()).collect();
            c
        };
        let default_url = Config::new().redis.url;
        assert_eq!(redis_broadcast_warning(&config(&default_url, &["http"])), None);
        assert_eq!(redis_broadcast_warning(&config("redis://redis:6379", &["http", "redis"])), None);
        assert_eq!(redis_broadcast_warning(&config("redis://redis:6379", &["redisx"])), None);
        let mut redis_broker = config(&default_url, &["http"]);
        redis_broker.broker.adapter = "redis".to_owned();
        assert_eq!(
            redis_broadcast_warning(&redis_broker).as_deref(),
            Some(
                "broadcasts are HTTP only; the Redis broker does not read broadcasts from Redis (set CABBY_BROADCAST_ADAPTER to add redisx)"
            ),
            "Pins D-069"
        );
        redis_broker.broadcast_adapters = vec!["http".to_owned(), "redisx".to_owned()];
        assert_eq!(redis_broadcast_warning(&redis_broker), None);
        assert_eq!(
            redis_broadcast_warning(&config("redis://redis:6379", &["http"])).as_deref(),
            Some(
                "Redis is configured but broadcasts are HTTP only; set CABBY_BROADCAST_ADAPTER to add redis or redisx"
            )
        );
        assert_eq!(
            redis_broadcast_warning(&config("redis://redis:6379", &["http", "nats"])).as_deref(),
            Some(
                "Redis is configured but broadcasts are http,nats only; set CABBY_BROADCAST_ADAPTER to add redis or redisx"
            )
        );
    }

    /// With the Redis broker on a key prefix of its own and Redis pub/sub
    /// without a channel prefix, the server says that the key prefix doesn't
    /// separate pub/sub; not with the default key prefix, with a channel
    /// prefix, or with another broker or pub/sub.
    #[test]
    fn a_key_prefix_without_a_channel_prefix_is_reported() {
        let config = |broker: &str, pubsub: &str, key_prefix: &str, channel_prefix: &str| {
            let mut c = Config::new();
            c.broker.adapter = broker.to_owned();
            c.pubsub_adapter = pubsub.to_owned();
            c.redis_broker.key_prefix = key_prefix.to_owned();
            c.redis_pubsub.channel_prefix = channel_prefix.to_owned();
            c
        };
        assert_eq!(
            redis_channel_prefix_warning(&config("redis", "redis", "staging", "")),
            Some(
                "the Redis broker's key prefix separates this application's keys, not its Redis pub/sub channels; to share one Redis with another application, set --redis_pubsub_channel_prefix on every server of this application"
            )
        );
        assert_eq!(
            redis_channel_prefix_warning(&config("redis", "redis", "__cabby__", "")),
            None,
            "default key prefix"
        );
        assert_eq!(redis_channel_prefix_warning(&config("redis", "redis", "staging", "staging")), None);
        assert_eq!(redis_channel_prefix_warning(&config("redis", "nats", "staging", "")), None, "NATS pub/sub");
        assert_eq!(redis_channel_prefix_warning(&config("memory", "redis", "staging", "")), None, "another broker");
    }

    /// Pins D-202: a `stream_stall_timeout` from 1 to 4 seconds and a
    /// negative one are warned about at start-up; 0 (no limit) and 5 or more
    /// are not, unless the sessions have no pending limit, there is no
    /// `stream_stall_timeout` and SSE or Durable Streams are on.
    #[test]
    fn deviation_d202_stream_stall_timeout_warnings() {
        let with = |seconds: i64, max_pending_size: u64, (sse, ds): (bool, bool)| {
            let mut c = Config::new();
            c.server.stream_stall_timeout = seconds;
            c.ws.max_pending_size = max_pending_size;
            (c.sse.enabled, c.ds.enabled) = (sse, ds);
            stream_stall_timeout_warnings(&c)
        };
        let warnings = |seconds: i64, max_pending_size: u64| with(seconds, max_pending_size, (true, false));
        let pending = crate::ws::DEFAULT_MAX_PENDING_SIZE;
        assert_eq!(
            warnings(2, pending),
            [
                "stream_stall_timeout is 2s: SSE and Durable Streams clients that take no bytes for 2s, as clients that read slowly do between reads, are closed as slow clients; use 5 seconds or more"
            ]
        );
        assert_eq!(1, warnings(4, pending).len());
        assert_eq!(warnings(-1, pending), ["stream_stall_timeout is -1: a negative value is no limit"]);
        for quiet in [0, 5, 60] {
            assert!(warnings(quiet, pending).is_empty(), "{quiet}");
        }
        let unbounded = "ws_max_pending_size is 0 and stream_stall_timeout is no limit: SSE and Durable Streams clients that take no bytes for 15s while data waits for them are closed as slow clients, so that what waits stays bounded";
        assert_eq!(warnings(0, 0), [unbounded]);
        assert_eq!(warnings(-1, 0), ["stream_stall_timeout is -1: a negative value is no limit", unbounded]);
        assert!(warnings(30, 0).is_empty());
        assert_eq!(with(0, 0, (false, true)), [unbounded], "Durable Streams on");
        assert!(with(0, 0, (false, false)).is_empty(), "neither SSE nor Durable Streams on");
    }

    /// Pins D-069: with a broker that keeps history, broadcasts through the
    /// legacy `redis` and `nats` adapters are delivered live only (as
    /// upstream), which the server says at startup.
    #[test]
    fn live_only_broadcast_adapters_with_a_history_broker_are_reported() {
        let config = |broker: &str, adapters: &[&str]| {
            let mut c = Config::new();
            c.broker.adapter = broker.to_owned();
            c.broadcast_adapters = adapters.iter().map(|a| (*a).to_owned()).collect();
            c
        };
        assert_eq!(live_only_broadcast_warning(&config("", &["http", "redis"])), None, "no history");
        assert_eq!(live_only_broadcast_warning(&config("none", &["redis"])), None);
        assert_eq!(live_only_broadcast_warning(&config("memory", &["http", "redisx"])), None);
        assert_eq!(
            live_only_broadcast_warning(&config("memory", &["http", "redis"])).as_deref(),
            Some(
                "broadcasts through the redis adapter are delivered live and not stored in history; use http or redisx to keep history"
            )
        );
        for broker in ["sqlite", "nats", "redis", "postgres"] {
            assert!(live_only_broadcast_warning(&config(broker, &["redis"])).is_some(), "{broker}");
        }
        // The Postgres outbox goes through the broker (D-070).
        assert_eq!(live_only_broadcast_warning(&config("postgres", &["http", "postgres"])), None);
        assert_eq!(live_only_broadcast_warning(&config("memory", &["postgres"])), None);
        assert_eq!(
            live_only_broadcast_warning(&config("nats", &["http", "redis", "nats"])).as_deref(),
            Some(
                "broadcasts through the redis and nats adapters are delivered live and not stored in history; use http or redisx to keep history"
            )
        );
    }

    /// Pins D-069: the live-only warning is for broadcast adapters the user
    /// chose; the default list and a preset's list log it at debug level.
    #[test]
    fn live_only_warnings_are_for_chosen_broadcast_adapters() {
        let mut c = Config::new();
        assert!(!broadcast_adapters_set(&c), "the default list");
        c.broadcast_adapters = vec!["http".to_owned(), "redis".to_owned(), "nats".to_owned()];
        assert!(broadcast_adapters_set(&c));
        assert_eq!(Level::Warn, live_only_level(true));
        assert_eq!(Level::Debug, live_only_level(false));
    }

    /// Each startup warning, for a configuration that has it, comes from
    /// [`startup_warnings`] at warn level.
    #[test]
    fn every_startup_warning_comes_from_startup_warnings() {
        for (config, prepared, expected) in startup_warning_cases() {
            let found = startup_warnings(&config, &prepared);
            assert!(
                found.iter().any(|w| w.level == Level::Warn && w.message.contains(expected)),
                "{expected}: {found:?}"
            );
        }
    }

    /// The records keep their levels and attributes: the live-only warning
    /// is at debug level for the default adapters, the Sentinel TLS note at
    /// info level, and a warning from the configuration carries
    /// `context=config`.
    #[test]
    fn startup_records_keep_their_levels_and_attributes() {
        let records = |args: &[&str], prepared: Preparation| startup_warnings(&cli_config(args), &prepared);
        let live_only = |prepared| {
            records(&["cabby", "--broker=memory", "--broadcast_adapter=http,redis"], prepared)
                .into_iter()
                .find(|w| w.message.contains("delivered live"))
                .map(|w| w.level)
        };
        assert_eq!(Some(Level::Debug), live_only(Preparation::default()));
        assert_eq!(
            Some(Level::Warn),
            live_only(Preparation { broadcast_adapters_set: true, ..Preparation::default() })
        );
        let note = records(&["cabby", "--redis_url=rediss://s1:26379?master_set=mymaster"], Preparation::default())
            .into_iter()
            .find(|w| w.message.starts_with("Redis Sentinel connections do not use TLS"))
            .expect("the Sentinel TLS note");
        assert_eq!((note.level, note.stage, note.attrs), (Level::Info, Stage::Start, vec![]));
        let stall = records(&["cabby", "--stream_stall_timeout=-1"], Preparation::default())
            .into_iter()
            .find(|w| w.message.starts_with("stream_stall_timeout is -1"))
            .expect("the stall warning");
        assert_eq!(stall.attrs, vec![Attr::new("context", LogValue::String("config".into()))]);
        let skipped =
            startup_warnings(&Config::new(), &Preparation { embedded_nats_skipped: true, ..Preparation::default() });
        assert_eq!(skipped[0].stage, Stage::Presets);

        // The records of the components, which log them themselves, with
        // their attributes; the endpoints' at info level with a secret.
        let attrs = |pairs: &[(&'static str, &str)]| {
            pairs.iter().map(|&(k, v)| Attr::new(k, LogValue::String(v.into()))).collect::<Vec<_>>()
        };
        let find = |args: &[&str], start: &str| {
            let found = records(&[&["cabby"], args].concat(), Preparation::default());
            found.into_iter().find(|w| w.message.starts_with(start)).map(|w| (w.level, w.stage, w.attrs))
        };
        let broadcast = attrs(&[("context", "broadcast"), ("provider", "http")]);
        assert_eq!(
            Some((Level::Warn, Stage::Component, broadcast.clone())),
            find(&["--broadcast_adapter=http"], "Accept broadcast requests")
        );
        assert_eq!(
            Some((Level::Info, Stage::Component, broadcast)),
            find(&["--broadcast_adapter=http", "--broadcast_key=k"], "Accept broadcast requests")
        );
        let api = attrs(&[("context", "api")]);
        assert_eq!(Some((Level::Warn, Stage::Api, api.clone())), find(&["--api_port=8091"], "Handle API requests"));
        assert_eq!(Some((Level::Info, Stage::Api, api)), find(&["--secret=s"], "Handle API requests"));
        assert_eq!(None, find(&[], "Handle API requests"), "no API without a port, a secret or the public mode");
        assert_eq!(
            Some((Level::Warn, Stage::Component, vec![])),
            find(&["--rpc_concurrency=0"], crate::rpc::CONCURRENCY_REVERTED)
        );
        assert_eq!(None, find(&["--rpc_concurrency=0", "--rpc_impl=none"], crate::rpc::CONCURRENCY_REVERTED));
        assert_eq!(
            Some((Level::Warn, Stage::Component, attrs(&[("context", "ws")]))),
            find(&["--enable_ws_compression"], crate::ws::COMPRESSION_NOT_SUPPORTED)
        );
    }
}
