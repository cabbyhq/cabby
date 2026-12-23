//! Adapters between the components' interfaces and the runner's views of them
//! (`cli::{Broker, Subscriber, Broadcaster, BroadcastHandler, Shutdownable}`),
//! plus the synchronous node view of the asynchronous RPC controller.

use std::fmt::Display;
use std::future::Future;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use cabby_core::broadcast::{self as core_broadcast, BroadcastError};
use cabby_core::broker::{self as core_broker, BrokerError, Cacheable, PresenceInfoOptions};
use cabby_core::common::{
    CommandResult, ConnectResult, Controller, ControllerError, Outcome, PresenceEvent, PresenceInfo,
    RemoteCommandMessage, SessionEnv, StreamMessage,
};
use cabby_core::pubsub::{self as core_pubsub, PubSubError};
use serde_json::Value;
use tokio::runtime::{Handle, RuntimeFlavor};

use super::{BroadcastHandler, Broadcaster, Broker, CliError, Shutdownable, Subscriber};
use crate::node::Node;
use crate::rpc::{self, Context};

/// What the runner waits for: `Ok` to stop, `Err` when a component failed.
pub(super) type Events = Sender<Result<(), CliError>>;

/// Runs `fut` to completion on `handle` from synchronous code, wherever that
/// code runs (a plain thread, a Tokio worker, or a current-thread runtime).
pub(crate) fn block_on<F>(handle: &Handle, fut: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    match Handle::try_current() {
        Err(_) => handle.block_on(fut),
        Ok(current) if current.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(fut))
        }
        Ok(_) => std::thread::scope(|s| s.spawn(|| handle.block_on(fut)).join().expect("a blocking runtime call")),
    }
}

/// A channel whose errors are forwarded to the runner (components report
/// failures after start through their own typed channel). The forwarding
/// thread exits once the component drops its sender.
pub(super) fn forward_errors<E: Display + Send + 'static>(events: &Events, what: &'static str) -> Sender<E> {
    forward_errors_with(events, move |e| format!("{what}: {e}"))
}

/// [`forward_errors`] with the component's error text as is (upstream sends
/// the error itself to the runner's error channel).
pub(super) fn forward_errors_verbatim<E: Display + Send + 'static>(events: &Events) -> Sender<E> {
    forward_errors_with(events, |e: E| e.to_string())
}

fn forward_errors_with<E: Display + Send + 'static>(
    events: &Events,
    text: impl FnOnce(E) -> String + Send + 'static,
) -> Sender<E> {
    let (tx, rx) = mpsc::channel::<E>();
    let events = events.clone();
    let spawned = std::thread::Builder::new().name("cabby-errors".into()).spawn(move || {
        if let Ok(e) = rx.recv() {
            let _ = events.send(Err(CliError(text(e))));
        }
    });
    drop(spawned);
    tx
}

// --- Shutdown context ---------------------------------------------------------

/// The context shutdownables run with (upstream passes the signal handler's
/// `ctx`): set when a shutdown starts; otherwise a fresh deadline of the
/// configured shutdown timeout.
#[derive(Clone)]
pub(super) struct ShutdownContext {
    current: Arc<Mutex<Option<Context>>>,
    timeout: Duration,
}

impl ShutdownContext {
    pub(super) fn new(timeout: Duration) -> Self {
        Self { current: Arc::default(), timeout }
    }

    pub(super) fn set(&self, ctx: Context) {
        *self.current.lock().unwrap_or_else(PoisonError::into_inner) = Some(ctx);
    }

    pub(super) fn get(&self) -> Context {
        let current = self.current.lock().unwrap_or_else(PoisonError::into_inner).clone();
        current.unwrap_or_else(|| Context { deadline: Some(deadline_after(self.timeout)), ..Context::default() })
    }
}

/// The shutdown deadline `timeout` from now. A timeout too long for the clock
/// (`--shutdown_timeout` can be `i64::MAX` seconds) is never reached in
/// practice: the deadline is about 136 years away.
pub(super) fn deadline_after(timeout: Duration) -> Instant {
    Instant::from_std(crate::node::deadline_after(timeout))
}

/// Time left until the context's deadline (zero when done).
pub(super) fn remaining(ctx: &Context) -> Duration {
    if ctx.cancel.is_cancelled() {
        return Duration::ZERO;
    }
    ctx.deadline.map_or(Duration::from_secs(3600), |d| d.saturating_duration_since(Instant::now()))
}

/// Runs a server's graceful shutdown (`shutdown`, given the time left in
/// `ctx`) on `runtime`, and returns as soon as `ctx` is cancelled (a second
/// signal), as Go's `http.Server.Shutdown(ctx)` does. The shutdown is polled
/// first, so the server stops accepting connections even then.
pub(super) fn shut_down_server<F, E>(
    runtime: &Handle,
    ctx: &ShutdownContext,
    shutdown: impl FnOnce(Duration) -> F,
) -> Result<(), CliError>
where
    F: Future<Output = Result<(), E>> + Send,
    E: Display,
{
    let ctx = ctx.get();
    let stop = shutdown(remaining(&ctx));
    block_on(runtime, async move {
        tokio::select! {
            biased;
            result = stop => result.map_err(|e| CliError(e.to_string())),
            () = ctx.cancel.cancelled() => Err(CliError("context canceled".into())),
        }
    })
}

/// A named shutdown step (upstream `Shutdownable` implementations).
pub(super) struct ShutdownFn<F>(pub(super) F);

impl<F: Fn() -> Result<(), CliError> + Send + Sync> Shutdownable for ShutdownFn<F> {
    fn shutdown(&self) -> Result<(), CliError> {
        (self.0)()
    }
}

// --- Node as a handler --------------------------------------------------------

/// The node as the broadcast handler of broadcasters and the API.
pub(super) struct NodeHandler(pub(super) Arc<Node>);

impl BroadcastHandler for NodeHandler {
    fn handle_broadcast(&self, json: &[u8]) -> Result<(), CliError> {
        self.0.handle_broadcast(json).map_err(|e| CliError(e.0))
    }

    fn handle_pubsub(&self, json: &[u8]) {
        self.0.handle_pub_sub(json);
    }
}

impl core_broadcast::Handler for NodeHandler {
    fn handle_broadcast(&self, json: &[u8]) -> Result<(), BroadcastError> {
        self.0.handle_broadcast(json).map_err(|e| BroadcastError(e.0))
    }

    fn handle_pubsub(&self, json: &[u8]) {
        self.0.handle_pub_sub(json);
    }

    fn handle_acknowledged(&self, json: &[u8]) -> Result<(), core_broadcast::Undelivered> {
        self.0.handle_acknowledged_broadcast(json)
    }
}

impl crate::api::BroadcastHandler for NodeHandler {
    fn handle_broadcast(&self, payload: &[u8]) -> Result<(), crate::api::ApiError> {
        self.0.handle_broadcast(payload).map_err(|e| crate::api::ApiError { message: e.0 })
    }

    fn handle_pubsub(&self, payload: &[u8]) {
        self.0.handle_pub_sub(payload);
    }

    fn handle_acknowledged(&self, payload: &[u8]) -> Result<(), core_broadcast::Undelivered> {
        self.0.handle_acknowledged_broadcast(payload)
    }
}

// --- Subscribers --------------------------------------------------------------

/// A pub/sub subscriber (core interface) as the runner sees it, and as the
/// broadcaster brokers publish through.
pub(super) struct CoreSubscriber {
    pub(super) inner: Arc<dyn core_pubsub::Subscriber>,
    pub(super) events: Events,
}

impl Shutdownable for CoreSubscriber {
    fn shutdown(&self) -> Result<(), CliError> {
        self.inner.shutdown().map_err(|e| CliError(e.0))
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), CliError> {
        self.inner.shutdown_within(remaining).map_err(|e| CliError(e.0))
    }
}

impl Subscriber for CoreSubscriber {
    fn start(&self) -> Result<(), CliError> {
        let done = forward_errors::<PubSubError>(&self.events, "pub/sub failed");
        self.inner.start(done).map_err(|e| CliError(e.0))
    }

    fn broadcast(&self, msg: &StreamMessage) {
        self.inner.broadcast(msg);
    }

    fn broadcast_command(&self, msg: &RemoteCommandMessage) {
        self.inner.broadcast_command(msg);
    }

    fn subscribe(&self, stream: &str) {
        self.inner.subscribe(stream);
    }

    fn unsubscribe(&self, stream: &str) {
        self.inner.unsubscribe(stream);
    }

    fn is_multi_node(&self) -> bool {
        self.inner.is_multi_node()
    }

    fn stream_refusal(&self, stream: &str) -> Option<&'static str> {
        self.inner.stream_refusal(stream)
    }
}

/// A runner subscriber as the broadcaster brokers publish through (upstream
/// passes the `pubsub.Subscriber` where a `broker.Broadcaster` is expected).
pub(super) struct SubscriberBroadcaster(pub(super) Arc<dyn Subscriber>);

impl core_broker::Broadcaster for SubscriberBroadcaster {
    fn broadcast(&self, msg: &StreamMessage) {
        self.0.broadcast(msg);
    }

    fn broadcast_command(&self, msg: &RemoteCommandMessage) {
        self.0.broadcast_command(msg);
    }

    fn subscribe(&self, stream: &str) {
        self.0.subscribe(stream);
    }

    fn unsubscribe(&self, stream: &str) {
        self.0.unsubscribe(stream);
    }

    fn stream_refusal(&self, stream: &str) -> Option<&'static str> {
        self.0.stream_refusal(stream)
    }
}

// --- Brokers ------------------------------------------------------------------

/// A broker (core interface) as the runner sees it.
pub(super) struct CoreBroker(pub(super) Arc<dyn core_broker::Broker>);

impl Shutdownable for CoreBroker {
    fn shutdown(&self) -> Result<(), CliError> {
        self.0.shutdown().map_err(|e| CliError(e.message))
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), CliError> {
        self.0.shutdown_within(remaining).map_err(|e| CliError(e.message))
    }
}

impl Broker for CoreBroker {
    fn start(&self) -> Result<(), CliError> {
        self.0.start().map_err(|e| CliError(e.message))
    }

    fn announce(&self) -> String {
        self.0.announce()
    }

    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), CliError> {
        self.0.handle_broadcast(msg).map_err(|e| CliError(e.message))
    }

    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), CliError> {
        self.0.handle_command(msg).map_err(|e| CliError(e.message))
    }
}

/// A broker given as the runner's view only (a custom broker factory) as the
/// node sees it: publications go to it; everything else behaves like the
/// legacy broker over the subscriber (no history, presence or session cache).
pub(super) struct NodeBroker {
    pub(super) broker: Arc<dyn Broker>,
    pub(super) legacy: core_broker::Legacy,
}

fn broker_error(e: CliError) -> BrokerError {
    BrokerError { message: e.0 }
}

impl core_broker::Broker for NodeBroker {
    fn start(&self) -> Result<(), BrokerError> {
        self.broker.start().map_err(broker_error)
    }
    fn shutdown(&self) -> Result<(), BrokerError> {
        self.broker.shutdown().map_err(broker_error)
    }
    fn announce(&self) -> String {
        self.broker.announce()
    }
    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        self.broker.handle_broadcast(msg).map_err(broker_error)
    }
    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        self.broker.handle_command(msg).map_err(broker_error)
    }
    fn subscribe(&self, stream: &str) -> String {
        self.legacy.subscribe(stream)
    }
    fn unsubscribe(&self, stream: &str) -> String {
        self.legacy.unsubscribe(stream)
    }
    fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        self.legacy.history_from(stream, epoch, offset)
    }
    fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        self.legacy.history_since(stream, ts)
    }
    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
        self.legacy.commit_session(sid, session)
    }
    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        self.legacy.restore_session(sid)
    }
    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        self.legacy.take_session(sid, take)
    }
    fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
        self.legacy.touch_session(sid)
    }
    fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
        self.legacy.delete_session(sid)
    }
    fn supports_presence(&self) -> bool {
        self.legacy.supports_presence()
    }
    fn presence_add(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.legacy.presence_add(stream, sid, pid, info)
    }
    fn presence_remove(&self, stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        self.legacy.presence_remove(stream, sid)
    }
    fn presence_replace(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.legacy.presence_replace(stream, sid, pid, info)
    }
    fn presence_info(&self, stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        self.legacy.presence_info(stream, opts)
    }
    fn touch_presence(&self, sid: &str) -> Result<(), BrokerError> {
        self.legacy.touch_presence(sid)
    }
    fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        self.legacy.peak(stream)
    }
    fn latest_message(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        self.legacy.latest_message(stream)
    }
    fn stream_incarnation(&self, stream: &str) -> Result<Option<i128>, BrokerError> {
        self.legacy.stream_incarnation(stream)
    }
}

// --- Broadcasters -------------------------------------------------------------

/// A broadcaster (core interface) as the runner sees it.
pub(super) struct CoreBroadcaster {
    pub(super) inner: Arc<dyn core_broadcast::Broadcaster>,
    pub(super) events: Events,
    /// The HTTP broadcast endpoint (see [`Broadcaster::is_http_endpoint`]).
    pub(super) http_endpoint: bool,
}

impl Shutdownable for CoreBroadcaster {
    fn shutdown(&self) -> Result<(), CliError> {
        self.inner.shutdown().map_err(|e| CliError(e.0))
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), CliError> {
        self.inner.shutdown_within(remaining).map_err(|e| CliError(e.0))
    }
}

impl Broadcaster for CoreBroadcaster {
    fn start(&self) -> Result<(), CliError> {
        let done = forward_errors::<BroadcastError>(&self.events, "broadcaster failed");
        self.inner.start(done).map_err(|e| CliError(e.0))
    }

    fn is_fanout(&self) -> bool {
        self.inner.is_fanout()
    }

    fn is_http_endpoint(&self) -> bool {
        self.http_endpoint
    }
}

// --- RPC controller -----------------------------------------------------------

/// The RPC controller (asynchronous) as the node's synchronous controller: each
/// call blocks the calling thread (a command pool thread) until the RPC
/// completes on the runtime. The thread gives its command pool seat up while it
/// waits ([`crate::node::blocking`]), so other sessions' commands never queue
/// behind RPC calls, and session calls carry the session's close signal
/// ([`crate::node::call_context`]): a session that closes cancels its pending or
/// in-flight call (upstream passes `s.closeCtx`).
pub(super) struct RpcController {
    inner: rpc::Controller,
    runtime: Handle,
}

impl RpcController {
    pub(super) fn new(inner: rpc::Controller, runtime: Handle) -> Self {
        Self { inner, runtime }
    }
}

fn controller_error(e: rpc::RpcError) -> ControllerError {
    ControllerError::new(e.to_string())
}

fn outcome<T>(o: rpc::RpcOutcome<T>) -> Outcome<T> {
    Outcome { result: o.result, error: o.error.map(controller_error) }
}

fn env_or_default(env: Option<&SessionEnv>) -> &SessionEnv {
    static EMPTY: OnceLock<SessionEnv> = OnceLock::new();
    env.unwrap_or_else(|| EMPTY.get_or_init(SessionEnv::default))
}

/// The context of a session call: cancelled when the session closes.
fn session_context() -> Context {
    Context { cancel: crate::node::call_context::close_context().unwrap_or_default(), ..Context::default() }
}

impl RpcController {
    /// Runs an RPC call to completion with the command pool seat given up.
    fn call<F>(&self, fut: F) -> F::Output
    where
        F: Future + Send,
        F::Output: Send,
    {
        crate::node::blocking(|| block_on(&self.runtime, fut))
    }
}

impl Controller for RpcController {
    fn start(&self) -> Result<(), ControllerError> {
        let _guard = self.runtime.enter();
        self.inner.start().map_err(controller_error)
    }

    fn shutdown(&self) -> Result<(), ControllerError> {
        block_on(&self.runtime, self.inner.shutdown()).map_err(controller_error)
    }

    fn authenticate(&self, sid: &str, env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        let env = env_or_default(env);
        outcome(self.call(self.inner.authenticate(&session_context(), sid, env)))
    }

    fn subscribe(&self, sid: &str, env: Option<&SessionEnv>, ids: &str, channel: &str) -> Outcome<CommandResult> {
        let env = env_or_default(env);
        outcome(self.call(self.inner.subscribe(&session_context(), sid, env, ids, channel)))
    }

    fn unsubscribe(&self, sid: &str, env: Option<&SessionEnv>, ids: &str, channel: &str) -> Outcome<CommandResult> {
        let env = env_or_default(env);
        outcome(self.call(self.inner.unsubscribe(&session_context(), sid, env, ids, channel)))
    }

    fn perform(
        &self,
        sid: &str,
        env: Option<&SessionEnv>,
        ids: &str,
        channel: &str,
        data: &str,
    ) -> Outcome<CommandResult> {
        let env = env_or_default(env);
        outcome(self.call(self.inner.perform(&session_context(), sid, env, ids, channel, data)))
    }

    fn disconnect(
        &self,
        sid: &str,
        env: Option<&SessionEnv>,
        ids: &str,
        subscriptions: &[String],
    ) -> Result<(), ControllerError> {
        let env = env_or_default(env);
        let cancel = crate::node::call_context::disconnect_context().unwrap_or_default();
        let ctx = Context { cancel, ..Context::default() };
        self.call(self.inner.disconnect(&ctx, sid, env, ids, subscriptions)).map_err(controller_error)
    }
}

/// A router route whose controller is attached later: upstream registers the
/// Pusher channel controller after the node and broker exist, while Cabby builds
/// the router up front. Calls before attachment fail with an application error.
#[derive(Default)]
pub(super) struct DeferredController(std::sync::OnceLock<std::sync::Arc<dyn cabby_core::common::Controller>>);

impl DeferredController {
    pub(super) fn attach(&self, c: std::sync::Arc<dyn cabby_core::common::Controller>) {
        let _ = self.0.set(c);
    }

    fn get(&self) -> Result<&std::sync::Arc<dyn cabby_core::common::Controller>, cabby_core::common::ControllerError> {
        self.0.get().ok_or_else(|| cabby_core::common::ControllerError::new("controller is not ready"))
    }
}

impl cabby_core::common::Controller for DeferredController {
    fn start(&self) -> Result<(), cabby_core::common::ControllerError> {
        self.0.get().map_or(Ok(()), |c| c.start())
    }
    fn shutdown(&self) -> Result<(), cabby_core::common::ControllerError> {
        self.0.get().map_or(Ok(()), |c| c.shutdown())
    }
    fn authenticate(
        &self,
        sid: &str,
        env: Option<&cabby_core::common::SessionEnv>,
    ) -> cabby_core::common::Outcome<cabby_core::common::ConnectResult> {
        match self.get() {
            Ok(c) => c.authenticate(sid, env),
            Err(e) => cabby_core::common::Outcome { result: None, error: Some(e) },
        }
    }
    fn subscribe(
        &self,
        sid: &str,
        env: Option<&cabby_core::common::SessionEnv>,
        ids: &str,
        channel: &str,
    ) -> cabby_core::common::Outcome<cabby_core::common::CommandResult> {
        match self.get() {
            Ok(c) => c.subscribe(sid, env, ids, channel),
            Err(e) => cabby_core::common::Outcome { result: None, error: Some(e) },
        }
    }
    fn unsubscribe(
        &self,
        sid: &str,
        env: Option<&cabby_core::common::SessionEnv>,
        ids: &str,
        channel: &str,
    ) -> cabby_core::common::Outcome<cabby_core::common::CommandResult> {
        match self.get() {
            Ok(c) => c.unsubscribe(sid, env, ids, channel),
            Err(e) => cabby_core::common::Outcome { result: None, error: Some(e) },
        }
    }
    fn perform(
        &self,
        sid: &str,
        env: Option<&cabby_core::common::SessionEnv>,
        ids: &str,
        channel: &str,
        data: &str,
    ) -> cabby_core::common::Outcome<cabby_core::common::CommandResult> {
        match self.get() {
            Ok(c) => c.perform(sid, env, ids, channel, data),
            Err(e) => cabby_core::common::Outcome { result: None, error: Some(e) },
        }
    }
    fn disconnect(
        &self,
        sid: &str,
        env: Option<&cabby_core::common::SessionEnv>,
        ids: &str,
        subscriptions: &[String],
    ) -> Result<(), cabby_core::common::ControllerError> {
        self.get()?.disconnect(sid, env, ids, subscriptions)
    }
}

#[cfg(test)]
mod tests {
    use cabby_core::protos;
    use tokio::sync::Semaphore;

    use super::*;
    use crate::node::{
        Config as NodeConfig, Connection, ConnectionError, DisconnectQueue, DisconnectQueueConfig, Disconnector,
        NodeError, NodeOption, Session,
    };
    use crate::rpc::{BoxFuture, ClientError, ClientHelper, DialFun, RpcClient, RpcError};

    /// Its Disconnect calls tell the test they started, then wait for a
    /// permit the test adds; it is always ready. Other calls are not used.
    struct HeldDisconnects {
        started: Mutex<mpsc::Sender<()>>,
        release: Arc<Semaphore>,
    }

    impl RpcClient for HeldDisconnects {
        fn connect<'a>(
            &'a self,
            _: &'a Context,
            _: protos::ConnectionRequest,
        ) -> BoxFuture<'a, Result<protos::ConnectionResponse, ClientError>> {
            Box::pin(async { Err(ClientError::Other("not used".into())) })
        }
        fn command<'a>(
            &'a self,
            _: &'a Context,
            _: protos::CommandMessage,
        ) -> BoxFuture<'a, Result<protos::CommandResponse, ClientError>> {
            Box::pin(async { Err(ClientError::Other("not used".into())) })
        }
        fn disconnect<'a>(
            &'a self,
            _: &'a Context,
            _: protos::DisconnectRequest,
        ) -> BoxFuture<'a, Result<protos::DisconnectResponse, ClientError>> {
            let _ = self.started.lock().unwrap().send(());
            Box::pin(async {
                self.release.acquire().await.expect("open").forget();
                Ok(protos::DisconnectResponse { status: protos::Status::Success.into(), ..Default::default() })
            })
        }
    }

    impl ClientHelper for HeldDisconnects {
        fn ready(&self) -> Result<(), RpcError> {
            Ok(())
        }
        fn supports_active_conns(&self) -> bool {
            false
        }
        fn active_conns(&self) -> usize {
            0
        }
        fn close(&self) {}
    }

    struct Idle;

    impl Connection for Idle {
        fn write(&self, _: &[u8], _: std::time::Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn write_binary(&self, _: &[u8], _: std::time::Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn write_ping(&self, _: std::time::Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn read(&self) -> Result<Vec<u8>, ConnectionError> {
            Err(ConnectionError("websocket: close 1000 (normal)".into()))
        }
        fn close(&self, _: i32, _: &str) {}
    }

    /// Pins D-230: the disconnect queue's shutdown makes a remaining Disconnect call that
    /// waits for a free RPC slot (`--rpc_concurrency`, here 1, taken by
    /// another session's call that does not return): the wait ends at the
    /// shutdown's deadline, and the call is reported as not made. Before,
    /// the shutdown waited for the slot, past its deadline.
    #[test]
    fn deviation_d230_the_shutdown_stops_waiting_for_a_free_rpc_slot_at_its_deadline() {
        let (started_tx, started) = mpsc::channel();
        let release = Arc::new(Semaphore::new(0));
        let client = Arc::new(HeldDisconnects { started: Mutex::new(started_tx), release: release.clone() });
        let dialed: rpc::Dialed = (client.clone(), client);
        let config = rpc::Config {
            concurrency: 1,
            command_timeout: 0,
            request_timeout: 0,
            dial_fun: Some(DialFun(Arc::new(move |_| Ok(dialed.clone())))),
            ..rpc::Config::new()
        };
        let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let inner = rpc::Controller::new(metrics.clone(), config).expect("a controller");
        inner.start().expect("started");
        let controller: Arc<dyn Controller> = Arc::new(RpcController::new(inner, crate::server::runtime_handle()));

        // Another session's call takes the only slot and holds it.
        let holder = {
            let controller = controller.clone();
            std::thread::spawn(move || controller.disconnect("other", None, "", &[]))
        };
        started.recv_timeout(Duration::from_secs(5)).expect("the other call holds the slot");

        let node = Node::new(NodeConfig::new(), vec![NodeOption::Controller(controller)]);
        let queue = Arc::new(DisconnectQueue::new(node.clone(), &DisconnectQueueConfig::new()));
        queue.enqueue(Session::new(&node, Arc::new(Idle), "/cable", None, "s", Vec::new())).expect("queued");
        let (done_tx, done) = mpsc::channel();
        {
            let queue = queue.clone();
            let ctx = Context::default().with_timeout(Duration::from_millis(200));
            std::thread::spawn(move || done_tx.send(queue.shutdown(&ctx)));
        }

        let res = done.recv_timeout(Duration::from_secs(5));
        assert!(started.try_recv().is_err(), "the queued call never had a slot");
        crate::node::test_support::wait_until("the slot wait was cancelled", || {
            metrics.counter(rpc::metric_names::RPC_CANCELED).unwrap().value() == 1
        });
        release.add_permits(2);
        assert_eq!(Ok(Err(NodeError("had no time to invoke Disconnect calls: ~1".into()))), res);
        assert!(holder.join().expect("the other call").is_ok());
        drop(node);
        assert_eq!(Err(mpsc::RecvTimeoutError::Disconnected), started.recv_timeout(Duration::from_secs(5)));
    }

    /// Pins D-230: when a queued Disconnect RPC call is already in flight and
    /// does not return before the shutdown deadline, the shutdown cancels that
    /// call (`rpc_canceled_total` increments) instead of leaving it running.
    #[test]
    fn deviation_d230_the_shutdown_cancels_an_in_flight_disconnect_call_at_its_deadline() {
        let (started_tx, started) = mpsc::channel();
        let release = Arc::new(Semaphore::new(0));
        let client = Arc::new(HeldDisconnects { started: Mutex::new(started_tx), release: release.clone() });
        let dialed: rpc::Dialed = (client.clone(), client);
        let config = rpc::Config {
            concurrency: 2,
            command_timeout: 0,
            request_timeout: 0,
            dial_fun: Some(DialFun(Arc::new(move |_| Ok(dialed.clone())))),
            ..rpc::Config::new()
        };
        let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let inner = rpc::Controller::new(metrics.clone(), config).expect("a controller");
        inner.start().expect("started");
        let controller: Arc<dyn Controller> = Arc::new(RpcController::new(inner, crate::server::runtime_handle()));

        let node = Node::new(NodeConfig::new(), vec![NodeOption::Controller(controller)]);
        let queue = Arc::new(DisconnectQueue::new(node.clone(), &DisconnectQueueConfig::new()));
        queue.enqueue(Session::new(&node, Arc::new(Idle), "/cable", None, "s", Vec::new())).expect("queued");
        let (done_tx, done) = mpsc::channel();
        {
            let queue = queue.clone();
            let ctx = Context::default().with_timeout(Duration::from_millis(200));
            std::thread::spawn(move || done_tx.send(queue.shutdown(&ctx)));
        }

        started.recv_timeout(Duration::from_secs(5)).expect("the queued disconnect call started");
        let res = done.recv_timeout(Duration::from_secs(5));
        crate::node::test_support::wait_until("the in-flight call was cancelled", || {
            metrics.counter(rpc::metric_names::RPC_CANCELED).unwrap().value() == 1
        });
        assert_eq!(Ok(Err(NodeError("had no time to invoke Disconnect calls: ~1".into()))), res);
        release.add_permits(1);
        drop(node);
    }
}

#[test]
fn command_snapshots_share_immutable_fields_and_isolate_mutations() {
    use cabby_core::common::StringMap;
    let mut env = SessionEnv::new("https://localhost/cable", None);
    env.set_header("cookie", "original");
    for id in ["one", "two"] {
        env.merge_channel_state(id, &StringMap::from([("id".into(), id.into())]));
    }
    let mut first = env.for_channel("one");
    assert!(std::ptr::eq(env_or_default(Some(&first)), &first));
    assert!(std::ptr::eq(env_or_default(None), env_or_default(None)));
    assert!(Arc::ptr_eq(&first.url, &env.url));
    assert!(Arc::ptr_eq(first.headers.as_ref().unwrap(), env.headers.as_ref().unwrap()));
    assert_eq!(first.channel_states.as_ref().unwrap().len(), 1);
    assert_eq!(first.get_channel_state_field("one", "id"), "one");
    assert!(env.for_channel("new").channel_states.unwrap().is_empty());
    assert!(SessionEnv::default().for_channel("new").channel_states.is_none());
    first.set_header("cookie", "changed");
    assert_eq!(env.headers.unwrap()["cookie"], "original");
    assert_eq!(env.channel_states.unwrap().len(), 2);
}

#[test]
#[ignore = "manual timing"]
fn hot_path_rpc() {
    use cabby_core::{common::StringMap, protocol, protos};
    use std::hint::black_box;
    let mut env = SessionEnv::new("https://localhost/cable", None);
    env.set_header("cookie", &"x".repeat(8192));
    let state = StringMap::from([("key".into(), "v".repeat(128))]);
    for n in 0..100 {
        env.merge_channel_state(&n.to_string(), &state);
    }
    crate::hot_paths::measure("RPC snapshot + adapter + command", 2000, || {
        let snapshot = black_box(&env).for_channel("50");
        let arg = env_or_default(Some(&snapshot));
        protocol::new_command_message(arg, "message", "50", "id", "{}")
    });
    let response = protos::CommandResponse {
        status: 1,
        transmissions: vec!["x".repeat(1024); 32],
        env: Some(protos::EnvResponse { cstate: state.clone(), istate: state }),
        ..Default::default()
    };
    crate::hot_paths::measure("RPC create + parse command response", 5000, || {
        let owned = black_box(&response).clone();
        protocol::parse_command_response(owned)
    });
}
