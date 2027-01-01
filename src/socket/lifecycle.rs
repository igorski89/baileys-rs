//! The connection task, and upstream 7.3.1's opt-in lifecycle (a2121c7256):
//! a socket made with [`Socket::new`] (upstream's `autoConnect: false`) owns
//! its connection. [`Socket::open`] connects (upstream's `connect()`),
//! [`Socket::disconnect`] closes and keeps the socket, [`Socket::destroy`]
//! releases it, and a dropped connection is reconnected by `Config::reconnect`.
//!
//! One task per socket runs its connections one after another: a handshake,
//! then the actor until the connection ends. A socket made with
//! [`Socket::connect`] (upstream's default) runs one connection and ends with
//! it, as before, unless [`Socket::disconnect`] closed it.
use super::*;
use crate::reconnect::{Context, Initiator, Reconnect};
use std::sync::Mutex;

/// Where the socket is in its life (upstream's `SocketStatus`, `sock.status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SocketStatus {
    /// Made with [`Socket::new`] and not connected yet.
    Idle,
    /// A connection attempt is running.
    Connecting,
    /// Logged in and connected.
    Open,
    /// The connection is being closed.
    Closing,
    /// The connection closed and a reconnect is scheduled.
    Reconnecting,
    /// Not connected; [`Socket::open`] starts a new connection.
    Closed,
    /// Released for good; it cannot connect again.
    Destroyed,
}

impl SocketStatus {
    /// Upstream's string: `idle`, `connecting`, `open`, …
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Connecting => "connecting",
            Self::Open => "open",
            Self::Closing => "closing",
            Self::Reconnecting => "reconnecting",
            Self::Closed => "closed",
            Self::Destroyed => "destroyed",
        }
    }
}

/// The last close (upstream's `lastDisconnect`, without its date).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Disconnect {
    pub code: u16,
    pub message: String,
    /// Who ended the connection. Set, as upstream's `initiatedBy`, by sockets
    /// made with [`Socket::new`] and by [`Socket::disconnect`] and
    /// [`Socket::destroy`]; `None` for the other closes of a socket made with
    /// [`Socket::connect`] and for [`Socket::close`].
    pub initiated_by: Option<Initiator>,
}

/// A close this process asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Request {
    /// [`Socket::close`], upstream's `end()`; also every `Socket` dropped.
    End,
    /// [`Socket::logout`].
    Logout,
    Disconnect,
    Destroy,
}

/// State shared by the socket's handles, its connection task and its actor.
pub(super) struct Shared {
    /// Made with [`Socket::new`].
    pub(super) managed: bool,
    status: watch::Sender<SocketStatus>,
    /// Waiters of [`Socket::open`], with the status they are read with.
    waiters: Mutex<Vec<oneshot::Sender<Result<(), Error>>>>,
    last: Mutex<Option<Disconnect>>,
}

impl Shared {
    pub(super) fn new(managed: bool) -> Self {
        let status = if managed {
            SocketStatus::Idle
        } else {
            SocketStatus::Connecting
        };
        Self {
            managed,
            status: watch::channel(status).0,
            waiters: Mutex::new(vec![]),
            last: Mutex::new(None),
        }
    }
    fn waiters(&self) -> std::sync::MutexGuard<'_, Vec<oneshot::Sender<Result<(), Error>>>> {
        self.waiters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    pub(super) fn status(&self) -> SocketStatus {
        *self.status.borrow()
    }
    pub(super) fn set_status(&self, status: SocketStatus) {
        let _waiters = self.waiters();
        self.status.send_replace(status);
    }
    pub(super) fn last(&self) -> Option<Disconnect> {
        self.last
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
    pub(super) fn set_last(&self, last: Disconnect) {
        *self
            .last
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(last);
    }
    /// Answer `reply` once a connection opens, or at once when one is open.
    pub(super) fn wait(&self, reply: oneshot::Sender<Result<(), Error>>) {
        let mut waiters = self.waiters();
        if *self.status.borrow() == SocketStatus::Open {
            let _ = reply.send(Ok(()));
        } else {
            waiters.push(reply);
        }
    }
    /// The connection opened: resolve every [`Socket::open`].
    pub(super) fn opened(&self) {
        let waiters = {
            let mut waiters = self.waiters();
            self.status.send_replace(SocketStatus::Open);
            std::mem::take(&mut *waiters)
        };
        for waiter in waiters {
            let _ = waiter.send(Ok(()));
        }
    }
    /// No connection follows: reject every [`Socket::open`].
    fn settle(&self, error: impl Fn() -> Error) {
        let waiters = std::mem::take(&mut *self.waiters());
        for waiter in waiters {
            let _ = waiter.send(Err(error()));
        }
    }
    /// The socket is released: set the status and reject every waiter.
    fn destroyed(&self, code: u16) {
        let waiters = {
            let mut waiters = self.waiters();
            self.status.send_replace(SocketStatus::Destroyed);
            std::mem::take(&mut *waiters)
        };
        for waiter in waiters {
            let _ = waiter.send(Err(Error::Closed(code)));
        }
    }
}

/// How a connection ended, from the actor.
pub(super) struct Outcome {
    pub(super) code: u16,
    pub(super) message: String,
    pub(super) initiator: Initiator,
    pub(super) request: Option<Request>,
    /// The connection opened before it ended.
    pub(super) opened: bool,
    /// How long it was open, from its login to the start of its close.
    pub(super) open_for: Option<std::time::Duration>,
    /// The actor released what lives as long as the socket (upstream's
    /// socket-end handlers): this was the socket's last connection.
    pub(super) last: bool,
    /// The actor's tag counter, which goes on in the next connection as
    /// upstream's `epoch` does.
    pub(super) epoch: u64,
    /// The media_conn cache was in use at the close: reset it now.
    pub(super) media_in_use: bool,
}

/// What the actor needs besides the WebSocket, for every connection.
pub(super) struct Task {
    pub(super) config: Config,
    pub(super) store: SqliteAuthStore,
    pub(super) prefix: String,
    pub(super) commands: mpsc::Receiver<Command>,
    pub(super) cancel: mpsc::UnboundedReceiver<u64>,
    pub(super) events: events::Emitter,
    pub(super) state: watch::Sender<ConnectionState>,
    pub(super) retry_manager: Option<crate::retry::Manager>,
    pub(super) retry_requests: Arc<retries::RetryRequests>,
    pub(super) receipts: Option<queue::Sender<dispatch::OnlineNode>>,
    pub(super) messages: Option<queue::Sender<dispatch::OnlineNode>>,
    pub(super) notifications: Option<queue::Sender<dispatch::OnlineNode>>,
    pub(super) offline: mpsc::UnboundedSender<(BinaryNode, u64)>,
    pub(super) calls: Option<queue::Sender<dispatch::OnlineNode>>,
    pub(super) inner: std::sync::Weak<Inner>,
    pub(super) shared: Arc<Shared>,
}

/// A connection whose handshake is done.
pub(super) struct Ready {
    pub(super) ws: WebSocket,
    pub(super) noise: NoiseHandler,
    pub(super) credentials: Credentials,
}

#[derive(Clone, Copy)]
enum Phase {
    /// Wait for [`Socket::open`].
    Idle,
    /// Reconnect at this instant, unless told otherwise first.
    Waiting(tokio::time::Instant),
    /// Start a connection now.
    Start,
}

/// What a command that arrived while no connection runs leads to.
enum Between {
    Nothing,
    Connect,
    Stop,
    Destroy,
}

impl Task {
    /// Run the socket's connections. `first` is the connection
    /// [`Socket::connect`] made; a socket made with [`Socket::new`] starts
    /// idle.
    pub(super) async fn run(mut self, first: Option<Ready>) {
        let managed = self.shared.managed;
        let reconnect = self.config.reconnect.clone();
        let mut epoch = 0;
        let mut attempt: u32 = 0;
        let mut stop = false;
        let mut phase = Phase::Idle;
        let mut ready = first;
        loop {
            let ready_now = match ready.take() {
                Some(ready) => Some((ready, true)),
                None => match phase {
                    Phase::Idle | Phase::Waiting(_) => {
                        let deadline = match phase {
                            Phase::Waiting(deadline) => Some(deadline),
                            _ => None,
                        };
                        let sleep = async {
                            match deadline {
                                Some(deadline) => tokio::time::sleep_until(deadline).await,
                                None => std::future::pending().await,
                            }
                        };
                        tokio::select! {
                            command = self.commands.recv() => match command {
                                None => {
                                    self.release(428).await;
                                    return;
                                }
                                Some(command) => match self.between(command, &mut stop).await {
                                    Between::Nothing => {}
                                    Between::Connect => {
                                        attempt = 0;
                                        phase = Phase::Start;
                                    }
                                    Between::Stop => phase = Phase::Idle,
                                    Between::Destroy => return,
                                },
                            },
                            Some(_) = self.cancel.recv() => {}
                            () = sleep => {
                                phase = if stop { Phase::Idle } else { Phase::Start };
                            }
                        }
                        continue;
                    }
                    Phase::Start => {
                        phase = Phase::Idle;
                        match self.handshake().await {
                            Ok(ready) => Some((ready, false)),
                            Err(HandshakeEnd::Destroyed) => return,
                            Err(HandshakeEnd::Stopped) => {
                                stop = true;
                                continue;
                            }
                            Err(HandshakeEnd::Failed {
                                code,
                                message,
                                config,
                            }) => {
                                self.report_close(code, &message, Initiator::Transport);
                                if !managed {
                                    // Upstream's end(): this socket ends with its connection.
                                    self.release(code).await;
                                    return;
                                }
                                if config {
                                    // A configuration that can't connect never will.
                                    attempt = 0;
                                    self.shared.settle(|| Error::Config);
                                    continue;
                                }
                                phase = self
                                    .after_close(
                                        &reconnect,
                                        code,
                                        message,
                                        Initiator::Transport,
                                        None,
                                        &mut attempt,
                                        &mut stop,
                                    )
                                    .await;
                                if self.shared.status() == SocketStatus::Destroyed {
                                    return;
                                }
                                continue;
                            }
                        }
                    }
                },
            };
            let Some((mut ready, actor_emits_connecting)) = ready_now else {
                continue;
            };
            let run = actor::run(
                &mut ready.ws,
                &mut ready.noise,
                self.config.clone(),
                self.store.clone(),
                ready.credentials,
                self.prefix.clone(),
                &mut self.commands,
                &mut self.cancel,
                self.events.clone(),
                self.state.clone(),
                self.retry_manager.clone(),
                self.retry_requests.clone(),
                self.receipts.clone(),
                self.messages.clone(),
                self.notifications.clone(),
                self.offline.clone(),
                self.calls.clone(),
                self.inner.clone(),
                actor::Options {
                    shared: self.shared.clone(),
                    emit_connecting: actor_emits_connecting,
                    epoch,
                },
            );
            let outcome = match std::panic::AssertUnwindSafe(run).catch_unwind().await {
                Ok(outcome) => outcome,
                Err(panic) => {
                    // Rust-only: if the connection actor itself panics,
                    // nothing is left to report the close, so report it here
                    // (see supervisor.rs). The socket is released either way.
                    tracing::error!(
                        panic = supervisor::panic_message(panic.as_ref()),
                        "connection actor panicked; closing the connection"
                    );
                    crate::metrics::count(
                        "baileys_worker_panics_total",
                        &[("worker", "connection")],
                    );
                    if let Some(inner) = self.inner.upgrade() {
                        inner.active_receipts.store(false, Ordering::Relaxed);
                    }
                    let closed = ConnectionState::Closed {
                        code: supervisor::STATUS,
                        message: supervisor::close_message("connection"),
                        initiated_by: None,
                    };
                    self.shared.set_last(Disconnect {
                        code: supervisor::STATUS,
                        message: supervisor::close_message("connection"),
                        initiated_by: None,
                    });
                    self.state.send_replace(closed.clone());
                    let _ = self.events.send(Event::Connection(closed));
                    self.shared.destroyed(supervisor::STATUS);
                    return;
                }
            };
            epoch = outcome.epoch;
            if outcome.media_in_use
                && let Some(inner) = self.inner.upgrade()
            {
                *inner.media_cache.lock().await = Default::default();
            }
            if outcome.opened {
                attempt = 0;
            }
            if outcome.last {
                self.shared.destroyed(outcome.code);
                return;
            }
            if outcome.request == Some(Request::Disconnect) {
                stop = true;
                self.shared.settle(|| Error::Closed(outcome.code));
                phase = Phase::Idle;
                continue;
            }
            phase = self
                .after_close(
                    &reconnect,
                    outcome.code,
                    outcome.message,
                    outcome.initiator,
                    outcome.open_for,
                    &mut attempt,
                    &mut stop,
                )
                .await;
            if self.shared.status() == SocketStatus::Destroyed {
                return;
            }
        }
    }

    /// Upstream's `afterConnectionEnded`: a [`Socket::open`] that came while
    /// the connection was closing starts the next one at once; otherwise the
    /// policy decides.
    #[allow(clippy::too_many_arguments)]
    async fn after_close(
        &mut self,
        reconnect: &Reconnect,
        code: u16,
        message: String,
        initiated_by: Initiator,
        open_for: Option<std::time::Duration>,
        attempt: &mut u32,
        stop: &mut bool,
    ) -> Phase {
        let mut connect = false;
        while let Ok(command) = self.commands.try_recv() {
            match self.between(command, stop).await {
                Between::Nothing => {}
                Between::Connect => connect = true,
                Between::Stop => connect = false,
                Between::Destroy => return Phase::Idle,
            }
        }
        if self.shared.status() == SocketStatus::Destroyed {
            return Phase::Idle;
        }
        if connect {
            *attempt = 0;
            return Phase::Start;
        }
        let mut delay = None;
        if !*stop {
            let store = self.store.clone();
            let is_logged_in = tokio::task::spawn_blocking(move || store.load_credentials())
                .await
                .ok()
                .and_then(Result::ok)
                .is_some_and(|credentials| credentials.me.is_some());
            let context = Context {
                status_code: code,
                message,
                initiated_by,
                attempt: attempt.saturating_add(1),
                is_logged_in,
                open_for,
            };
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                reconnect.decide(&context)
            })) {
                Ok(decision) => delay = decision,
                Err(_) => tracing::error!("reconnect policy panicked; not reconnecting"),
            }
        }
        let Some(delay) = delay else {
            *attempt = 0;
            self.shared.settle(|| Error::Closed(code));
            return Phase::Idle;
        };
        *attempt = attempt.saturating_add(1);
        self.shared.set_status(SocketStatus::Reconnecting);
        tracing::info!(
            attempt = *attempt,
            delay_ms = delay.as_millis() as u64,
            status_code = code,
            "reconnecting"
        );
        Phase::Waiting(tokio::time::Instant::now() + delay)
    }

    /// A command while no connection runs.
    async fn between(&mut self, command: Command, stop: &mut bool) -> Between {
        match command {
            Command::Connect { reply } => {
                *stop = false;
                self.shared.wait(reply);
                if matches!(
                    self.shared.status(),
                    SocketStatus::Connecting | SocketStatus::Open | SocketStatus::Destroyed
                ) {
                    return Between::Nothing;
                }
                Between::Connect
            }
            Command::Disconnect {
                destroy: false,
                reply,
            } => {
                *stop = true;
                if self.shared.status() == SocketStatus::Reconnecting {
                    self.shared.set_status(SocketStatus::Closed);
                }
                self.shared.settle(|| Error::Closed(428));
                let _ = reply.send(Ok(()));
                Between::Stop
            }
            Command::Disconnect {
                destroy: true,
                reply,
            } => {
                self.release(428).await;
                let _ = reply.send(Ok(()));
                Between::Destroy
            }
            // Upstream's end() on a closed socket destroys it, without a
            // close event.
            Command::Close {
                logout: false,
                reply,
                ..
            } => {
                self.release(428).await;
                let _ = reply.send(Ok(()));
                Between::Destroy
            }
            Command::WorkerPanicked { worker } => {
                tracing::error!(
                    worker,
                    "a worker panicked while disconnected; releasing the socket"
                );
                self.release(supervisor::STATUS).await;
                Between::Destroy
            }
            command => {
                command.fail(Error::Closed(428));
                Between::Nothing
            }
        }
    }

    /// Release what lives as long as the socket (upstream's socket-end
    /// handlers) when no connection is running, and mark it destroyed.
    async fn release(&mut self, code: u16) {
        if self.shared.status() != SocketStatus::Destroyed {
            release_socket_state(
                self.inner.upgrade().as_deref(),
                self.retry_manager.as_ref(),
                &self.retry_requests,
            )
            .await;
        }
        self.shared.destroyed(code);
    }

    /// Report a close no actor reported: a failed or cancelled handshake.
    fn report_close(&self, code: u16, message: &str, initiator: Initiator) {
        let managed = self.shared.managed;
        self.shared.set_status(SocketStatus::Closing);
        let initiated_by = managed.then_some(initiator);
        self.shared.set_last(Disconnect {
            code,
            message: message.to_owned(),
            initiated_by,
        });
        self.shared.set_status(SocketStatus::Closed);
        let closed = ConnectionState::Closed {
            code,
            message: message.to_owned(),
            initiated_by,
        };
        self.state.send_replace(closed.clone());
        let _ = self.events.send(Event::Connection(closed));
    }

    /// Start a connection: `connecting`, then the handshake. Commands that
    /// come meanwhile fail, as upstream's sends before the WebSocket is open;
    /// a disconnect or destroy cancels the handshake.
    async fn handshake(&mut self) -> Result<Ready, HandshakeEnd> {
        self.shared.set_status(SocketStatus::Connecting);
        self.state.send_replace(ConnectionState::Connecting);
        if let Some(inner) = self.inner.upgrade() {
            // Each connection starts with inactive receipts, as upstream's
            // `sendActiveReceipts = false` on every connection.
            inner.active_receipts.store(false, Ordering::Relaxed);
            startup::spawn_worker(&inner, self.config.fire_init_queries);
            inbox::spawn_replay(&inner);
            super::pending_history::spawn_resume(&inner);
        }
        let _ = self
            .events
            .send(Event::Connection(ConnectionState::Connecting));
        let config = self.config.clone();
        let store = self.store.clone();
        let attempt = async move {
            let credentials = load_credentials(store).await?;
            let (ws, noise) = handshake(&config, &credentials).await?;
            Ok::<_, Error>(Ready {
                ws,
                noise,
                credentials,
            })
        };
        tokio::pin!(attempt);
        loop {
            tokio::select! {
                result = &mut attempt => {
                    return result.map_err(|error| {
                        let (code, message) = connect_error(&error);
                        tracing::info!(?error, "connection errored");
                        HandshakeEnd::Failed {
                            code,
                            message,
                            config: matches!(error, Error::Config),
                        }
                    });
                }
                command = self.commands.recv() => match command {
                    None => {
                        self.report_close(428, "Connection Closed", Initiator::Local);
                        self.release(428).await;
                        return Err(HandshakeEnd::Destroyed);
                    }
                    Some(Command::Connect { reply }) => self.shared.wait(reply),
                    Some(Command::Disconnect { destroy, reply }) => {
                        let message = if destroy { "Socket destroyed" } else { "Disconnected" };
                        self.report_close(428, message, Initiator::Local);
                        if destroy {
                            self.release(428).await;
                        } else {
                            self.shared.settle(|| Error::Closed(428));
                        }
                        let _ = reply.send(Ok(()));
                        return Err(if destroy { HandshakeEnd::Destroyed } else { HandshakeEnd::Stopped });
                    }
                    Some(Command::Close { logout: false, reply, .. }) => {
                        // Upstream's end(): the close event carries no initiator.
                        self.shared.set_status(SocketStatus::Closing);
                        self.shared.set_last(Disconnect {
                            code: 428,
                            message: "Connection Closed".into(),
                            initiated_by: None,
                        });
                        self.release(428).await;
                        let closed = ConnectionState::Closed {
                            code: 428,
                            message: "Connection Closed".into(),
                            initiated_by: None,
                        };
                        self.state.send_replace(closed.clone());
                        let _ = self.events.send(Event::Connection(closed));
                        let _ = reply.send(Ok(()));
                        return Err(HandshakeEnd::Destroyed);
                    }
                    Some(command) => command.fail(Error::Closed(428)),
                },
                Some(_) = self.cancel.recv() => {}
            }
        }
    }
}

enum HandshakeEnd {
    Failed {
        code: u16,
        message: String,
        config: bool,
    },
    /// [`Socket::disconnect`] cancelled it.
    Stopped,
    /// The socket was released.
    Destroyed,
}

/// Upstream's `getCodeFromWSError` and `mapWebSocketError` for a connection
/// that could not be made: a refused upgrade keeps its HTTP status (400 and
/// up), a network error or timeout is 408, anything else its own code.
pub(super) fn connect_error(error: &Error) -> (u16, String) {
    match error {
        Error::WebSocket(tungstenite::Error::Http(response))
            if response.status().as_u16() >= 400 =>
        {
            (
                response.status().as_u16(),
                format!("WebSocket Error ({error})"),
            )
        }
        Error::WebSocket(tungstenite::Error::Io(_)) | Error::Proxy(_) => {
            (408, format!("WebSocket Error ({error})"))
        }
        Error::WebSocket(_) => (500, format!("WebSocket Error ({error})")),
        Error::Timeout => (408, "Timed Out".into()),
        Error::Closed(code) => (*code, "Connection Terminated".into()),
        error => (error.disconnect_code(), error.to_string()),
    }
}

/// Upstream's socket-end handlers: what a socket keeps across its
/// connections and releases only when it is destroyed. A socket made with
/// [`Socket::connect`] releases it at its one close, as before.
pub(super) async fn release_socket_state(
    inner: Option<&Inner>,
    retry_manager: Option<&crate::retry::Manager>,
    retry_requests: &Arc<retries::RetryRequests>,
) {
    if let Some(manager) = retry_manager
        && let Err(error) = manager.clear()
    {
        tracing::debug!(?error, "retry state cleanup failed");
    }
    retry_requests.cancel_all_placeholders();
    retry_requests.clear();
    if let Some(inner) = inner
        && let Ok(mut relay) = inner.relay_state.lock()
    {
        relay.sent_recipients.clear();
    }
    if let Some(inner) = inner
        && let Ok(mut replaced) = inner.first_retry_replacements.lock()
    {
        replaced.clear();
    }
}

impl Command {
    /// Answer a command no connection will run.
    pub(super) fn fail(self, error: Error) {
        let code = error.disconnect_code();
        match self {
            Command::WorkerPanicked { .. }
            | Command::OfflineDrained { .. }
            | Command::BackgroundAppStateSync => {}
            Command::Connect { reply } => {
                let _ = reply.send(Err(Error::Closed(code)));
            }
            Command::AppStateKeys { reply, .. }
            | Command::PushName { reply, .. }
            | Command::MeUsername { reply, .. }
            | Command::UnarchiveChats { reply, .. }
            | Command::NctSalt { reply, .. }
            | Command::UploadPreKeys { reply, .. }
            | Command::DigestKeyBundle { reply }
            | Command::SignedPreKey { reply, .. }
            | Command::IncrementAccountSync { reply, .. }
            | Command::Presence { reply, .. }
            | Command::ServerProps { reply, .. }
            | Command::RetryReceipt { reply, .. }
            | Command::Send { reply, .. }
            | Command::Close { reply, .. }
            | Command::Disconnect { reply, .. } => {
                let _ = reply.send(Err(Error::Closed(code)));
            }
            Command::DisappearingMode { reply, .. } => {
                let _ = reply.send(Err(Error::Closed(code)));
            }
            Command::RecordHistory { reply, .. } => {
                let _ = reply.send(Err(Error::Closed(code)));
            }
            Command::PendingHistory { reply, .. } => {
                let _ = reply.send(Err(Error::Closed(code)));
            }
            Command::Query { reply, .. } => {
                let _ = reply.send(Err(Error::Closed(code)));
            }
            Command::PairingCode { reply, .. } => {
                let _ = reply.send(Err(Error::Closed(code)));
            }
        }
    }
}

impl Socket {
    /// Upstream's `sock.connect()`, for a socket made with [`Socket::new`]:
    /// connect, and return once the connection is open (logged in). Fails
    /// with the close's [`Error::Closed`] code when it closes first and no
    /// reconnect follows, and with `Closed(428)` on a destroyed socket.
    /// While connecting it waits for the same attempt; while open it returns
    /// at once. On a socket made with [`Socket::connect`] it waits for its
    /// connection to open. Named `open` because `Socket::connect` makes a
    /// socket.
    pub async fn open(&self) -> Result<(), Error> {
        match self.inner.lifecycle.status() {
            SocketStatus::Destroyed => return Err(Error::Closed(428)),
            SocketStatus::Open => return Ok(()),
            _ => {}
        }
        // The task or the actor takes the waiter in the order of commands,
        // so a close reported before this call can't reject it.
        let (reply, receiver) = oneshot::channel();
        if self
            .inner
            .commands
            .send(Command::Connect { reply })
            .await
            .is_err()
        {
            return Err(Error::Closed(428));
        }
        receiver.await.map_err(|_| Error::Closed(428))?
    }
    /// Upstream's `sock.disconnect()`: close the connection (428,
    /// "Disconnected", by `local`) and keep the socket, its subscribers and
    /// caches; [`Socket::open`] connects again. No reconnect happens until
    /// then. Pending [`Socket::open`] calls fail. Does nothing on a destroyed
    /// socket.
    pub async fn disconnect(&self) -> Result<(), Error> {
        self.lifecycle_close(false).await
    }
    /// Upstream's `sock.destroy()`: close the connection (428, "Socket
    /// destroyed", by `local`) and release the socket for good: what it kept
    /// across connections is released and it cannot connect again. The
    /// device stays linked. Does nothing on a destroyed socket.
    pub async fn destroy(&self) -> Result<(), Error> {
        self.lifecycle_close(true).await
    }
    async fn lifecycle_close(&self, destroy: bool) -> Result<(), Error> {
        let (reply, receiver) = oneshot::channel();
        if self
            .inner
            .commands
            .send(Command::Disconnect { destroy, reply })
            .await
            .is_err()
        {
            return Ok(());
        }
        let _ = receiver.await;
        Ok(())
    }
    /// Upstream's `sock.status`.
    pub fn status(&self) -> SocketStatus {
        self.inner.lifecycle.status()
    }
    /// Follow [`Socket::status`] as it changes.
    pub fn watch_status(&self) -> watch::Receiver<SocketStatus> {
        self.inner.lifecycle.status.subscribe()
    }
    /// The last close, with who ended it (upstream's `lastDisconnect`).
    /// Set before its [`Event::Connection`] is sent, so a subscriber woken by
    /// that event reads its own close here.
    pub fn last_disconnect(&self) -> Option<Disconnect> {
        self.inner.lifecycle.last()
    }
}
