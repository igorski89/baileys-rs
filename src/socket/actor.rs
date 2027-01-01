use super::*;
use crate::{
    auth::{KeyCategory, KeyStore, KeyValue},
    binary::NodeContent,
};
use std::collections::{HashMap, VecDeque};
use tokio::time::{Instant, MissedTickBehavior};

enum PendingKind {
    Query {
        token: u64,
        reply: oneshot::Sender<Result<BinaryNode, Error>>,
        timeout: Duration,
    },
    Heartbeat,
    /// The pre-key count of a login, or of a later check (`later`).
    InitCount {
        later: bool,
    },
    InitUpload {
        count: u32,
        attempt: u8,
        after: After,
        /// Upstream's `isRepair`, with the signed key it sent.
        repair: Option<u32>,
        /// Which upload this is; only the newest one's answer clears the
        /// pending upload.
        seq: u64,
        revert: crate::auth::UploadRevert,
    },
    InitActive,
    /// A digest of the keys on the server; `second` after a first mismatch.
    Digest {
        second: bool,
    },
    InitMediaConn,
    CodeFinish,
    /// `companion_hello`, with what it replaced in the credentials.
    PairingCode {
        code: String,
        me: Box<Option<crate::auth::Contact>>,
        previous: Box<(Option<crate::auth::Contact>, Option<String>)>,
        reply: oneshot::Sender<Result<String, Error>>,
    },
}
/// What follows a completed pre-key upload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum After {
    Active,
    /// A server-requested upload; only its waiters are notified.
    Waiters,
    /// A later check of the keys (upstream's `checkPreKeysLater`), which
    /// ends with a digest check.
    Later,
    /// An upload that outlived its timeout: it runs on, but nothing waits for it.
    Detached,
}
/// An upload's next try after a busy server.
struct UploadRetry {
    at: Instant,
    count: u32,
    attempt: u8,
    after: After,
    repair: Option<u32>,
}
/// Upstream master #3577's `MAX_OFFLINE_END_WAIT_MS`.
const OFFLINE_END_WAIT: Duration = Duration::from_secs(20);
struct Pending {
    kind: PendingKind,
    deadline: Instant,
}
struct Actor<'a> {
    calls: Option<super::queue::Sender<super::dispatch::OnlineNode>>,
    socket_inner: std::sync::Weak<super::Inner>,
    offline: mpsc::UnboundedSender<(BinaryNode, u64)>,
    notifications: Option<super::queue::Sender<super::dispatch::OnlineNode>>,
    receipts: Option<super::queue::Sender<super::dispatch::OnlineNode>>,
    messages: Option<super::queue::Sender<super::dispatch::OnlineNode>>,
    /// This connection's number (`Inner::connection_epoch` at its start),
    /// with which its stanzas are tagged.
    connection: u64,
    ws: &'a mut WebSocket,
    noise: &'a mut NoiseHandler,
    config: Config,
    store: SqliteAuthStore,
    credentials: Credentials,
    events: events::Emitter,
    state: watch::Sender<ConnectionState>,
    pending: HashMap<String, Pending>,
    prefix: String,
    epoch: u64,
    last_recv: Instant,
    qr_refs: VecDeque<String>,
    /// The reference of the QR code on screen.
    qr_shown: Option<String>,
    /// The message of upstream's Boom error for the close in progress.
    close_message: Option<String>,
    qr_deadline: Option<Instant>,
    /// Upstream 7.2.1 (#3014): between `offline_preview` and the `<offline>`
    /// end marker, the next `offline_batch` is asked for once a batch goes
    /// quiet. The actor lives for one connection, so a close ends it.
    offline_batches: OfflineCatchUp,
    qr_first: bool,
    close_reply: Option<oneshot::Sender<Result<(), Error>>>,
    upload_retry: Vec<UploadRetry>,
    /// The newest upload started on this connection.
    upload_seq: u64,
    /// Upstream master's `preKeyCheckTimer`: when the keys are checked again
    /// after an upload without a confirmation.
    pre_key_check_at: Option<Instant>,
    /// The digest check that runs now, with the signed key it started with;
    /// a connection runs one at a time.
    digest_check: Option<(u32, [u8; 32])>,
    digest_waiters: Vec<oneshot::Sender<Result<(), Error>>>,
    /// A repair that waits for the upload in flight.
    repair_waiting: bool,
    upload_waiters: Vec<oneshot::Sender<Result<(), Error>>>,
    upload_deadline: Option<Instant>,
    last_token_prune: Option<Instant>,
    /// Upstream 7.4.0 (#3642, 989fa5aca7): the availability last announced,
    /// starting at `mark_online_on_connect`, which a name change repeats.
    is_online: bool,
    initializing: bool,
    server_time_offset_ms: i128,
    /// Who ended the connection, where the close site knows it.
    initiator: Option<crate::reconnect::Initiator>,
    /// The close this process asked for, if any.
    request: Option<super::lifecycle::Request>,
    shared: Arc<super::lifecycle::Shared>,
    opened: bool,
    /// When this connection opened (upstream master #3522's `openedAt`).
    opened_at: Option<std::time::Instant>,
    worker_panicked: bool,
    /// Upstream master #3577: on a reconnect, the end of the catch-up is
    /// reported once the offline queue drained, or at this deadline.
    offline_end_deadline: Option<Instant>,
}
/// How the connection task runs this connection.
pub(super) struct Options {
    pub(super) shared: Arc<super::lifecycle::Shared>,
    /// Send `connecting` first; the task sent it itself before its handshake.
    pub(super) emit_connecting: bool,
    /// Where the tag counter goes on from.
    pub(super) epoch: u64,
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    ws: &mut WebSocket,
    noise: &mut NoiseHandler,
    config: Config,
    store: SqliteAuthStore,
    credentials: Credentials,
    prefix: String,
    commands: &mut mpsc::Receiver<Command>,
    cancel: &mut mpsc::UnboundedReceiver<u64>,
    events: events::Emitter,
    state: watch::Sender<ConnectionState>,
    retry_manager: Option<crate::retry::Manager>,
    retry_requests: Arc<super::retries::RetryRequests>,
    receipts: Option<super::queue::Sender<super::dispatch::OnlineNode>>,
    messages: Option<super::queue::Sender<super::dispatch::OnlineNode>>,
    notifications: Option<super::queue::Sender<super::dispatch::OnlineNode>>,
    offline: mpsc::UnboundedSender<(BinaryNode, u64)>,
    calls: Option<super::queue::Sender<super::dispatch::OnlineNode>>,
    socket_inner: std::sync::Weak<super::Inner>,
    options: Options,
) -> super::lifecycle::Outcome {
    use super::lifecycle::{Request, SocketStatus};
    use crate::reconnect::Initiator;
    let managed = options.shared.managed;
    let connection = socket_inner
        .upgrade()
        .map_or(0, |inner| inner.connection_epoch.load(Ordering::Acquire));
    let is_online = config.mark_online_on_connect;
    let mut actor = Actor {
        calls,
        socket_inner: socket_inner.clone(),
        offline,
        notifications,
        receipts,
        messages,
        connection,
        ws,
        noise,
        config,
        store,
        credentials,
        prefix,
        events,
        state,
        pending: HashMap::new(),
        epoch: options.epoch,
        last_recv: Instant::now(),
        qr_refs: VecDeque::new(),
        qr_shown: None,
        close_message: None,
        qr_deadline: None,
        offline_batches: OfflineCatchUp::default(),
        qr_first: true,
        close_reply: None,
        upload_retry: vec![],
        upload_seq: 0,
        pre_key_check_at: None,
        digest_check: None,
        digest_waiters: vec![],
        repair_waiting: false,
        upload_waiters: vec![],
        upload_deadline: None,
        last_token_prune: None,
        is_online,
        initializing: false,
        server_time_offset_ms: 0,
        initiator: None,
        request: None,
        shared: options.shared,
        opened: false,
        opened_at: None,
        worker_panicked: false,
        offline_end_deadline: None,
    };
    // Upstream master #3524: each connection of an account whose first sync
    // isn't counted yet keeps that sync's chat settings until their chat
    // came (upstream makes this per socket, which is per connection here);
    // a later connection keeps nothing.
    actor
        .events
        .start_first_sync(actor.credentials.account_sync_counter == 0);
    if options.emit_connecting {
        actor.emit(Event::Connection(ConnectionState::Connecting));
    }
    let mut maintenance = tokio::time::interval(Duration::from_millis(25));
    maintenance.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut heartbeat = tokio::time::interval_at(
        Instant::now() + actor.config.keep_alive_interval,
        actor.config.keep_alive_interval,
    );
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut result: Result<(), Error> = async {
        loop {
            while let Some(frame) = actor.noise.next_frame()? {
                match frame {
                    noise::Frame::Node(node) => {
                        actor.last_recv = Instant::now();
                        actor.offline_batches.note(&node);
                        let fatal = actor.node_errors_end_connection(&node);
                        let pairing = node.tag == "iq"
                            && (node.child("pair-device").is_some()
                                || node.child("pair-success").is_some());
                        if let Err(error) = actor.node(node).await {
                            // As upstream 7.0.2 (GHSA-mpch-h3qj-2v56): a failing stanza
                            // handler is logged and the connection stays up, except where
                            // upstream ends it (opening, pairing, QR codes, closes).
                            if fatal || error.ends_connection() {
                                // Upstream ends a failed pairing as `local`.
                                if pairing && actor.initiator.is_none() {
                                    actor.initiator = Some(Initiator::Local);
                                }
                                return Err(error);
                            }
                            tracing::error!(?error, "error in handling received frame");
                        }
                    }
                    _ => return Err(actor.close_by(Initiator::Transport, 500)),
                }
            }
            tokio::select! {
                message = actor.ws.next() => match message {
                    Some(Ok(tungstenite::Message::Binary(bytes))) => actor.noise.push_bytes(&bytes)?,
                    Some(Ok(tungstenite::Message::Ping(bytes))) => {
                        timeout(actor.config.connect_timeout, actor.ws.send(tungstenite::Message::Pong(bytes)))
                            .await.map_err(|_| Error::Timeout)??;
                    }
                    Some(Ok(tungstenite::Message::Pong(_))) => (),
                    Some(Ok(tungstenite::Message::Close(_))) | None => {
                        actor.initiator = Some(Initiator::Transport);
                        return Err(actor.close(428, "Connection Terminated"));
                    }
                    Some(Err(e)) => return Err(e.into()),
                    _ => return Err(actor.close_by(Initiator::Transport, 500)),
                },
                command = commands.recv() => match command {
                    Some(command) => actor.command(command).await?,
                    None => {
                        // Every handle is gone: nothing can use the socket again.
                        actor.request = Some(Request::End);
                        return Err(actor.close_by(Initiator::Local, 428));
                    }
                },
                Some(token) = cancel.recv() => {
                    actor.pending.retain(|_, p| !matches!(&p.kind, PendingKind::Query { token: t, .. } if *t == token));
                },
                _ = maintenance.tick() => actor.maintain().await?,
                _ = heartbeat.tick() => {
                    if actor.last_recv.elapsed() > actor.config.keep_alive_interval + Duration::from_secs(5) {
                        crate::metrics::count("baileys_keepalive_timeouts_total", &[]);
                        return Err(actor.lost());
                    }
                    // Upstream 7.2.3 (#3146): a ping every interval; any reply to it,
                    // an error one too, must come within the interval plus 5 s.
                    let ping = BinaryNode::new("iq").attr("to", "@s.whatsapp.net").attr("type", "get").attr("xmlns", "w:p")
                        .with_content(NodeContent::Children(vec![BinaryNode::new("ping")]));
                    let deadline = actor.config.keep_alive_interval + Duration::from_secs(5);
                    if let Err(error) = actor.internal_query_within(ping, PendingKind::Heartbeat, deadline).await {
                        tracing::error!(?error, "error in sending keep alive");
                        return Err(actor.lost());
                    }
                },
            }
        }
    }.await;
    // Upstream master #3522: measured before the close, which can wait for
    // messages that are still being handled.
    let open_for = actor.opened_at.map(|at| at.elapsed());
    // A close or logout the caller asked for is logged like upstream's
    // end(undefined): no error, though the state still carries 428 or 401.
    match &result {
        Err(_) if actor.close_reply.is_some() => {
            tracing::info!(message = ?actor.close_message, "connection closed by the caller")
        }
        Err(error) => tracing::info!(?error, "connection errored"),
        Ok(()) => tracing::info!("connection closed"),
    }
    // ws destroys the socket on a transport error without emitting 'error',
    // so upstream sees only 'close': Connection Terminated.
    if let Err(Error::WebSocket(error)) = &result
        && transport_closed(error)
    {
        tracing::debug!(%error, "WebSocket transport closed");
        actor.initiator = Some(crate::reconnect::Initiator::Transport);
        result = Err(actor.close(428, "Connection Terminated"));
    }
    let code = result
        .as_ref()
        .err()
        .map(Error::disconnect_code)
        .unwrap_or(428);
    let message = actor.close_message.take().unwrap_or_else(|| match &result {
        Err(Error::Timeout) => "Timed Out".into(),
        Err(Error::WebSocket(error)) => format!("WebSocket Error ({error})"),
        Err(Error::Closed(_)) | Ok(()) => "Connection Closed".into(),
        Err(error) => error.to_string(),
    });
    // Where the site did not say, as upstream's other internal failures:
    // the transport.
    let initiator = actor.initiator.unwrap_or(Initiator::Transport);
    // The app-state syncs of this connection stop (upstream's
    // `appStateConnection += 1`).
    if let Some(inner) = socket_inner.upgrade() {
        // Upstream master #3564: after a logout the server sends nothing
        // again, so what came on this connection is still read.
        if code == 401 {
            inner
                .logged_out_through
                .fetch_max(actor.connection as i64, Ordering::AcqRel);
        }
    }
    // Upstream master #3604 (`onConnectionEnd(isLogout)`): after a logout no
    // history chunk goes on, and none is kept.
    if code == 401 {
        actor.store.history_session().end();
        if super::pending_history::Update::Clear.apply(&mut actor.credentials)
            && let Err(error) = actor.persist().await
        {
            tracing::warn!(?error, "could not clear the kept history chunks");
        }
    }
    if let Some(inner) = socket_inner.upgrade() {
        inner.connection_epoch.fetch_add(1, Ordering::AcqRel);
        // Upstream master #3414: the close waits (two seconds at most) for
        // the messages being handled, so their events come before it. What
        // they ask of this actor meanwhile fails at once, as a send on
        // upstream's closed WebSocket does.
        if inner.open_messages.any(actor.connection) {
            // The connection is gone: `status()` and `open()` see it closing.
            actor
                .shared
                .set_status(super::lifecycle::SocketStatus::Closing);
            for (_, pending) in actor
                .pending
                .extract_if(|_, p| matches!(p.kind, PendingKind::Query { .. }))
            {
                if let PendingKind::Query { reply, .. } = pending.kind {
                    let _ = reply.send(Err(Error::Closed(code)));
                }
            }
            let finished = inner.open_messages.finished(actor.connection);
            tokio::pin!(finished);
            let deadline = tokio::time::sleep(super::incoming_messages::OpenMessages::MAX_WAIT);
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    () = &mut finished => break,
                    () = &mut deadline => {
                        tracing::warn!("messages took too long to finish before the connection closed");
                        break;
                    }
                    command = commands.recv() => match command {
                        // A close the caller asks for now decides what
                        // becomes of the socket, as it would have just after;
                        // the wait ends with it.
                        // A logout needs the connection, as between connections.
                        Some(Command::Close { logout: true, reply, .. }) => {
                            let _ = reply.send(Err(Error::Closed(code)));
                        }
                        Some(Command::Close { reply, .. }) => {
                            actor.ask_during_close(Request::End, reply);
                            break;
                        }
                        Some(Command::Disconnect { destroy, reply }) => {
                            actor.ask_during_close(
                                if destroy { Request::Destroy } else { Request::Disconnect },
                                reply,
                            );
                            break;
                        }
                        Some(Command::WorkerPanicked { worker }) => {
                            tracing::error!(worker, "a worker panicked while the connection closed");
                            actor.worker_panicked = true;
                            break;
                        }
                        Some(command) => command.fail(Error::Closed(code)),
                        None => break,
                    },
                }
            }
        }
    }
    let request = actor.request;
    let worker_panicked = actor.worker_panicked;
    // Upstream 7.3.1: `end()` (a socket made with `Socket::connect`, any
    // close but `disconnect()` and `destroy()`; `Socket::close` on any
    // socket) releases the socket with its connection; `closeConnection`
    // (everything else) keeps the socket, and `destroy()` releases it
    // after. A worker that panicked may have left state half updated, so
    // its socket is released too (Rust-only).
    let last = match request {
        Some(Request::Disconnect) => false,
        Some(Request::End | Request::Destroy) => true,
        _ => !managed || worker_panicked,
    };
    let keeps_socket = !last || request == Some(Request::Destroy);
    let mut media_in_use = false;
    actor.shared.set_status(SocketStatus::Closing);
    // `end()` runs the socket-end handlers before it reports the close,
    // `destroy()` after.
    if last && request != Some(Request::Destroy) {
        super::lifecycle::release_socket_state(
            socket_inner.upgrade().as_deref(),
            retry_manager.as_ref(),
            &retry_requests,
        )
        .await;
    }
    if let Some(inner) = socket_inner.upgrade() {
        inner.active_receipts.store(false, Ordering::Relaxed);
        if let Ok(mut refresh) = inner.reachout_refresh.lock() {
            refresh.connection_ended();
        }
        // Upstream clears them at every `connection: 'close'`.
        if let Some(sync) = inner.app_state_sync.get() {
            sync.take_blocked_collections().await;
        }
        if let Ok(mut privacy) = inner.privacy_settings.lock() {
            *privacy = None;
        }
        if keeps_socket {
            // The media_conn host belongs to one connection (7.3.1). A
            // refresh in flight holds the cache until its query fails
            // below, so the task resets it after this actor then.
            match inner.media_cache.try_lock() {
                Ok(mut cache) => *cache = Default::default(),
                Err(_) => media_in_use = true,
            }
            if let Ok(mut host) = inner.media_host.write() {
                *host = None;
            }
        }
    }
    if actor.events.is_buffering() {
        // The offline batch never finished; release what was buffered, before
        // the close, on every socket (upstream master #3317, 93629ad3): those
        // stanzas were acked, so the server won't send them again.
        if let Err(error) = actor.events.flush() {
            tracing::error!(?error, "flushing buffered events at the close failed");
        }
    }
    // Before the close is announced: a reconnect reads the stored credentials.
    let unanswered: Vec<_> = actor
        .pending
        .extract_if(|_, p| matches!(p.kind, PendingKind::PairingCode { .. }))
        .collect();
    for (_, pending) in unanswered {
        if let PendingKind::PairingCode {
            code: pairing_code,
            me,
            previous,
            reply,
        } = pending.kind
        {
            if let Err(error) = actor.undo_pairing_code(&pairing_code, &me, *previous).await {
                tracing::warn!(?error, "failed to take back the pairing code");
            }
            let _ = reply.send(Err(Error::Closed(code)));
        }
    }
    let initiated_by = keeps_socket.then_some(initiator);
    actor.shared.set_last(super::lifecycle::Disconnect {
        code,
        message: message.clone(),
        initiated_by,
    });
    actor.shared.set_status(if keeps_socket {
        SocketStatus::Closed
    } else {
        SocketStatus::Destroyed
    });
    actor.state.send_replace(ConnectionState::Closed {
        code,
        message: message.clone(),
        initiated_by,
    });
    actor.emit(Event::Connection(ConnectionState::Closed {
        code,
        message: message.clone(),
        initiated_by,
    }));
    if request == Some(Request::Destroy) {
        super::lifecycle::release_socket_state(
            socket_inner.upgrade().as_deref(),
            retry_manager.as_ref(),
            &retry_requests,
        )
        .await;
        actor.shared.set_status(SocketStatus::Destroyed);
    }
    for (_, pending) in actor.pending.drain() {
        if let PendingKind::Query { reply, .. } = pending.kind {
            let _ = reply.send(Err(Error::Closed(code)));
        }
    }
    tracing::debug!(status_code = code, "WhatsApp connection closed");
    let _ = timeout(actor.config.connect_timeout, actor.ws.close(None)).await;
    if let Some(reply) = actor.close_reply.take() {
        let _ = reply.send(Ok(()));
    }
    super::lifecycle::Outcome {
        code,
        message,
        initiator,
        request,
        opened: actor.opened,
        open_for,
        last,
        epoch: actor.epoch,
        media_in_use,
    }
}
impl Actor<'_> {
    /// A close or disconnect asked for while this connection closes: a
    /// release (end, logout, destroy) wins over keeping the socket.
    fn ask_during_close(
        &mut self,
        request: super::lifecycle::Request,
        reply: oneshot::Sender<Result<(), Error>>,
    ) {
        use super::lifecycle::Request;
        if self.request.is_none() || !matches!(request, Request::Disconnect) {
            self.request = Some(request);
        }
        match self.close_reply.take() {
            Some(earlier) => {
                let _ = earlier.send(Ok(()));
                self.close_reply = Some(reply);
            }
            None => self.close_reply = Some(reply),
        }
    }
    /// Upstream master #3273's `syncAppStateInBackground`, on its own task.
    fn start_background_app_state_sync(&self) {
        if let Some(inner) = self.socket_inner.upgrade() {
            super::supervisor::detach("background app-state sync", async move {
                (super::Socket { inner })
                    .sync_app_state_in_background()
                    .await;
            });
        }
    }
    fn emit(&self, event: Event) {
        let _ = self.events.send(event);
    }
    fn tag(&mut self) -> Result<String, Error> {
        let n = self.epoch;
        self.epoch = self.epoch.checked_add(1).ok_or(Error::TagExhausted)?;
        Ok(format!("{}internal-{n}", self.prefix))
    }
    /// Ask for the next batch of the offline catch-up. A request that fails
    /// to send is retried after the debounce, as the server holds everything
    /// after the current batch until it is asked again.
    /// An error that ends the connection still does, as before: the next
    /// connection starts the catch-up again.
    async fn request_offline_batch(&mut self) -> Result<(), Error> {
        self.offline_batches.since_request = 0;
        self.offline_batches.deadline = None;
        let request = BinaryNode::new("ib").with_content(NodeContent::Children(vec![
            BinaryNode::new("offline_batch")
                .attr("count", crate::defaults::OFFLINE_BATCH_SIZE.to_string()),
        ]));
        match self.send(&request).await {
            Err(error) if error.ends_connection() => Err(error),
            Err(error) => {
                tracing::warn!(?error, "failed to request offline batch");
                self.offline_batches.failed();
                Ok(())
            }
            Ok(()) => Ok(()),
        }
    }
    async fn send(&mut self, node: &BinaryNode) -> Result<(), Error> {
        tracing::trace!(xml = %node.to_tree_string(), "xml send");
        let wire = self.noise.encode_frame(&binary::encode(node)?)?;
        timeout(
            self.config.connect_timeout,
            self.ws.send(tungstenite::Message::Binary(wire.into())),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        Ok(())
    }
    async fn persist(&mut self) -> Result<(), Error> {
        save_credentials(self.store.clone(), self.credentials.clone()).await?;
        self.emit(Event::CredentialsUpdated);
        Ok(())
    }
    /// Put back what a pairing code request replaced, unless a later request
    /// has replaced it again. Otherwise the next connection would see an
    /// account that was never linked.
    async fn undo_pairing_code(
        &mut self,
        code: &str,
        me: &Option<crate::auth::Contact>,
        previous: (Option<crate::auth::Contact>, Option<String>),
    ) -> Result<(), Error> {
        if self.credentials.pairing_code.as_deref() == Some(code) && self.credentials.me == *me {
            (self.credentials.me, self.credentials.pairing_code) = previous;
            self.persist().await?;
        }
        Ok(())
    }
    /// The server retires the registration material of an unpaired companion.
    /// WhatsApp Web makes a new adv secret and shows the same reference again
    /// (upstream 7.2.1, #3020).
    async fn refresh_registration(&mut self, node: &BinaryNode) -> Result<(), Error> {
        if node.child("companion_reg_refresh").is_none()
            && node.child("pair-device-rotate-qr").is_none()
        {
            tracing::warn!(attrs = ?node.attrs, "companion_reg_refresh without an expected child, ignoring");
            return Ok(());
        }
        // A linked session, or a pending pairing code, uses the current secret.
        if self.credentials.me.is_some() {
            tracing::debug!(
                "ignoring companion_reg_refresh: pairing already completed or in progress"
            );
            return Ok(());
        }
        self.credentials.adv_secret_key = crate::auth::new_adv_secret_key()?;
        self.persist().await?;
        tracing::info!("rotated adv secret on companion_reg_refresh");
        self.show_qr();
        Ok(())
    }
    fn show_qr(&self) {
        if let Some(reference) = &self.qr_shown {
            self.emit(Event::Qr(connection::pairing_qr(
                reference,
                &self.credentials,
                &self.config.payload.browser,
            )));
        }
    }
    async fn internal_query(&mut self, node: BinaryNode, kind: PendingKind) -> Result<(), Error> {
        let within = self.config.query_timeout;
        self.internal_query_within(node, kind, within).await
    }
    async fn internal_query_within(
        &mut self,
        mut node: BinaryNode,
        kind: PendingKind,
        within: Duration,
    ) -> Result<(), Error> {
        let id = self.tag()?;
        node.attrs.insert("id".into(), id.clone());
        self.pending.insert(
            id,
            Pending {
                kind,
                deadline: Instant::now() + within,
            },
        );
        self.send(&node).await
    }
    async fn command(&mut self, command: Command) -> Result<(), Error> {
        match command {
            Command::AppStateKeys { keys, reply } => {
                let store = self.store.clone();
                let mut credentials = self.credentials.clone();
                let prepared = tokio::task::spawn_blocking(move || {
                    store.transaction_with_error(|tx| {
                        use base64::{Engine, engine::general_purpose::STANDARD};
                        let mut received = vec![];
                        for key in keys {
                            let id = key.key_id.and_then(|k| k.key_id).ok_or(
                                crate::messages::Error::Envelope("missing app-state key id"),
                            )?;
                            let id = STANDARD.encode(id);
                            // A key id can be shared again with a different key;
                            // both are kept (upstream 7.3.0, 0d46ab01).
                            if crate::app_state::store_sync_key(tx, &id, key.key_data)? {
                                tracing::warn!(
                                    key_id = %id,
                                    "app state sync key id shared again with different key data, keeping both"
                                );
                            }
                            received.push(id);
                        }
                        // Upstream master #3289: the newest key by epoch, not
                        // the last one received; the phone can send old keys
                        // again on request.
                        credentials.my_app_state_key_id = crate::app_state::newest_sync_key_id(
                            credentials.my_app_state_key_id.as_deref().filter(|id| !id.is_empty()),
                            &received,
                        );
                        tx.save_credentials(&credentials)?;
                        Ok::<_, Error>(credentials)
                    })
                })
                .await
                .map_err(|_| Error::Task);
                let result = match prepared {
                    Ok(Ok(credentials)) => {
                        self.credentials = credentials;
                        self.emit(Event::CredentialsUpdated);
                        Ok(())
                    }
                    Ok(Err(error)) | Err(error) => Err(error),
                };
                let _ = reply.send(result);
            }
            Command::PushName { name, reply } => {
                let result = if let Some(me) = self.credentials.me.as_mut() {
                    if me.name.as_ref() == Some(&name) {
                        Ok(())
                    } else {
                        me.name = Some(name.clone());
                        // As upstream, tell the server the new name; a failed
                        // send is only logged. Upstream also sends a bare
                        // `<presence/>` on credential updates without `me`;
                        // that is not copied.
                        tracing::debug!(name, "updated pushName");
                        let node = self.name_presence(&name);
                        if let Err(error) = self.send(&node).await {
                            tracing::warn!(
                                ?error,
                                "error in sending presence update on name change"
                            );
                        }
                        self.persist().await
                    }
                } else {
                    Err(Error::Config)
                };
                let _ = reply.send(result);
            }
            Command::MeUsername { username, reply } => {
                let result = match self.credentials.me.as_mut() {
                    Some(me) if me.username.clone().flatten() != username => {
                        me.username = username.map(Some);
                        self.persist().await
                    }
                    _ => Ok(()),
                };
                let _ = reply.send(result);
            }
            Command::NctSalt {
                salt,
                only_if_absent,
                reply,
            } => {
                let result = if only_if_absent && self.credentials.nct_salt.is_some() {
                    Ok(())
                } else {
                    self.credentials.nct_salt = salt.map(|s| s.0.clone());
                    self.persist().await
                };
                let _ = reply.send(result);
            }
            Command::UnarchiveChats { value, reply } => {
                self.credentials.account_settings = auth::AccountSettings {
                    unarchive_chats: value,
                    ..Default::default()
                };
                let result = self.persist().await;
                let _ = reply.send(result);
            }
            Command::UploadPreKeys { count, reply } => {
                // A caller arriving during an upload waits for it instead of starting another.
                // An upload that outlived its timeout no longer counts, as upstream.
                let busy = self.upload_busy();
                self.upload_waiters.push(reply);
                if !busy {
                    self.upload(count, 0, After::Waiters, None).await?;
                }
            }
            Command::DigestKeyBundle { reply } => {
                self.digest_waiters.push(reply);
                self.start_digest().await?;
            }
            Command::SignedPreKey { key, reply } => {
                self.credentials.signed_pre_key = *key;
                let result = self.persist().await;
                if result.is_ok() {
                    self.emit(Event::CredentialsUpdated);
                }
                let _ = reply.send(result);
            }
            Command::DisappearingMode { mode, reply } => {
                let settings = &mut self.credentials.account_settings;
                let Some(mode) = crate::account_notifications::with_disappearing_mode(
                    settings.default_disappearing_mode.as_ref(),
                    mode,
                ) else {
                    let _ = reply.send(Ok(false));
                    return Ok(());
                };
                settings.default_disappearing_mode = Some(mode);
                let result = self.persist().await.map(|()| true);
                let _ = reply.send(result);
            }
            Command::RecordHistory {
                key,
                timestamp,
                reply,
            } => {
                let latest = self.credentials.processed_history_messages.is_empty();
                self.credentials
                    .processed_history_messages
                    .push(auth::MinimalMessage {
                        key,
                        message_timestamp: timestamp,
                    });
                let result = self.persist().await.map(|()| latest);
                let _ = reply.send(result);
            }
            Command::PendingHistory { update, reply } => {
                let changed = update.apply(&mut self.credentials);
                let result = if changed {
                    self.persist().await
                } else {
                    Ok(())
                };
                let _ = reply.send(result);
            }
            Command::IncrementAccountSync {
                only_first: true,
                reply,
            } if self.credentials.account_sync_counter > 0 => {
                let _ = reply.send(Ok(()));
            }
            Command::BackgroundAppStateSync => self.start_background_app_state_sync(),
            Command::IncrementAccountSync { reply, .. } => {
                let result =
                    if let Some(counter) = self.credentials.account_sync_counter.checked_add(1) {
                        self.credentials.account_sync_counter = counter;
                        // Upstream master #3524 (`creds.update` with a
                        // counter): the first sync's settings have all come.
                        self.events.finish_first_sync();
                        self.persist().await
                    } else {
                        Err(Error::Config)
                    };
                let _ = reply.send(result);
            }
            Command::Presence {
                presence,
                to,
                reply,
            } => {
                let result = self.presence(presence, to.as_deref(), false).await;
                let _ = reply.send(result);
            }
            Command::ServerProps { props, reply } => {
                if self.credentials.last_prop_hash.as_deref() != Some(props.hash.as_str()) {
                    self.credentials.last_prop_hash = Some(props.hash.clone());
                }
                self.credentials.server_props = Some(props);
                let result = self.persist().await;
                let _ = reply.send(result);
            }
            Command::RetryReceipt {
                node,
                count,
                include_keys,
                reason,
                status_class,
                connection,
                reply,
            } => {
                // Upstream master #3384: a socket that replaced the one the
                // message came on may use the same pre-key IDs by now.
                if connection != self.connection {
                    tracing::debug!(id = ?node.attrs.get("id"), "Connection closed, skipping retry");
                    let _ = reply.send(Err(Error::Closed(428)));
                    return Ok(());
                }
                let store = self.store.clone();
                let prepared = tokio::task::spawn_blocking(move || {
                    let build = |credentials: &Credentials,
                                 prekey: Option<(u32, &crate::crypto::KeyPair)>|
                     -> Result<BinaryNode, Error> {
                        let mut receipt = crate::retry::request::receipt(
                            &node,
                            node.attrs.get("id").ok_or(Error::Config)?,
                            count,
                            credentials,
                            prekey,
                            reason,
                        )?;
                        if status_class {
                            receipt.attrs.insert("class".into(), "status".into());
                        }
                        binary::encode(&receipt)?;
                        Ok(receipt)
                    };
                    // Set once the credentials are read: a failure after it is
                    // one of making or saving the key (upstream saves it at the
                    // commit of its transaction).
                    let mut ready: Option<Credentials> = None;
                    let result = store.transaction_with_error(|tx| {
                        let credentials = tx.load_credentials()?;
                        // Device identity is required even on the no-key first-attempt path.
                        credentials
                            .account
                            .as_ref()
                            .ok_or(crate::relay::Error::Identity)?;
                        ready = Some(credentials.clone());
                        let prekey = if include_keys {
                            // Upstream master #3397: always a new key. The
                            // unconfirmed ones may be in an upload, and a
                            // one-time key must have one reader.
                            let batch = tx.allocate_fresh_prekeys(1)?;
                            let id = batch.first_pre_key_id;
                            let values = tx.get(KeyCategory::PreKey, &[id.to_string()])?;
                            let pair = match values.get(&id.to_string()) {
                                Some(KeyValue::PreKey(pair)) => pair.clone(),
                                _ => {
                                    return Err(auth::Error::InvalidCredentials(
                                        "missing retry prekey",
                                    )
                                    .into());
                                }
                            };
                            tx.mark_prekeys_uploaded(batch.last_pre_key_id)?;
                            Some((id, pair))
                        } else {
                            None
                        };
                        let receipt =
                            build(&credentials, prekey.as_ref().map(|(id, pair)| (*id, pair)))?;
                        Ok::<_, Error>((receipt, tx.load_credentials()?, include_keys))
                    });
                    match (result, ready) {
                        (Ok(done), _) => Ok(done),
                        // Upstream master #3384: the key wasn't saved, so the
                        // sender couldn't decrypt a message sent with it. It can
                        // still resend, as it does for a first retry receipt,
                        // which has no keys.
                        (Err(error), Some(credentials)) if include_keys => {
                            tracing::error!(
                                ?error,
                                id = ?node.attrs.get("id"),
                                "failed to save the pre-key, sending the retry receipt without keys"
                            );
                            Ok((build(&credentials, None)?, credentials, false))
                        }
                        (Err(error), _) => Err(error),
                    }
                })
                .await
                .map_err(|_| Error::Task);
                match prepared {
                    Ok(Ok((receipt, credentials, saved_key))) => {
                        self.credentials = credentials;
                        if saved_key {
                            self.emit(Event::CredentialsUpdated);
                        }
                        let result = self.send(&receipt).await;
                        if result.is_ok() {
                            crate::metrics::count(
                                "baileys_retry_receipts_total",
                                &[("direction", "sent")],
                            );
                        }
                        if result.is_err() {
                            let _ = reply.send(Err(Error::Closed(428)));
                            result?;
                        } else {
                            let _ = reply.send(Ok(()));
                        }
                    }
                    Ok(Err(error)) | Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                }
            }
            Command::Query {
                node,
                token,
                timeout: limit,
                reply,
            } => {
                if reply.is_closed() {
                    return Ok(());
                }
                let id = node.attrs.get("id").ok_or(Error::Config)?.clone();
                // Upstream 7.1.0 rejects a tag already waiting for its answer
                // with a 409 rather than letting the two waiters race.
                if self.pending.contains_key(&id) {
                    let _ = reply.send(Err(Error::DuplicateQuery { msg_id: id }));
                    return Ok(());
                }
                if self.pending.len() >= self.config.max_pending_queries {
                    let _ = reply.send(Err(Error::PendingLimit));
                    return Ok(());
                }
                if limit.is_zero() {
                    tracing::warn!(msg_id = %id, "timed out waiting for message");
                    let _ = reply.send(Err(Error::QueryTimeout {
                        msg_id: id,
                        timeout_ms: 0,
                    }));
                    return Ok(());
                }
                self.pending.insert(
                    id,
                    Pending {
                        kind: PendingKind::Query {
                            token,
                            reply,
                            timeout: limit,
                        },
                        deadline: Instant::now() + limit,
                    },
                );
                self.send(&node).await?;
            }
            Command::Send { node, reply } => {
                let result = self.send(&node).await;
                if result.is_err() {
                    let _ = reply.send(Err(Error::Closed(428)));
                    result?;
                } else {
                    let _ = reply.send(Ok(()));
                }
            }
            Command::PairingCode { phone, code, reply } => {
                if reply.is_closed() {
                    return Ok(());
                }
                if matches!(*self.state.borrow(), ConnectionState::Open) {
                    let _ = reply.send(Err(Error::Config));
                    return Ok(());
                }
                let mut credentials = self.credentials.clone();
                let browser = self.config.payload.browser.clone();
                let id = self.tag()?;
                let request_id = id.clone();
                let result = tokio::task::spawn_blocking(move || {
                    let (code, node) = connection::pairing_code_request(
                        &mut credentials,
                        &phone,
                        code.as_deref(),
                        &browser,
                        &request_id,
                    )?;
                    Ok::<_, connection::Error>((credentials, code, node))
                })
                .await
                .map_err(|_| Error::Task)?;
                match result {
                    Ok((credentials, code, node)) => {
                        let previous = Box::new((
                            self.credentials.me.take(),
                            self.credentials.pairing_code.take(),
                        ));
                        self.credentials = credentials;
                        // Wait for the reply, as WhatsApp Web (upstream 7.2.1,
                        // #3016): a code the server refused can never link.
                        self.pending.insert(
                            id,
                            Pending {
                                kind: PendingKind::PairingCode {
                                    code,
                                    me: Box::new(self.credentials.me.clone()),
                                    previous,
                                    reply,
                                },
                                deadline: Instant::now() + self.config.query_timeout,
                            },
                        );
                        self.persist().await?;
                        self.send(&node).await?;
                    }
                    Err(e) => {
                        let _ = reply.send(Err(e.into()));
                    }
                }
            }
            Command::OfflineDrained { connection } => {
                if connection == self.connection && self.offline_end_deadline.take().is_some() {
                    self.report_offline_end();
                }
            }
            Command::WorkerPanicked { worker } => {
                self.initiator = Some(crate::reconnect::Initiator::Local);
                self.worker_panicked = true;
                return Err(self.close(
                    super::supervisor::STATUS,
                    super::supervisor::close_message(worker),
                ));
            }
            Command::Close {
                logout,
                remove,
                reply,
            } => {
                self.close_reply = Some(reply);
                self.initiator = Some(crate::reconnect::Initiator::Local);
                self.request = Some(if logout {
                    super::lifecycle::Request::Logout
                } else {
                    super::lifecycle::Request::End
                });
                if remove && let Some(me) = &self.credentials.me {
                    let jid = me.id.clone();
                    let id = self.tag()?;
                    self.send(
                        &BinaryNode::new("iq")
                            .attr("to", "@s.whatsapp.net")
                            .attr("type", "set")
                            .attr("id", id)
                            .attr("xmlns", "md")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("remove-companion-device")
                                    .attr("jid", jid)
                                    .attr("reason", "user_initiated"),
                            ])),
                    )
                    .await?;
                }
                return Err(if logout {
                    self.close(401, "Intentional Logout")
                } else {
                    self.close(428, "Connection Closed")
                });
            }
            // A connection is running already: answer once it opens.
            Command::Connect { reply } => self.shared.wait(reply),
            Command::Disconnect { destroy, reply } => {
                self.close_reply = Some(reply);
                self.initiator = Some(crate::reconnect::Initiator::Local);
                self.request = Some(if destroy {
                    super::lifecycle::Request::Destroy
                } else {
                    super::lifecycle::Request::Disconnect
                });
                return Err(self.close(
                    428,
                    if destroy {
                        "Socket destroyed"
                    } else {
                        "Disconnected"
                    },
                ));
            }
        }
        Ok(())
    }
    async fn node(&mut self, node: BinaryNode) -> Result<(), Error> {
        tracing::trace!(xml = %node.to_tree_string(), "recv xml");
        if let Some(id) = node.attrs.get("id")
            && let Some(pending) = self.pending.remove(id)
        {
            self.response(pending.kind, node.clone()).await?;
        }
        if node.tag == "notification"
            && node
                .attrs
                .get("type")
                .is_some_and(|t| t == "companion_reg_refresh")
        {
            self.refresh_registration(&node).await?;
        }
        // The path a stanza is processed on: normally its own tag.
        let kind = super::dispatch::kind(&node);
        let admission = if matches!(kind, "message" | "receipt" | "notification" | "call") {
            super::dispatch::admission(
                &node,
                self.credentials.me.as_ref(),
                &self.config.should_ignore_jid,
            )
        } else {
            super::dispatch::Admission::Online
        };
        let ignored = admission == super::dispatch::Admission::Ignored;
        if ignored {
            // Upstream 7.3.0 (9cb5a16c): a plain ack. Ignoring a chat is the
            // caller's choice, not a failure to report to the server.
            let ack = crate::receipts::acknowledgement(
                &node,
                None,
                self.credentials.me.as_ref().map(|m| m.id.as_str()),
            );
            if let Err(error) = self.send(&ack).await {
                tracing::warn!(?error, "ignored node acknowledgement failed");
            }
        }
        let queued = admission == super::dispatch::Admission::Offline
            && match kind {
                "message" => self.messages.is_some(),
                "receipt" => self.receipts.is_some(),
                "call" => self.calls.is_some(),
                "notification" => {
                    super::dispatch::worker_notification(&node, &self.config)
                        || (node.attrs.get("type").is_some_and(|t| t == "mediaretry")
                            && self.config.process_media_notifications)
                }
                _ => false,
            };
        if queued {
            let _ = self.offline.send((node.clone(), self.connection));
        }
        if !ignored
            && !queued
            && node.tag == "receipt"
            && let Some(sender) = &self.receipts
        {
            let _ = sender.send(super::dispatch::OnlineNode {
                node: node.clone(),
                scope: self.events.node_scope(),
                connection: self.connection,
            });
        }
        if !ignored
            && !queued
            && kind == "message"
            && let Some(sender) = &self.messages
        {
            let _ = sender.send(super::dispatch::OnlineNode {
                node: node.clone(),
                scope: self.events.node_scope(),
                connection: self.connection,
            });
        }
        if !ignored
            && !queued
            && node.tag == "call"
            && let Some(sender) = &self.calls
        {
            let _ = sender.send(super::dispatch::OnlineNode {
                node: node.clone(),
                scope: self.events.node_scope(),
                connection: self.connection,
            });
        }
        match node.tag.as_str() {
            _ if ignored || queued => (),
            "presence" | "chatstate" => {
                match super::presence::decode(&node, &self.config.should_ignore_jid) {
                    Ok(Some(update)) => self.emit(Event::PresenceUpdated(update)),
                    Ok(None) => (),
                    Err(error) => tracing::warn!(?error, "invalid presence node"),
                }
            }
            "ack"
                if self.config.process_messages
                    && node.attrs.get("class").is_some_and(|c| c == "message") =>
            {
                // Bad acknowledgements run beside stanza processing, as upstream's listener.
                if let Some(inner) = self.socket_inner.upgrade() {
                    let ack = node.clone();
                    super::supervisor::detach("bad ack", async move {
                        if let Err(error) = (super::Socket { inner }).handle_bad_ack(&ack).await {
                            tracing::error!(?error, "unexpected error in 'handling bad ack'");
                        }
                    });
                }
            }
            "stream:error" => {
                // As upstream, the whole node: its code and the reason's
                // attributes (a conflict's type) say why the server ended it.
                tracing::error!(
                    reason_node = ?node.all_children().first().map(|n| &n.tag),
                    full_error_node = %node.to_tree_string(),
                    "stream errored out"
                );
                let (code, reason) = connection::stream_error(&node);
                self.initiator = Some(crate::reconnect::Initiator::Server);
                return Err(self.close(code, format!("Stream Errored ({reason})")));
            }
            "failure" => {
                // Upstream v7.4.0 (#3397, e46b6644): why the login was
                // refused, in an update of its own just before the close.
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0.0, |d| d.as_millis() as f64);
                self.emit(Event::LoginFailed(
                    crate::account_notifications::parse_login_failure(&node, now_ms),
                ));
                let code = node
                    .attrs
                    .get("reason")
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(500);
                self.initiator = Some(crate::reconnect::Initiator::Server);
                return Err(self.close(code, "Connection Failure"));
            }
            "xmlstreamend" => {
                self.initiator = Some(crate::reconnect::Initiator::Server);
                return Err(self.close(428, "Connection Terminated by Server"));
            }
            "success" => {
                self.update_server_time(&node);
                if self.initializing || matches!(*self.state.borrow(), ConnectionState::Open) {
                    return Ok(());
                }
                self.initializing = true;
                self.qr_deadline = None;
                self.qr_refs.clear();
                self.qr_shown = None;
                let me = self.credentials.me.as_mut().ok_or(Error::Closed(500))?;
                // Upstream master #3595 (7002ec6a): saved, and emitted, only
                // when the server gives a new or changed LID.
                let lid = node.attrs.get("lid").cloned();
                if me.lid != lid {
                    me.lid = lid;
                    self.persist().await?;
                }
                if let Some(me) = &self.credentials.me
                    && let Some(lid) = &me.lid
                {
                    let mapping = crate::signal::mapping::Mapping {
                        pn: me.id.clone(),
                        lid: lid.clone(),
                    };
                    // The socket's own repository, so its long-lived mapping
                    // cache sees the new own pair (upstream has one LID mapping
                    // store per socket, #3578).
                    let repository = match self.socket_inner.upgrade() {
                        Some(inner) => inner.decryptor.direct.clone(),
                        None => crate::signal::direct::Repository::new(self.store.clone()),
                    };
                    let outcome = tokio::task::spawn_blocking(move || {
                        repository
                            .lid_mapping()
                            .store_mappings(std::slice::from_ref(&mapping))?;
                        // Upstream master #3269: our own device list is no longer
                        // replaced with only this device; the migration fills in a
                        // list that lacks the phone (device 0).
                        repository.migrate_session(&mapping.pn, &mapping.lid)?;
                        Ok::<_, crate::signal::Error>(())
                    })
                    .await
                    .map_err(|_| Error::Task)
                    .and_then(|result| result.map_err(Error::Signal));
                    match outcome {
                        Ok(()) => tracing::info!(
                            my_pn = %me.id,
                            my_lid = %lid,
                            "Own LID session created successfully"
                        ),
                        Err(error) => {
                            tracing::error!(?error, lid = %lid, "Failed to create own LID session")
                        }
                    }
                }
                if self.config.initialize_session {
                    self.count_pre_keys(false).await?;
                } else {
                    self.open().await?;
                }
            }
            "iq" if node.child("pair-device").is_some()
                && node.attrs.get("type").is_some_and(|v| v == "set") =>
            {
                let id = node.attrs.get("id").ok_or(Error::Closed(500))?;
                self.send(
                    &BinaryNode::new("iq")
                        .attr("to", "@s.whatsapp.net")
                        .attr("type", "result")
                        .attr("id", id),
                )
                .await?;
                self.qr_refs = node
                    .child("pair-device")
                    .ok_or(Error::Closed(500))?
                    .children("ref")
                    .filter_map(|n| match &n.content {
                        Some(NodeContent::Bytes(b)) => {
                            Some(String::from_utf8_lossy(b).into_owned())
                        }
                        Some(NodeContent::Text(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .collect();
                self.qr_first = true;
                self.next_qr()?;
            }
            "iq" if node.child("pair-success").is_some() => {
                self.update_server_time(&node);
                let pairing = connection::configure_successful_pairing(&node, &self.credentials)
                    .inspect_err(|error| tracing::info!(?error, "error in pairing"))?;
                tracing::info!(
                    me = %pairing.me.id,
                    platform = ?pairing.platform,
                    "pairing configured successfully, expect to restart the connection..."
                );
                let old_name = self.credentials.me.as_ref().and_then(|m| m.name.clone());
                pairing.apply(&mut self.credentials);
                if let Some(account) = &self.credentials.account {
                    crate::prekeys::mark_newly_paired(&self.store, account);
                }
                self.persist().await?;
                self.qr_refs.clear();
                self.qr_shown = None;
                self.qr_deadline = None;
                self.emit(Event::PairingComplete);
                // Upstream's creds.update handler sends a business account's
                // name before the pairing reply.
                if let Some(name) = self.credentials.me.as_ref().and_then(|m| m.name.clone())
                    && Some(&name) != old_name.as_ref()
                {
                    tracing::debug!(name, "updated pushName");
                    let node = self.name_presence(&name);
                    if let Err(error) = self.send(&node).await {
                        tracing::warn!(?error, "error in sending presence update on name change");
                    }
                }
                self.send(&pairing.reply).await?;
                self.unified_session().await?;
            }
            "notification" if super::dispatch::worker_notification(&node, &self.config) => {
                if let Some(sender) = &self.notifications {
                    let _ = sender.send(super::dispatch::OnlineNode {
                        node: node.clone(),
                        scope: self.events.node_scope(),
                        connection: self.connection,
                    });
                }
            }
            "notification"
                if node.attrs.get("type").is_some_and(|s| s == "mediaretry")
                    && self.config.process_media_notifications =>
            {
                let _scope = self.events.node_scope();
                match crate::media::decode_retry(&node) {
                    Ok(event) => self.emit(Event::MediaUpdated(vec![event])),
                    Err(error) => tracing::debug!(?error, "media notification decode failed"),
                }
                let ack = crate::receipts::acknowledgement(&node, None, None);
                self.send(&ack).await?;
            }
            "notification" if node.child("link_code_companion_reg").is_some() => {
                let _scope = (admission == super::dispatch::Admission::Online)
                    .then(|| self.events.node_scope());
                // Only the phone's answer to our code is a key exchange. An earlier
                // notification, with just a reference, is acked (upstream 7.2.2, #3104).
                let hello = node
                    .child("link_code_companion_reg")
                    .and_then(|reg| reg.attrs.get("stage"))
                    .is_some_and(|stage| stage == "primary_hello");
                let finished = if hello {
                    let credentials = self.credentials.clone();
                    let notification = node.clone();
                    let id = self.tag()?;
                    tokio::task::spawn_blocking(move || {
                        connection::pairing_code_finish(&credentials, &notification, &id).map(Some)
                    })
                    .await
                    .map_err(|_| Error::Task)?
                } else {
                    Ok(None)
                };
                match finished {
                    Ok(None) => {}
                    Ok(Some(finish)) => {
                        self.credentials.adv_secret_key = finish.adv_secret_key;
                        self.persist().await?;
                        self.internal_query(finish.node, PendingKind::CodeFinish)
                            .await?;
                    }
                    // processNodeWithBuffer catches a failing notification
                    // handler (onUnexpectedError) and the ack still goes out,
                    // so the connection stays up for the pair-success.
                    Err(error) => {
                        tracing::error!(?error, "unexpected error in 'handling notification'")
                    }
                }
                if let (Some(id), Some(from)) = (node.attrs.get("id"), node.attrs.get("from")) {
                    let mut ack = BinaryNode::new("ack")
                        .attr("id", id)
                        .attr("to", from)
                        .attr("class", "notification");
                    for key in ["participant", "recipient", "type"] {
                        if let Some(value) = node.attrs.get(key).filter(|s| !s.is_empty()) {
                            ack.attrs.insert(key.into(), value.clone());
                        }
                    }
                    self.send(&ack).await?;
                }
            }
            // Upstream's handleNotification acks every notification, whatever
            // processNotification made of it (status, contacts, ...). Unacked,
            // the server redelivers it and ends the stream with an <ack> error.
            // App-state and media-retry ones follow their own options: with
            // those off, the caller acks them.
            "notification"
                if self.config.process_notifications
                    && !node
                        .attrs
                        .get("type")
                        .is_some_and(|t| t == "server_sync" || t == "mediaretry") =>
            {
                self.send(&crate::receipts::acknowledgement(&node, None, None))
                    .await?;
            }
            "ib" => {
                if node.child("downgrade_webclient").is_some() {
                    self.initiator = Some(crate::reconnect::Initiator::Server);
                    return Err(self.close(411, "Multi-device beta not joined"));
                }
                if let Some(kind) = node
                    .child("dirty")
                    .and_then(|d| d.attrs.get("type"))
                    .filter(|t| !matches!(t.as_str(), "account_sync" | "groups"))
                {
                    tracing::info!(r#type = %kind, "received unknown sync");
                }
                if let Some(dirty) = crate::chats::account_sync_dirty(
                    &node,
                    self.credentials.last_account_sync_timestamp,
                ) {
                    if let Some(from) = dirty.clean_from {
                        tracing::info!(from_timestamp = from, "clean dirty bits account_sync");
                        let id = self.tag()?;
                        self.send(&crate::chats::clean_dirty_bits_node(
                            "account_sync",
                            Some(&from.to_string()),
                            &id,
                        ))
                        .await?;
                    }
                    self.credentials.last_account_sync_timestamp =
                        dirty.last_account_sync_timestamp;
                    self.persist().await?;
                } else if node
                    .child("dirty")
                    .is_some_and(|d| d.attrs.get("type").is_some_and(|t| t == "groups"))
                    && let Some(inner) = self.socket_inner.upgrade()
                {
                    super::supervisor::detach("groups dirty", async move {
                        if let Err(error) = (super::Socket { inner }).handle_groups_dirty().await {
                            tracing::warn!(?error, "groups dirty refresh failed");
                        }
                    });
                } else if node
                    .child("dirty")
                    .is_some_and(|d| d.attrs.get("type").is_some_and(|t| t == "communities"))
                    && let Some(inner) = self.socket_inner.upgrade()
                {
                    super::supervisor::detach("communities dirty", async move {
                        if let Err(error) =
                            (super::Socket { inner }).handle_communities_dirty().await
                        {
                            tracing::warn!(?error, "communities dirty refresh failed");
                        }
                    });
                }
                if let Some(preview) = node.child("offline_preview") {
                    tracing::info!(attrs = ?preview.attrs, "offline preview received");
                    self.offline_batches = OfflineCatchUp {
                        active: true,
                        ..Default::default()
                    };
                    self.request_offline_batch().await?;
                }
                if let Some(bytes) = node
                    .child("edge_routing")
                    .and_then(|n| n.child_buffer("routing_info"))
                {
                    self.credentials.routing_info = Some(bytes.to_vec());
                    self.persist().await?;
                }
                if let Some(offline) = node.child("offline") {
                    self.offline_batches = OfflineCatchUp::default();
                    let count = offline
                        .attrs
                        .get("count")
                        .and_then(|n| n.parse::<u64>().ok())
                        .unwrap_or(0);
                    tracing::info!("handled {count} offline messages/notifications");
                    if self.events.start_initial_sync() {
                        let recent = proto::message::HistorySyncNotification {
                            sync_type: Some(3),
                            ..Default::default()
                        };
                        let will_sync = self.config.history_policy.should_process(&recent);
                        if self.events.select_initial_history(
                            will_sync,
                            self.credentials.account_sync_counter,
                        ) {
                            self.start_background_app_state_sync();
                        }
                    }
                    // Upstream master #3577: the first login reports the end
                    // at once, as the history wait starts with it; a
                    // reconnect first lets the offline queue drain (20 s at
                    // most), so the update means "caught up".
                    if self.credentials.account_sync_counter > 0 {
                        self.offline_end_deadline = Some(Instant::now() + OFFLINE_END_WAIT);
                        let marker = BinaryNode::new(super::dispatch::OFFLINE_END);
                        if self.offline.send((marker, self.connection)).is_err() {
                            self.offline_end_deadline = None;
                            self.report_offline_end();
                        }
                    } else {
                        self.emit(Event::PendingNotifications);
                    }
                }
            }
            _ => (),
        }
        self.emit(Event::Node(node));
        Ok(())
    }
    async fn response(&mut self, kind: PendingKind, node: BinaryNode) -> Result<(), Error> {
        let valid = node.assert_error_free().is_ok();
        match kind {
            PendingKind::Query { reply, .. } => {
                let result = node.assert_error_free().map(|()| node).map_err(Error::from);
                let _ = reply.send(result);
            }
            // Any reply shows the connection works (upstream 7.2.3 waits for the id).
            PendingKind::Heartbeat => {}
            PendingKind::PairingCode {
                code,
                me,
                previous,
                reply,
            } => {
                let result = match node.assert_error_free() {
                    Ok(()) => Ok(code),
                    Err(error) => {
                        self.undo_pairing_code(&code, &me, *previous).await?;
                        Err(error.into())
                    }
                };
                let _ = reply.send(result);
            }
            PendingKind::CodeFinish => match node.assert_error_free() {
                Ok(()) => {
                    self.credentials.registered = true;
                    self.persist().await?;
                }
                // The query throws inside the notification handler, which
                // only logs it: registered stays false.
                Err(error) => {
                    tracing::error!(?error, "unexpected error in 'handling notification'")
                }
            },
            PendingKind::InitCount { later } => {
                // Upstream throws on an error reply or a missing count child,
                // not on an unparsable count.
                match node.assert_error_free() {
                    Err(error) => tracing::error!(
                        ?error,
                        "Failed to check/upload pre-keys during initialization"
                    ),
                    Ok(()) if node.child("count").is_none() => {
                        tracing::error!("Failed to check/upload pre-keys during initialization")
                    }
                    Ok(()) => (),
                }
                let count = node
                    .child("count")
                    .and_then(|n| n.attrs.get("value"))
                    .and_then(|n| n.parse::<u32>().ok());
                let after = if later { After::Later } else { After::Active };
                if valid && let Some(count) = count {
                    return self.check_pre_key_count(count, after).await;
                }
                self.after_check(after).await?;
            }
            PendingKind::InitUpload {
                count,
                attempt,
                after,
                repair,
                seq,
                revert,
            } => {
                if valid {
                    tracing::info!(count, "uploaded pre-keys successfully");
                    // A newer upload still waits for its own confirmation.
                    if seq == self.upload_seq {
                        self.pre_key_check_at = None;
                        let store = self.store.clone();
                        let now = crate::prekeys::now_seconds();
                        self.credentials = tokio::task::spawn_blocking(move || {
                            store.transaction(|tx| {
                                tx.confirm_pre_key_upload(repair, now)?;
                                tx.load_credentials()
                            })
                        })
                        .await
                        .map_err(|_| Error::Task)??;
                        self.emit(Event::CredentialsUpdated);
                    }
                    return self.finish_upload(after, Ok(())).await;
                }
                let error = node.assert_error_free().err();
                tracing::error!(?error, count, "Failed to upload pre-keys to server");
                // Upstream master #3450: the server was too busy to look at
                // the keys, so they stay for the next try; after any other
                // failure they don't.
                let busy = matches!(
                    error,
                    Some(crate::binary::Error::Stanza {
                        code: Some(429 | 503),
                        ..
                    })
                );
                if busy && seq == self.upload_seq {
                    let store = self.store.clone();
                    self.credentials = tokio::task::spawn_blocking(move || {
                        store.transaction(|tx| {
                            tx.revert_pre_key_upload(&revert)?;
                            tx.load_credentials()
                        })
                    })
                    .await
                    .map_err(|_| Error::Task)??;
                    self.emit(Event::CredentialsUpdated);
                    // A repair of an earlier signed key would send an old bundle.
                    let stale =
                        repair.is_some_and(|id| id != self.credentials.signed_pre_key.key_id);
                    // No try follows the time limit.
                    if !stale && !matches!(after, After::Detached) {
                        return self.retry_upload(count, attempt, after, repair).await;
                    }
                }
                self.finish_upload(after, Err(Error::PreKeyUpload)).await?;
            }
            PendingKind::InitActive => {
                // Upstream master a980b747: the keys are checked after the
                // connection opens, so nothing waits for the digest.
                if let Err(error) = node.assert_error_free() {
                    tracing::warn!(?error, "failed to send initial passive iq");
                    return self.open().await;
                }
                self.fetch_media_connection().await?;
            }
            PendingKind::Digest { second } => self.digest_reply(node, second).await?,
            PendingKind::InitMediaConn => {
                let connection = node
                    .assert_error_free()
                    .map_err(Error::from)
                    .and_then(|()| {
                        crate::media::MediaConnection::parse(&node, std::time::SystemTime::now())
                            .map_err(Error::from)
                    });
                match connection {
                    Ok(connection) => {
                        tracing::debug!("fetched media conn");
                        // A caller fetching meanwhile holds the cache and stores
                        // its own answer, so this one is dropped.
                        if let Some(inner) = self.socket_inner.upgrade()
                            && let Ok(mut cache) = inner.media_cache.try_lock()
                        {
                            cache.store(connection, &inner.media_host);
                        }
                    }
                    Err(error) => {
                        tracing::warn!(?error, "failed to pre-fetch media_conn on socket open")
                    }
                }
                self.open().await?;
            }
        }
        Ok(())
    }
    /// Upstream master's `uploadPreKeysToServerIfRequired` after its count:
    /// a low count, a missing current key or an upload the server never
    /// confirmed (fewer than half a batch on the server) uploads a full
    /// batch, unless the pause after an unconfirmed upload still runs.
    /// Upstream master's `uploadPreKeysToServerIfRequired` up to its count
    /// query. Even with enough keys then: a request of the server is ignored
    /// during the pause, so the keys are looked at again after it, also if
    /// this check fails.
    async fn count_pre_keys(&mut self, later: bool) -> Result<(), Error> {
        let now = crate::prekeys::now_seconds();
        if crate::prekeys::upload_wait(self.credentials.pending_pre_key_upload.as_ref(), now) > 0 {
            self.schedule_pre_key_check();
        }
        // Upstream master #3595 (f837f9aa): WhatsApp Web uploads at once
        // when a new device has no keys on the server.
        if crate::prekeys::is_first_upload(&self.store, &self.credentials) {
            let after = if later { After::Later } else { After::Active };
            return self.check_pre_key_count(0, after).await;
        }
        self.internal_query(
            crate::signal::wire::encrypt_get("count"),
            PendingKind::InitCount { later },
        )
        .await
    }
    async fn check_pre_key_count(&mut self, count: u32, after: After) -> Result<(), Error> {
        let now = crate::prekeys::now_seconds();
        let last = self.credentials.next_pre_key_id.saturating_sub(1);
        tracing::info!("{count} pre-keys found on server");
        let low = count <= crate::defaults::MIN_PREKEY_COUNT;
        let upload_missing = self.credentials.pending_pre_key_upload.is_some()
            && count < crate::defaults::INITIAL_PREKEY_COUNT / 2;
        let mut reasons = Vec::new();
        if low {
            reasons.push(format!("server count low ({count})"));
        }
        if upload_missing {
            reasons.push(format!("upload not confirmed ({count} on server)"));
        }
        if !low && !upload_missing {
            let store = self.store.clone();
            let exists = tokio::task::spawn_blocking(move || {
                store
                    .get(KeyCategory::PreKey, &[last.to_string()])
                    .map(|keys| last > 0 && keys.contains_key(&last.to_string()))
            })
            .await
            .map_err(|_| Error::Task)
            .and_then(|r| r.map_err(Error::from));
            // Upstream logs a failed check and carries on.
            let exists = match exists {
                Ok(exists) => exists,
                Err(error) => {
                    tracing::error!(
                        ?error,
                        "Failed to check/upload pre-keys during initialization"
                    );
                    return self.after_check(after).await;
                }
            };
            tracing::info!("Current prekey ID: {last}, exists in storage: {exists}");
            if exists || last == 0 {
                tracing::info!(
                    "PreKey validation passed - Server: {count}, Current prekey {last} exists"
                );
                return self.after_check(after).await;
            }
            reasons.push(format!("current prekey {last} missing from storage"));
        }
        if crate::prekeys::upload_wait(self.credentials.pending_pre_key_upload.as_ref(), now) > 0 {
            tracing::info!(
                count,
                "the last pre-key upload got no confirmation, waiting before the next one"
            );
            return self.after_check(after).await;
        }
        tracing::info!("Uploading PreKeys due to: {}", reasons.join(", "));
        // A full batch, as WhatsApp Web (upstream 7.2.0, #3012).
        self.upload(crate::defaults::INITIAL_PREKEY_COUNT, 0, after, None)
            .await
    }
    /// What follows a pre-key check: the login goes on with `active`; a
    /// later check ends there.
    async fn after_check(&mut self, after: After) -> Result<(), Error> {
        match after {
            After::Active => self.active().await,
            After::Later => self.start_digest().await,
            _ => Ok(()),
        }
    }
    /// Upstream master's `makePreKeyDigestCheck` (#3397): starts the check,
    /// or joins the one that runs now.
    async fn start_digest(&mut self) -> Result<(), Error> {
        if self.digest_check.is_some() {
            return Ok(());
        }
        let signed = &self.credentials.signed_pre_key;
        self.digest_check = Some((signed.key_id, signed.key_pair.public));
        self.internal_query(
            crate::signal::wire::encrypt_get("digest"),
            PendingKind::Digest { second: false },
        )
        .await
    }
    fn end_digest(&mut self, result: Result<(), Error>) {
        self.digest_check = None;
        for waiter in self.digest_waiters.drain(..) {
            let _ = waiter.send(match &result {
                Ok(()) => Ok(()),
                Err(Error::DigestMissing) => Err(Error::DigestMissing),
                Err(Error::DigestMalformed(tag)) => Err(Error::DigestMalformed(tag)),
                Err(Error::Timeout) => Err(Error::Timeout),
                Err(Error::Binary(crate::binary::Error::Stanza { code, text })) => {
                    Err(Error::Binary(crate::binary::Error::Stanza {
                        code: *code,
                        text: text.clone(),
                    }))
                }
                Err(_) => Err(Error::Task),
            });
        }
    }
    /// Whether the connection's signed key is still the one the check
    /// started with (upstream's `isCurrent`).
    fn digest_current(&self) -> bool {
        let signed = &self.credentials.signed_pre_key;
        self.digest_check == Some((signed.key_id, signed.key_pair.public))
    }
    /// Upstream's `compare` on one digest answer.
    async fn compare_digest(
        &mut self,
        node: &BinaryNode,
    ) -> Result<crate::prekeys::DigestResult, Error> {
        use crate::prekeys::{DigestError, DigestResult};
        if let Err(error) = node.assert_error_free() {
            if matches!(
                error,
                crate::binary::Error::Stanza {
                    code: Some(404),
                    ..
                }
            ) {
                return Ok(DigestResult::NotFound);
            }
            return Err(error.into());
        }
        let digest = crate::prekeys::parse_digest(node).map_err(|error| match error {
            DigestError::Missing => Error::DigestMissing,
            DigestError::Malformed(tag) => Error::DigestMalformed(tag),
        })?;
        if let Some(result) = crate::prekeys::compare_bundle(&digest, &self.credentials) {
            return Ok(result);
        }
        let store = self.store.clone();
        let ids: Vec<_> = digest.pre_key_ids.iter().map(u32::to_string).collect();
        // A store that can't be read says nothing about the keys.
        let keys = tokio::task::spawn_blocking(move || store.get(KeyCategory::PreKey, &ids))
            .await
            .map_err(|_| Error::Task)??;
        let stored = keys
            .into_iter()
            .filter_map(|(id, value)| match (id.parse::<u32>(), value) {
                (Ok(id), KeyValue::PreKey(pair)) => Some((id, pair.public)),
                _ => None,
            })
            .collect();
        Ok(crate::prekeys::compare(&digest, &self.credentials, &stored))
    }
    async fn digest_reply(&mut self, node: BinaryNode, second: bool) -> Result<(), Error> {
        use crate::prekeys::DigestResult;
        let result = match self.compare_digest(&node).await {
            Ok(result) => result,
            Err(error) => {
                tracing::warn!(?error, "failed to run digest after login");
                self.end_digest(Err(error));
                return Ok(());
            }
        };
        if !result.needs_repair() {
            tracing::debug!(result = result.as_str(), "checked the keys on the server");
            self.end_digest(Ok(()));
            return Ok(());
        }
        if !self.digest_current() {
            tracing::debug!(
                result = result.as_str(),
                "the connection or the signed key changed during the check of the keys"
            );
            self.end_digest(Ok(()));
            return Ok(());
        }
        if crate::prekeys::in_repair_cooldown(&self.credentials, crate::prekeys::now_seconds()) {
            tracing::warn!(
                result = result.as_str(),
                "keys on the server do not match again, waiting before the next upload"
            );
            self.end_digest(Ok(()));
            return Ok(());
        }
        // A message can use up a listed key before we read it, so only a
        // second difference counts.
        if !second && result != DigestResult::NotFound {
            return self
                .internal_query(
                    crate::signal::wire::encrypt_get("digest"),
                    PendingKind::Digest { second: true },
                )
                .await;
        }
        tracing::warn!(
            result = result.as_str(),
            "keys on the server do not match, uploading new ones"
        );
        // Upstream's `repairPreKeys`: a batch of its own, after the upload
        // already on its way, which was made before the mismatch was known.
        if self.upload_busy() {
            self.repair_waiting = true;
            return Ok(());
        }
        self.repair().await
    }
    /// The repair, if it is still needed now that no other upload runs.
    async fn repair(&mut self) -> Result<(), Error> {
        self.repair_waiting = false;
        let now = crate::prekeys::now_seconds();
        if !self.digest_current() || crate::prekeys::in_repair_cooldown(&self.credentials, now) {
            self.end_digest(Ok(()));
            return Ok(());
        }
        if crate::prekeys::upload_wait(self.credentials.pending_pre_key_upload.as_ref(), now) > 0 {
            self.schedule_pre_key_check();
            self.end_digest(Ok(()));
            return Ok(());
        }
        // The check's callers wait for the repair's upload.
        self.digest_check = None;
        let waiters = std::mem::take(&mut self.digest_waiters);
        self.upload_waiters.extend(waiters);
        let key = self.credentials.signed_pre_key.key_id;
        // Boxed: an upload's end can start a repair.
        Box::pin(self.upload(
            crate::defaults::INITIAL_PREKEY_COUNT,
            0,
            After::Waiters,
            Some(key),
        ))
        .await
    }
    /// Whether an upload that others can wait for runs now: not one that
    /// outlived its time limit.
    fn upload_busy(&self) -> bool {
        self.upload_retry
            .iter()
            .any(|retry| !matches!(retry.after, After::Detached))
            || self.pending.values().any(|p| {
                matches!(&p.kind, PendingKind::InitUpload { after, .. } if !matches!(after, After::Detached))
            })
    }
    /// Upstream master's `checkPreKeysLater`: after an upload without a
    /// confirmation, the keys are looked at again once its pause ends, or
    /// in ten minutes if the server was only busy.
    fn schedule_pre_key_check(&mut self) {
        let wait = crate::prekeys::upload_wait(
            self.credentials.pending_pre_key_upload.as_ref(),
            crate::prekeys::now_seconds(),
        );
        let wait = if wait == 0 {
            crate::prekeys::MIN_PREKEY_UPLOAD_PAUSE_SECONDS
        } else {
            wait
        };
        self.pre_key_check_at = Some(Instant::now() + Duration::from_secs(wait));
    }
    /// Upload `count` pre-keys. As upstream, a failure to generate them is
    /// not retried: it fails the upload at once, and startup carries on.
    async fn upload(
        &mut self,
        count: u32,
        attempt: u8,
        after: After,
        repair: Option<u32>,
    ) -> Result<(), Error> {
        if attempt == 0 {
            self.upload_deadline = Some(Instant::now() + self.config.pre_key_upload_timeout);
            self.upload_seq += 1;
        }
        tracing::info!(count, retry_count = attempt, "uploading pre-keys");
        match self.upload_node(count, repair.is_some()).await {
            Ok((node, revert)) => {
                let seq = self.upload_seq;
                self.internal_query(
                    node,
                    PendingKind::InitUpload {
                        count,
                        attempt,
                        after,
                        repair,
                        seq,
                        revert,
                    },
                )
                .await
            }
            Err(error) => self.finish_upload(after, Err(error)).await,
        }
    }
    /// Generate and store the next `count` pre-keys, count them as sent, and
    /// build their upload.
    async fn upload_node(
        &mut self,
        count: u32,
        repair: bool,
    ) -> Result<(BinaryNode, crate::auth::UploadRevert), Error> {
        let store = self.store.clone();
        let now = crate::prekeys::now_seconds();
        let prepared = tokio::task::spawn_blocking(move || {
            store.transaction(|tx| {
                tx.prepare_pre_key_upload(count, repair, now, crate::prekeys::random_id)
            })
        })
        .await
        .map_err(|_| Error::Task)??;
        self.credentials = prepared.credentials.clone();
        self.emit(Event::CredentialsUpdated);
        let batch = &prepared.batch;
        let mut list = Vec::new();
        for id in batch.first_pre_key_id..=batch.last_pre_key_id {
            let Some(KeyValue::PreKey(pair)) = prepared.keys.get(&id.to_string()) else {
                return Err(Error::Closed(500));
            };
            list.push((id, pair.public));
        }
        let node = crate::signal::wire::pre_key_upload(
            u32::from(self.credentials.registration_id),
            &self.credentials.signed_identity_key.public,
            list,
            &self.credentials.signed_pre_key,
        );
        Ok((node, prepared.revert()))
    }
    /// Continue startup after its upload, and release callers waiting for any upload.
    async fn finish_upload(
        &mut self,
        after: After,
        result: Result<(), Error>,
    ) -> Result<(), Error> {
        let uploaded = result.is_ok();
        crate::metrics::count(
            "baileys_prekey_uploads_total",
            &[("result", if uploaded { "ok" } else { "failed" })],
        );
        // Upstream master's `checkPreKeysLater` after a failed upload of
        // this connection.
        if !uploaded {
            self.schedule_pre_key_check();
        }
        if matches!(after, After::Detached) {
            // Whoever waited on this upload was released when it timed out.
            if self.repair_waiting && !self.upload_busy() {
                self.repair().await?;
            }
            return Ok(());
        }
        self.upload_deadline = None;
        if let (After::Active, Err(error)) = (after, &result) {
            tracing::error!(
                ?error,
                "Failed to check/upload pre-keys during initialization"
            );
        }
        for waiter in self.upload_waiters.drain(..) {
            let _ = waiter.send(if uploaded {
                Ok(())
            } else {
                Err(Error::PreKeyUpload)
            });
        }
        if self.repair_waiting {
            self.repair().await?;
        }
        match after {
            After::Active => self.active().await,
            // Upstream's `.then(digestKeyBundle)`.
            After::Later if uploaded => self.start_digest().await,
            After::Waiters | After::Detached | After::Later => Ok(()),
        }
    }
    async fn retry_upload(
        &mut self,
        count: u32,
        attempt: u8,
        after: After,
        repair: Option<u32>,
    ) -> Result<(), Error> {
        if attempt < 3 {
            tracing::info!("Retrying pre-key upload in {}ms", 1000u64 << attempt);
            self.upload_retry.push(UploadRetry {
                at: Instant::now() + Duration::from_secs(1 << attempt),
                count,
                attempt: attempt + 1,
                after,
                repair,
            });
        } else {
            self.finish_upload(after, Err(Error::PreKeyUpload)).await?;
        }
        Ok(())
    }
    fn update_server_time(&mut self, node: &BinaryNode) {
        if let Some(seconds) = node
            .attrs
            .get("t")
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|t| *t > 0)
            && let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        {
            self.server_time_offset_ms = i128::from(seconds) * 1000 - now.as_millis() as i128;
        }
    }
    async fn active(&mut self) -> Result<(), Error> {
        self.internal_query(
            BinaryNode::new("iq")
                .attr("to", "@s.whatsapp.net")
                .attr("type", "set")
                .attr("xmlns", "passive")
                .with_content(NodeContent::Children(vec![BinaryNode::new("active")])),
            PendingKind::InitActive,
        )
        .await
    }
    /// After the digest check, upstream 7.1.0 fetches `media_conn` before
    /// announcing the connection open, so history and app-state downloads go to
    /// the media host WhatsApp assigned (#2588). A failure is only logged.
    async fn fetch_media_connection(&mut self) -> Result<(), Error> {
        self.internal_query(
            crate::media::MediaConnection::query(),
            PendingKind::InitMediaConn,
        )
        .await
    }
    async fn open(&mut self) -> Result<(), Error> {
        tracing::info!("opened connection to WA");
        self.opened = true;
        self.opened_at = Some(std::time::Instant::now());
        self.shared.set_status(super::lifecycle::SocketStatus::Open);
        // Upstream master #3595 (cd707f94): the session is shared once at
        // open, before `connection: open`, and the presence on connect
        // doesn't share it again.
        self.unified_session().await?;
        self.state.send_replace(ConnectionState::Open);
        self.emit(Event::Connection(ConnectionState::Open));
        self.shared.opened();
        let presence = if self.config.mark_online_on_connect {
            super::presence::Presence::Available
        } else {
            super::presence::Presence::Unavailable
        };
        if self.config.announce_presence_on_connect
            && let Err(error) = self.presence(presence, None, true).await
        {
            tracing::error!(?error, "unexpected error in 'presence update requests'");
        }
        // Upstream master a980b747: the connection is open already, so
        // nothing waits for the check of the keys.
        if self.config.initialize_session {
            self.start_digest().await?;
        }
        Ok(())
    }
    /// Upstream 7.4.0 (#3642, 989fa5aca7): a name change repeats the
    /// availability last announced, as a typeless `<presence name>` counts as
    /// available; `@` is stripped from the name.
    fn name_presence(&self, name: &str) -> BinaryNode {
        BinaryNode::new("presence")
            .attr(
                "type",
                if self.is_online {
                    "available"
                } else {
                    "unavailable"
                },
            )
            .attr("name", name.replace('@', ""))
    }
    async fn presence(
        &mut self,
        presence: super::presence::Presence,
        to: Option<&str>,
        on_connect: bool,
    ) -> Result<(), Error> {
        let me = self.credentials.me.as_ref().ok_or(Error::Config)?;
        let node = super::presence::update_node(me, presence, to)?;
        if presence.is_global() {
            self.is_online = presence == super::presence::Presence::Available;
            if let Some(inner) = self.socket_inner.upgrade() {
                inner.active_receipts.store(
                    presence == super::presence::Presence::Available,
                    Ordering::Relaxed,
                );
            }
            self.emit(Event::Online(
                presence == super::presence::Presence::Available,
            ));
            // Expired privacy tokens are pruned when coming online, at most once a day.
            const DAY: Duration = Duration::from_secs(24 * 60 * 60);
            if presence == super::presence::Presence::Available
                && self
                    .last_token_prune
                    .is_none_or(|last| last.elapsed() >= DAY)
            {
                self.last_token_prune = Some(Instant::now());
                let store = self.store.clone();
                tokio::task::spawn_blocking(move || {
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |elapsed| elapsed.as_secs());
                    match crate::privacy::Repository::new(store).prune(&[], now) {
                        Ok(pruned) => tracing::debug!(
                            mutated = pruned.mutated,
                            remaining = pruned.remaining,
                            "pruned expired tctokens"
                        ),
                        Err(error) => tracing::warn!(?error, "failed to prune expired tctokens"),
                    }
                });
            }
            if presence == super::presence::Presence::Available
                && !on_connect
                && let Err(error) = self.unified_session().await
            {
                tracing::warn!(?error, "presence unified-session marker failed");
            }
        }
        self.send(&node).await
    }
    async fn unified_session(&mut self) -> Result<(), Error> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Config)?
            .as_millis();
        let id = (now as i128 + self.server_time_offset_ms + 3 * 24 * 60 * 60 * 1000)
            .rem_euclid(7 * 24 * 60 * 60 * 1000);
        self.send(
            &BinaryNode::new("ib").with_content(NodeContent::Children(vec![
                BinaryNode::new("unified_session").attr("id", id.to_string()),
            ])),
        )
        .await
    }
    /// End the connection with upstream's Boom message for this close.
    /// Stanzas whose handler errors end the connection, as upstream's: the
    /// success handler and pairing end it on any error, an exhausted QR code
    /// list does, and answers to our own queries carry the opening flow.
    fn node_errors_end_connection(&self, node: &BinaryNode) -> bool {
        matches!(
            node.tag.as_str(),
            "success" | "stream:error" | "failure" | "xmlstreamend"
        ) || (node.tag == "iq"
            && (node.child("pair-device").is_some() || node.child("pair-success").is_some()))
            || node
                .attrs
                .get("id")
                .is_some_and(|id| self.pending.contains_key(id))
    }
    fn close(&mut self, code: u16, message: impl Into<String>) -> Error {
        self.close_message = Some(message.into());
        Error::Closed(code)
    }
    /// The keep-alive found the connection lost: 408, by the transport.
    fn lost(&mut self) -> Error {
        self.initiator = Some(crate::reconnect::Initiator::Transport);
        self.close(408, "Connection was lost")
    }
    /// End the connection with a code; who ended it is known here.
    fn close_by(&mut self, initiator: crate::reconnect::Initiator, code: u16) -> Error {
        self.initiator = Some(initiator);
        Error::Closed(code)
    }
    fn next_qr(&mut self) -> Result<(), Error> {
        let Some(reference) = self.qr_refs.pop_front() else {
            self.close_message = Some("QR refs attempts ended".into());
            self.initiator = Some(crate::reconnect::Initiator::Local);
            return Err(Error::Timeout);
        };
        self.qr_shown = Some(reference);
        self.show_qr();
        let duration = self
            .config
            .qr_timeout
            .unwrap_or_else(|| Duration::from_secs(if self.qr_first { 60 } else { 20 }));
        self.qr_first = false;
        self.qr_deadline = Some(Instant::now() + duration);
        Ok(())
    }
    /// The end of the catch-up: a live stanza may still hold the events of
    /// the last waiting message, so they go first (upstream's `flushEvents`).
    fn report_offline_end(&mut self) {
        if self.events.is_buffering()
            && let Err(error) = self.events.flush()
        {
            tracing::error!(?error, "flushing events before the end of catch-up failed");
        }
        self.emit(Event::PendingNotifications);
    }
    async fn maintain(&mut self) -> Result<(), Error> {
        if self
            .offline_end_deadline
            .is_some_and(|t| t <= Instant::now())
        {
            self.offline_end_deadline = None;
            tracing::warn!(
                "waiting messages took too long to finish, reporting the end of catch-up"
            );
            self.report_offline_end();
        }
        if self.offline_batches.due() {
            tracing::debug!(
                received = self.offline_batches.since_request,
                "requesting next offline batch"
            );
            self.request_offline_batch().await?;
        }
        while let Some(index) = self
            .upload_retry
            .iter()
            .position(|retry| retry.at <= Instant::now())
        {
            let retry = self.upload_retry.remove(index);
            self.upload(retry.count, retry.attempt, retry.after, retry.repair)
                .await?;
        }
        if self.pre_key_check_at.is_some_and(|t| t <= Instant::now()) {
            self.pre_key_check_at = None;
            self.count_pre_keys(true).await?;
        }
        if self.upload_deadline.is_some_and(|t| t <= Instant::now()) {
            self.upload_deadline = None;
            // As upstream, the upload and its retries keep running; only what
            // waits on it moves on.
            // Upstream master: no more tries once the time limit has passed;
            // an answer to what was sent still counts.
            let mut after = After::Waiters;
            for retry in self.upload_retry.drain(..) {
                if !matches!(retry.after, After::Detached) {
                    after = retry.after;
                }
            }
            let sent = self.pending.values_mut().filter_map(|p| match &mut p.kind {
                PendingKind::InitUpload { after, .. } => Some(after),
                _ => None,
            });
            for pending in sent {
                if !matches!(pending, After::Detached) {
                    after = std::mem::replace(pending, After::Detached);
                }
            }
            self.schedule_pre_key_check();
            for waiter in self.upload_waiters.drain(..) {
                let _ = waiter.send(Err(Error::PreKeyUploadTimeout));
            }
            // Upstream's repair doesn't wait for an upload past its limit.
            if self.repair_waiting && !self.upload_busy() {
                self.repair().await?;
            }
            match after {
                After::Active => {
                    tracing::error!(
                        error = ?Error::PreKeyUploadTimeout,
                        "Failed to check/upload pre-keys during initialization"
                    );
                    self.active().await?
                }
                After::Waiters | After::Detached | After::Later => {}
            }
        }
        if self.qr_deadline.is_some_and(|t| t <= Instant::now()) {
            self.next_qr()?;
        }
        let expired: Vec<_> = self
            .pending
            .iter()
            .filter(|(_, p)| {
                p.deadline <= Instant::now()
                    || matches!(&p.kind,PendingKind::Query{reply,..} if reply.is_closed())
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(p) = self.pending.remove(&id) {
                match p.kind {
                    PendingKind::Query { reply, timeout, .. } => {
                        if !reply.is_closed() {
                            crate::metrics::count("baileys_query_timeouts_total", &[]);
                            tracing::warn!(msg_id = %id, "timed out waiting for message");
                        }
                        let _ = reply.send(Err(Error::QueryTimeout {
                            msg_id: id,
                            timeout_ms: timeout.as_millis().try_into().unwrap_or(u64::MAX),
                        }));
                    }
                    PendingKind::InitCount { later } => {
                        tracing::error!(
                            error = ?Error::Timeout,
                            "Failed to check/upload pre-keys during initialization"
                        );
                        self.after_check(if later { After::Later } else { After::Active })
                            .await?
                    }
                    PendingKind::InitUpload { count, after, .. } => {
                        // Upstream master: a timed-out request is no busy
                        // server, so it isn't tried again.
                        tracing::error!(
                            error = ?Error::Timeout,
                            count,
                            "Failed to upload pre-keys to server"
                        );
                        self.finish_upload(after, Err(Error::PreKeyUpload)).await?
                    }
                    PendingKind::InitActive => {
                        tracing::warn!(error = ?Error::Timeout, "failed to send initial passive iq");
                        self.open().await?
                    }
                    PendingKind::Digest { .. } => {
                        tracing::warn!(error = ?Error::Timeout, "failed to run digest after login");
                        self.end_digest(Err(Error::Timeout));
                    }
                    PendingKind::InitMediaConn => {
                        tracing::warn!(
                            error = ?Error::Timeout,
                            "failed to pre-fetch media_conn on socket open"
                        );
                        self.open().await?
                    }
                    PendingKind::PairingCode {
                        code,
                        me,
                        previous,
                        reply,
                    } => {
                        tracing::warn!(msg_id = %id, "timed out waiting for message");
                        self.undo_pairing_code(&code, &me, *previous).await?;
                        let _ = reply.send(Err(Error::QueryTimeout {
                            msg_id: id,
                            timeout_ms: self
                                .config
                                .query_timeout
                                .as_millis()
                                .try_into()
                                .unwrap_or(u64::MAX),
                        }));
                    }
                    PendingKind::CodeFinish => tracing::error!(
                        error = ?Error::Timeout,
                        "unexpected error in 'handling notification'"
                    ),
                    PendingKind::Heartbeat => {
                        tracing::error!(error = ?Error::Timeout, "error in sending keep alive");
                        crate::metrics::count("baileys_keepalive_timeouts_total", &[]);
                        return Err(self.lost());
                    }
                }
            }
        }
        Ok(())
    }
}
/// A tungstenite error that ws reports only as the socket closing: the
/// transport failed or ended, rather than a frame breaking the protocol.
fn transport_closed(error: &tungstenite::Error) -> bool {
    use tungstenite::error::ProtocolError;
    matches!(
        error,
        tungstenite::Error::Io(_)
            | tungstenite::Error::Tls(_)
            | tungstenite::Error::ConnectionClosed
            | tungstenite::Error::AlreadyClosed
            | tungstenite::Error::Protocol(ProtocolError::ResetWithoutClosingHandshake)
    )
}

#[derive(Debug, Default)]
struct OfflineCatchUp {
    active: bool,
    /// Offline stanzas received since the last request.
    since_request: u32,
    deadline: Option<Instant>,
    /// The deadline retries a request that failed to send.
    retry: bool,
}
impl OfflineCatchUp {
    /// Count a stanza of the catch-up and push the next request back.
    fn note(&mut self, node: &BinaryNode) {
        if !self.active || !node.attrs.contains_key("offline") {
            return;
        }
        self.since_request += 1;
        self.retry = false;
        self.deadline = Some(Instant::now() + crate::defaults::OFFLINE_BATCH_DEBOUNCE);
    }
    /// Retry a request that failed to send after the debounce, while the
    /// catch-up is on.
    fn failed(&mut self) {
        if self.active {
            self.deadline = Some(Instant::now() + crate::defaults::OFFLINE_BATCH_DEBOUNCE);
            self.retry = true;
        }
    }
    /// Whether the next batch should be asked for now.
    fn due(&mut self) -> bool {
        if !self.deadline.is_some_and(|t| t <= Instant::now()) {
            return false;
        }
        self.deadline = None;
        self.active && (self.retry || self.since_request > 0)
    }
}

#[cfg(test)]
mod offline_batch_tests {
    use super::OfflineCatchUp;
    use crate::binary::BinaryNode;

    #[tokio::test(start_paused = true)]
    async fn a_failed_request_is_retried_only_during_the_catch_up() {
        let step = crate::defaults::OFFLINE_BATCH_DEBOUNCE + std::time::Duration::from_millis(1);
        let mut catch_up = OfflineCatchUp {
            active: true,
            ..Default::default()
        };
        catch_up.failed();
        assert!(!catch_up.due());
        tokio::time::advance(step).await;
        assert!(catch_up.due());
        assert!(!catch_up.due());
        // A stanza after the failure is counted as usual.
        catch_up.failed();
        catch_up.note(&BinaryNode::new("message").attr("offline", "1"));
        tokio::time::advance(step).await;
        assert!(catch_up.due());
        // After the end marker a failed request is not retried.
        let mut ended = OfflineCatchUp::default();
        ended.failed();
        tokio::time::advance(step).await;
        assert!(!ended.due());
    }
}
