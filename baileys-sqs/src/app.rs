//! The WhatsApp connection, its events and the reconnect loop.
use crate::{
    commands::Commands,
    config::{SessionDb, Settings},
    js,
    lifecycle::{self, Next},
    media::{self, S3Storage},
    output, telemetry,
    whatsapp::{Live, WhatsApp},
};
use baileys_rs::{
    auth::SqliteAuthStore,
    cache::{Cache, MemoryStore},
    messages::own,
    socket::{Config, ConnectionState, Event, Socket},
};
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::sync::{
    broadcast::{self, error::RecvError},
    mpsc,
};

/// Open the session database. When the file is first created, a session
/// the TypeScript connector wrote to its folder (`useMultiFileAuthState`,
/// with `creds.json`) is imported, so an existing pairing keeps working.
pub fn open_session(db: &SessionDb) -> Result<SqliteAuthStore, baileys_rs::auth::Error> {
    let (SessionDb::File(path), Some(folder)) = (db, db.folder()) else {
        return SqliteAuthStore::in_memory();
    };
    let import = folder.join("creds.json").is_file() && !path.exists();
    let store = SqliteAuthStore::open_file(path)?;
    if import {
        if let Err(err) = store.import_baileys_folder(folder, &BTreeMap::new()) {
            metrics::counter!("baileys_session_import_total", "result" => "failed").increment(1);
            // Leave no empty database behind: the next start would skip the
            // import and pair a new device.
            drop(store);
            for suffix in ["", "-wal", "-shm"] {
                let mut file = path.clone().into_os_string();
                file.push(suffix);
                let _ = std::fs::remove_file(file);
            }
            return Err(err);
        }
        metrics::counter!("baileys_session_import_total", "result" => "ok").increment(1);
        tracing::info!(folder = %folder.display(), "imported the Baileys multi-file session");
    }
    Ok(store)
}

/// How long `WHATSAPP_VERSION=latest` waits for GitHub before using the built-in version.
pub const VERSION_FETCH_TIMEOUT: Duration = Duration::from_secs(5);

/// What `WHATSAPP_VERSION` asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionChoice {
    /// Unset, empty or unparsable: the library's built-in version.
    BuiltIn,
    /// `latest`: the version upstream's master currently defaults to.
    Latest,
    /// A JSON array such as `[2,3000,1060042243]`.
    Pinned([u32; 3]),
}

pub fn version_choice(raw: Option<&str>) -> VersionChoice {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return VersionChoice::BuiltIn;
    };
    if raw.eq_ignore_ascii_case("latest") {
        return VersionChoice::Latest;
    }
    match serde_json::from_str::<[u32; 3]>(raw) {
        Ok(version) => VersionChoice::Pinned(version),
        Err(err) => {
            tracing::error!(%err, whatsapp_version = raw, "Failed to parse WHATSAPP_VERSION, using the built-in version");
            VersionChoice::BuiltIn
        }
    }
}

/// The version upstream's master defaults to, or the built-in one when `url`
/// fails or takes longer than `limit`.
pub async fn latest_version(http: &reqwest::Client, url: &str, limit: Duration) -> [u32; 3] {
    match tokio::time::timeout(
        limit,
        baileys_rs::version::fetch_baileys_version_from(http, url),
    )
    .await
    {
        Ok(latest) => {
            if let Some(error) = &latest.error {
                tracing::warn!(%error, "could not fetch the latest WA version, using the built-in version");
            }
            latest.version
        }
        Err(_) => {
            tracing::warn!(timeout = ?limit, "fetching the latest WA version timed out, using the built-in version");
            baileys_rs::defaults::WA_VERSION
        }
    }
}

/// The built-in version unless `WHATSAPP_VERSION` pins one or asks for `latest`.
pub async fn whatsapp_version(settings: &Settings, http: &reqwest::Client) -> [u32; 3] {
    let version = match version_choice(settings.whatsapp_version.as_deref()) {
        VersionChoice::BuiltIn => baileys_rs::defaults::WA_VERSION,
        VersionChoice::Pinned(version) => version,
        VersionChoice::Latest => {
            latest_version(
                http,
                baileys_rs::version::BAILEYS_DEFAULTS_URL,
                VERSION_FETCH_TIMEOUT,
            )
            .await
        }
    };
    tracing::info!(version = ?version, "using WA version");
    version
}

/// Move events into an unbounded queue as they arrive, so slow handling
/// (media downloads and uploads) never makes the broadcast channel drop
/// events; upstream's `ev.process` queues the same way. Raw stanzas, which
/// produce no output, are left out.
pub fn queue(events: broadcast::Receiver<Event>) -> mpsc::UnboundedReceiver<Event> {
    queue_with_sender(events).1
}

/// [`queue`], also returning a sender into the same queue, for events a
/// command publishes (`decrypt_scheduled`).
pub fn queue_with_sender(
    mut events: broadcast::Receiver<Event>,
) -> (mpsc::UnboundedSender<Event>, mpsc::UnboundedReceiver<Event>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let injector = sender.clone();
    tokio::spawn(async move {
        loop {
            match events.recv().await {
                Ok(Event::Node(_)) => {}
                Ok(event) => {
                    if sender.send(event).is_err() {
                        return;
                    }
                    metrics::gauge!("baileys_event_queue_depth").increment(1.0);
                }
                Err(RecvError::Lagged(missed)) => {
                    metrics::counter!("baileys_events_dropped_total").increment(missed);
                    tracing::warn!(missed, "event subscriber lagged; events were dropped");
                }
                Err(RecvError::Closed) => return,
            }
        }
    });
    (injector, receiver)
}

pub struct WhatsAppLoop {
    pub settings: Settings,
    pub store: SqliteAuthStore,
    pub version: [u32; 3],
    pub commands: Commands,
    pub storage: Option<S3Storage>,
    pub missing: crate::missing::MissingContent,
    /// Rust-only: becomes `true` on SIGTERM or Ctrl-C. The loop then closes the
    /// connection, publishes the events already queued, and returns instead of
    /// reconnecting.
    pub shutdown: tokio::sync::watch::Receiver<bool>,
    /// Whether this process has shown a pairing code; it requests only one.
    pub pairing_code_sent: std::sync::atomic::AtomicBool,
}

impl WhatsAppLoop {
    /// The library's configuration for this connector's settings.
    pub fn config(&self) -> Config {
        let mut config = Config::default();
        if let Some(url) = &self.settings.socket_url {
            config.url = url.clone();
        }
        config.payload.version = self.version;
        // Retry counts when decryption or encryption fails, as a 100 s TTL cache.
        config.msg_retry_counter_cache =
            Some(Cache::new(MemoryStore::new(Duration::from_secs(100))));
        // The TypeScript connector installs link-preview-js and asks for
        // high-quality previews.
        config.link_previews.enabled = true;
        config.link_previews.high_quality = true;
        config.decrypt_addons = self.settings.decrypt_addons;
        config.receive_group_history = self.settings.group_history;
        config.auto_import_group_history = self.settings.group_history;
        config.status_session_mode = self.settings.status_sessions;
        config.status_stanzas = self.settings.status_stanzas;
        config.group_admin_reports = self.settings.group_admin_reports;
        config.streaming_sidecar = self.settings.streaming_sidecar;
        config.retry_missing_pre_key = self.settings.retry_missing_pre_key;
        config.channel_posts = self.settings.channel_posts;
        config.send_to_missed_devices = self.settings.send_to_missed_devices;
        config.rotate_group_sender_keys = self.settings.rotate_group_sender_keys;
        config.report_withheld_messages = self.settings.report_withheld_messages;
        config.status_read_receipts = self.settings.status_read_receipts;
        config.receipt_fields_by_status = self.settings.receipt_fields_by_status;
        config.pairwise_status_reactions = self.settings.status_reactions_pairwise;
        config.sound_sticker_forwards = self.settings.sound_sticker_forwards;
        config
    }

    /// Connect, process events until the connection closes, and reconnect
    /// after five seconds unless the account logged out.
    pub async fn run(self) {
        loop {
            tracing::info!(
                "Starting WhatsApp with SESSION_DIR: {}",
                self.settings
                    .session_db
                    .folder()
                    .map_or(":memory:".into(), |f| f.display().to_string())
            );
            telemetry::connection_state("connecting");
            let closed = match Socket::connect(self.config(), self.store.clone()).await {
                Ok((socket, events)) => {
                    let live = Arc::new(Live {
                        socket,
                        store: self.store.clone(),
                    });
                    *self.commands.socket.write().await = Some(live.clone() as Arc<dyn WhatsApp>);
                    self.process(live, events).await
                }
                Err(err) => {
                    tracing::error!(%err, "WhatsApp connection failed");
                    None
                }
            };
            if !self.after_connection(closed).await {
                return;
            }
        }
    }

    /// Whether the store holds a linked device.
    fn linked(&self) -> bool {
        self.store
            .load_credentials()
            .is_ok_and(|credentials| lifecycle::linked(&credentials))
    }

    /// After a connection ended with `closed` (see [`Self::handle_events`]):
    /// publish the close, then wait to reconnect, or relink. Returns whether
    /// to connect again. Public for tests.
    pub async fn after_connection(&self, closed: Option<(u16, String)>) -> bool {
        let code = closed.as_ref().map(|(code, _)| *code);
        let close = lifecycle::Close {
            code,
            message: closed.as_ref().map(|(_, message)| message.as_str()),
        };
        let relink_mode = self.settings.relink_on_logout;
        let linked = self.linked();
        let lifecycle = &self.commands.lifecycle;
        let pairing = if relink_mode && !linked {
            Some(lifecycle.pairing_close(self.settings.relink_window))
        } else {
            lifecycle.end_window();
            None
        };
        // A `relink` that came during the connection restarted the window.
        lifecycle.clear_resume();
        let next = lifecycle::after_close(
            close,
            lifecycle::Context {
                relink_on_logout: relink_mode,
                linked,
                pairing,
                policy: self.settings.reconnect_policy,
                attempt: lifecycle.attempt(),
                jitter: Duration::from_millis(rand::random_range(0..250)),
            },
        );
        lifecycle.record(matches!(next, Next::Reconnect(_)));
        let should_reconnect = matches!(next, Next::Reconnect(_) | Next::Relink);
        telemetry::connection_state("closed");
        match next {
            Next::Reconnect(_) => {
                let code = code.map_or_else(|| "none".to_owned(), |c| c.to_string());
                metrics::counter!("baileys_reconnects_total", "code" => code).increment(1);
            }
            Next::LoggedOut | Next::Relink => {
                metrics::counter!("baileys_logged_out_total").increment(1);
            }
            Next::PausePairing | Next::Stop => {}
        }
        tracing::error!(status_code = ?code, should_reconnect, "Connection closed");
        let mut payload = json!({"status":"disconnected"});
        if let Some((code, message)) = &closed {
            // `lastDisconnect.error.message`, upstream's Boom message.
            payload["error"] = json!(message);
            payload["code"] = json!(code);
        }
        self.commands
            .output
            .send(&json!({"type":"connection","payload":payload}))
            .await;
        if *self.shutdown.borrow() {
            tracing::info!("Shut down after publishing the queued events");
            return false;
        }
        match next {
            Next::LoggedOut => {
                tracing::error!("Connection closed. You are logged out.");
                false
            }
            Next::Relink => self.relink(closed.as_ref()).await,
            Next::PausePairing => self.pause_pairing().await,
            Next::Stop => {
                tracing::error!(
                    status_code = ?code,
                    "Connection closed with a code reconnecting can't fix (RECONNECT_POLICY=upstream); not reconnecting"
                );
                false
            }
            Next::Reconnect(delay) => {
                if delay.subsec_nanos() == 0 {
                    tracing::info!("Reconnecting in {} seconds...", delay.as_secs());
                } else {
                    tracing::info!("Reconnecting in {:.3} seconds...", delay.as_secs_f64());
                }
                if !relink_mode {
                    tokio::time::sleep(delay).await;
                    return true;
                }
                // Relink mode waits up to 10 minutes: a `relink` command
                // connects at once, and a shutdown doesn't wait.
                let mut shutdown = self.shutdown.clone();
                tokio::select! {
                    () = tokio::time::sleep(delay) => true,
                    () = lifecycle.relink_requested() => true,
                    Ok(()) = shutdown.changed() => false,
                }
            }
        }
    }

    /// Rust-only (`RELINK_ON_LOGOUT`): the pairing window passed with no
    /// device linked. Publish `pairing_paused` and wait for a `relink`
    /// command; returns `false` on shutdown.
    async fn pause_pairing(&self) -> bool {
        tracing::warn!(
            window = ?self.settings.relink_window,
            "No device was linked in time; pairing is paused until a relink command"
        );
        self.commands
            .output
            .send(&json!({"type":"connection","payload":{"status":"pairing_paused"}}))
            .await;
        let mut shutdown = self.shutdown.clone();
        tokio::select! {
            () = self.commands.lifecycle.resumed() => true,
            Ok(()) = shutdown.changed() => false,
        }
    }

    /// Rust-only (`RELINK_ON_LOGOUT`): the server logged the device out.
    /// Publish `logged_out`, forget the pairing (backing up the old database
    /// beside it) and allow a new pairing code, so the next connection links
    /// a new device. Returns `false`, as a logout without relinking, when the
    /// store could not be reset.
    async fn relink(&self, closed: Option<&(u16, String)>) -> bool {
        // The closed connection's socket goes before the store is reset; it
        // is put back if the reset fails, as after a logout without relinking.
        let old = self.commands.socket.write().await.take();
        let backup = self.backup_path();
        if let Err(error) = self.store.forget_pairing(backup.as_deref()) {
            *self.commands.socket.write().await = old;
            tracing::error!(
                ?error,
                "Could not reset the session after the logout; not relinking. You are logged out."
            );
            return false;
        }
        drop(old);
        metrics::counter!("baileys_relinks_total").increment(1);
        let mut payload = json!({"status":"logged_out"});
        if let Some((code, message)) = closed {
            payload["error"] = json!(message);
            payload["code"] = json!(code);
        }
        self.commands
            .output
            .send(&json!({"type":"connection","payload":payload}))
            .await;
        self.commands.lifecycle.set_unlinked(true);
        self.commands.lifecycle.start_window();
        self.pairing_code_sent.store(false, Ordering::Relaxed);
        tracing::warn!(
            backup = ?backup,
            "Logged out by WhatsApp: the session was reset; link a new device with the QR code or pairing code"
        );
        true
    }

    /// Where `relink` keeps the old database: one file beside it, replaced
    /// by every relink. None for an in-memory session.
    fn backup_path(&self) -> Option<std::path::PathBuf> {
        match &self.settings.session_db {
            SessionDb::File(path) => {
                let mut backup = path.clone().into_os_string();
                backup.push(".logged-out.bak");
                Some(backup.into())
            }
            SessionDb::Memory => None,
        }
    }

    /// Returns the close code and message, or `None` if the event stream
    /// ended without one.
    async fn process(
        &self,
        live: Arc<Live>,
        events: broadcast::Receiver<Event>,
    ) -> Option<(u16, String)> {
        let closer = live.clone();
        let close = move || -> futures_util::future::BoxFuture<'static, ()> {
            let live = closer.clone();
            Box::pin(async move {
                if let Err(error) = live.socket.close().await {
                    tracing::warn!(%error, "closing the connection failed");
                }
            })
        };
        self.handle_events(live.as_ref(), events, &close).await
    }

    /// Forward one connection's events until it closes. `close` ends the
    /// connection when a shutdown is requested; the events already queued are
    /// still published, because the Closed event comes after every event
    /// emitted before it. Returns the close code and message, or `None` if the
    /// event stream ended without one. Public for tests.
    pub async fn handle_events(
        &self,
        whatsapp: &dyn WhatsApp,
        events: broadcast::Receiver<Event>,
        close: &(dyn Fn() -> futures_util::future::BoxFuture<'static, ()> + Send + Sync),
    ) -> Option<(u16, String)> {
        // Events still queued when the previous connection closed were dropped.
        metrics::gauge!("baileys_event_queue_depth").set(0.0);
        let (inject, mut queue) = queue_with_sender(events);
        *self.commands.inject.lock().expect("event injector") = Some(inject.downgrade());
        drop(inject);
        // One pairing code per connection: every request is a new link
        // attempt, which replaces the previous code, and WhatsApp limits how
        // many a number may make. QR refreshes come every 20 seconds. Across
        // connections, `pairing_code_sent` keeps it to one code per process.
        let mut pairing_requested = false;
        let mut shutdown = self.shutdown.clone();
        let mut closing = *shutdown.borrow();
        if closing {
            close().await;
        }
        loop {
            let event = tokio::select! {
                event = queue.recv() => match event {
                    Some(event) => event,
                    None => break,
                },
                Ok(()) = shutdown.changed(), if !closing => {
                    closing = true;
                    tracing::info!("Shutting down: closing the connection and publishing queued events");
                    close().await;
                    continue;
                }
            };
            metrics::gauge!("baileys_event_queue_depth").decrement(1.0);
            match &event {
                Event::Qr(qr) => {
                    metrics::counter!("baileys_qr_codes_total").increment(1);
                    self.commands
                        .output
                        .send(&json!({"type":"qr","payload":{"qr":qr}}))
                        .await;
                    // Rust-only: a `relink` command allows one more code.
                    if self.commands.lifecycle.take_fresh_code() {
                        self.pairing_code_sent.store(false, Ordering::Relaxed);
                        pairing_requested = false;
                    }
                    if !pairing_requested {
                        pairing_requested = self.pairing_code(whatsapp).await;
                    }
                }
                Event::Connection(ConnectionState::Closed { code, message, .. }) => {
                    return Some((*code, message.clone()));
                }
                Event::Connection(ConnectionState::Open) => {
                    tracing::info!("WhatsApp connection opened");
                    telemetry::connection_state("open");
                    self.commands.lifecycle.set_unlinked(false);
                    self.commands.lifecycle.opened();
                    self.commands
                        .output
                        .send(&json!({"type":"connection","payload":{"status":"connected"}}))
                        .await;
                }
                Event::CredentialsUpdated => tracing::debug!("creds saved"),
                _ => {}
            }
            self.forward(whatsapp, &event).await;
        }
        None
    }

    /// Request a pairing code when configured and unregistered; returns
    /// whether it did.
    async fn pairing_code(&self, whatsapp: &dyn WhatsApp) -> bool {
        if !self.settings.use_pairing_code {
            return false;
        }
        let registered = self
            .store
            .load_credentials()
            .map(|c| c.registered)
            .unwrap_or(false);
        if registered {
            return false;
        }
        // An unlinked session registers again on every reconnect, every few
        // minutes when nobody enters the code, so a new code each time would
        // run into WhatsApp's limit on link attempts.
        if self.pairing_code_sent.load(Ordering::Relaxed) {
            tracing::warn!(
                "A pairing code was already requested; scan the QR code instead, or restart the connector to request a new one"
            );
            return true;
        }
        tracing::info!("Requesting pairing code...");
        metrics::counter!("baileys_pairing_code_requests_total").increment(1);
        let Some(phone) = &self.settings.phone_number else {
            return true;
        };
        // Set before the answer: a refused request counts towards WhatsApp's
        // limit too, so it must not be repeated on the next connection.
        self.pairing_code_sent.store(true, Ordering::Relaxed);
        match whatsapp.request_pairing_code(phone).await {
            Ok(code) => {
                tracing::info!(code, "Pairing code generated");
                self.commands
                    .output
                    .send(
                        &json!({"type":"pairing_code","payload":{"code":code,"phoneNumber":phone}}),
                    )
                    .await;
            }
            Err(err) => tracing::error!(
                %err,
                "Failed to get pairing code; scan the QR code instead, or restart the connector to request a new one"
            ),
        }
        true
    }

    /// Forward the event's upstream entries, except connection and
    /// credential updates, which are handled above.
    pub async fn forward(&self, whatsapp: &dyn WhatsApp, event: &Event) {
        // Durable inbox: kept messages go only once the queue has their
        // `messages.upsert`. Any other way out of here keeps them, to be
        // published again after the next restart.
        let mut held = match event {
            Event::MessagesUpserted(upsert) | Event::MessagesReplayed(upsert) => {
                Some(upsert.receipt.hold())
            }
            _ => None,
        };
        let entries = match event.upstream() {
            Ok(entries) => entries,
            Err(err) => {
                tracing::error!(%err, ?event, "event conversion failed");
                return;
            }
        };
        // One `lid-mapping.update` per pair, as upstream emits them, but sent
        // ten to a request: a large group's first fetch has one per member.
        if matches!(event, Event::LidMappingsSaved(_)) {
            let bodies: Vec<Value> = entries
                .into_iter()
                .map(|(name, data)| event_body(name, Map::new(), data))
                .collect();
            self.commands.output.send_batch(&bodies).await;
            return;
        }
        for (name, mut data) in entries {
            if name == "connection.update" || name == "creds.update" {
                continue;
            }
            // Not upstream: this event exists to carry its key to the consumer.
            if name != "scheduled-message.key" {
                output::strip_key_material(&mut data);
            }
            let mut meta = Map::new();
            if name == "chats.update"
                && let Some(chats) = data.as_array()
            {
                for chat in chats {
                    self.commands.ephemeral.update_from_chat(chat);
                }
            }
            if name == "messages.upsert" {
                let upsert = match event {
                    Event::MessagesUpserted(upsert) | Event::MessagesReplayed(upsert) => {
                        Some(upsert)
                    }
                    _ => None,
                };
                let typed = upsert.map_or(&[][..], |u| u.messages.as_slice());
                let mut messages_meta = vec![];
                let count = data["messages"].as_array().map_or(0, Vec::len);
                for i in 0..count {
                    let mut has_media = false;
                    if let Some(message) = typed.get(i) {
                        if let Some(found) =
                            media::extract(whatsapp, self.storage.as_ref(), message).await
                        {
                            // Upstream, only received envelopes are plain
                            // objects; own sends and notifications are
                            // protobufjs WebMessageInfo objects, whose JSON
                            // drops the `_media` the TypeScript connector sets
                            // on them, though it downloads the media.
                            if upsert
                                .and_then(|u| u.metadata_for(i))
                                .is_some_and(|m| !m.protobuf)
                            {
                                data["messages"][i]["_media"] = found;
                            }
                            has_media = true;
                        }
                        self.missing.observe(message);
                        record_message(message, upsert);
                        self.commands.ephemeral.update_from_message(message);
                        self.commands
                            .polls
                            .learn(message, &data["messages"][i]["key"]);
                    }
                    let message = &data["messages"][i];
                    let mut entry = Map::new();
                    let mut set = |field: &str, value: Option<&Value>| {
                        if let Some(value) = value {
                            entry.insert(field.into(), value.clone());
                        }
                    };
                    set("message_id", message.pointer("/key/id"));
                    set("from", message.pointer("/key/remoteJid"));
                    set(
                        "direction",
                        Some(&json!(if js::truthy(message.pointer("/key/fromMe")) {
                            "outgoing"
                        } else {
                            "incoming"
                        })),
                    );
                    set("has_media", Some(&json!(has_media)));
                    let timestamp = message.get("messageTimestamp").map(raw_timestamp);
                    set("timestamp", timestamp.as_ref());
                    messages_meta.push(Value::Object(entry));
                }
                tracing::debug!(count = messages_meta.len(), "messages.upsert");
                meta.insert("messages".into(), json!(messages_meta));
                meta.insert("type".into(), data["type"].clone());
            }
            if name == "messages.update" {
                let updates: Vec<Value> = data
                    .as_array()
                    .map(|entries| {
                        entries
                            .iter()
                            .map(|u| {
                                let mut update = Map::new();
                                if let Some(id) = u.pointer("/key/id") {
                                    update.insert("message_id".into(), id.clone());
                                }
                                if u.pointer("/update/messageStubParameters/0")
                                    .and_then(Value::as_str)
                                    == Some(baileys_rs::messages::incoming::NO_MESSAGE)
                                    && u.pointer("/update/messageStubParameters/1").is_some()
                                {
                                    metrics::counter!("baileys_placeholder_resends_total", "result" => "requested").increment(1);
                                }
                                if let Some(status) = u.pointer("/update/status") {
                                    update.insert("status".into(), status.clone());
                                }
                                Value::Object(update)
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                meta.insert("updates".into(), json!(updates));
            }
            if name == "presence.update" {
                meta.insert("presence".into(), data.clone());
            }
            let sent = self
                .commands
                .output
                .send(&event_body(name, meta, data))
                .await;
            if sent
                && name == "messages.upsert"
                && let Some(held) = held.take()
            {
                held.confirm();
            }
        }
    }
}

/// The queue message of one upstream event entry, as index.ts builds it.
fn event_body(name: &str, meta: Map<String, Value>, data: Value) -> Value {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let random = js::string(&json!(rand::random::<f64>()));
    json!({
        "id": format!("{name}-{now}-{random}"),
        "type": "baileys_event",
        "event": name,
        "meta": meta,
        "payload": data,
    })
}

/// Count an upserted message; a new incoming one also sets the time of the
/// last message received, and the phone's answer to a resend counts as one.
fn record_message(message: &baileys_rs::proto::WebMessageInfo, upsert: Option<&own::Upsert>) {
    let incoming = message.key.as_ref().and_then(|k| k.from_me) != Some(true);
    let direction = if incoming { "in" } else { "out" };
    metrics::counter!(
        "baileys_messages_total",
        "direction" => direction,
        "type" => telemetry::message_type(message)
    )
    .increment(1);
    let Some(upsert) = upsert else {
        return;
    };
    if upsert.request_id.is_some() {
        metrics::counter!("baileys_placeholder_resends_total", "result" => "answered").increment(1);
    }
    if incoming && upsert.kind == own::UpsertKind::Notify {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64());
        metrics::gauge!("baileys_last_message_received_timestamp_seconds").set(now);
    }
}

/// `messageTimestamp` as index.ts copies it into `meta`: the raw value, not
/// its toJSON form. A protobufjs message (the payload wrote the uint64 as a
/// string) holds a Long, which JSON.stringify writes as {low, high, unsigned}.
fn raw_timestamp(value: &Value) -> Value {
    match value.as_str().and_then(|s| s.parse::<u64>().ok()) {
        Some(v) => {
            json!({"low": v as u32 as i32, "high": (v >> 32) as u32 as i32, "unsigned": true})
        }
        None => value.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::raw_timestamp;
    use serde_json::json;

    #[test]
    fn meta_timestamps_are_the_raw_values_index_ts_copies() {
        assert_eq!(raw_timestamp(&json!(1792589730)), json!(1792589730));
        assert_eq!(
            raw_timestamp(&json!("1792589697")),
            json!({"low": 1792589697, "high": 0, "unsigned": true})
        );
        // Long.js keeps both halves as signed 32-bit integers.
        assert_eq!(
            raw_timestamp(&json!("4294967295")),
            json!({"low": -1, "high": 0, "unsigned": true})
        );
        assert_eq!(raw_timestamp(&json!(null)), json!(null));
    }
}
