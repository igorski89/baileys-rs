//! Upstream master #3604 (`Utils/pending-history.ts`): the notification of
//! every wanted history chunk is kept in the credentials until the caller
//! got the chunk and the phone got its `hist_sync` receipt. A chunk left
//! unfinished by a connection end or a restart is processed again after the
//! next login, once the catch-up ended, at most `MAX_STARTS` times.
//!
//! Rust-only: the durable inbox also keeps the notification's own message.
//! Its replay publishes that message again but never processes a chunk the
//! credentials keep or recorded (see `inbox.rs`), so a chunk is processed
//! by one of the two only.
use super::{Command, ConnectionState, Error, Inner, Socket};
use crate::{auth, history, jid, messages, proto};
use prost::Message as _;
use std::sync::Arc;
use tokio::sync::oneshot;

/// A change of the kept chunks (upstream's `PendingHistory.update`).
#[derive(Debug)]
pub(crate) enum Update {
    /// Keep the entry of a chunk, replacing an older one of the same id.
    Put(auth::PendingHistoryMessage),
    /// Remove the entry of a chunk.
    Remove(String),
    /// A chunk was finished: its entry goes when the phone got the receipt,
    /// and a conversation chunk is recorded as processed.
    Finish {
        id: String,
        remove: bool,
        processed: Option<auth::MinimalMessage>,
    },
    /// A logout: nothing is kept.
    Clear,
}
impl Update {
    /// Apply it; whether the credentials changed.
    pub(crate) fn apply(self, credentials: &mut auth::Credentials) -> bool {
        let (id, entry, processed) = match self {
            Self::Clear => {
                return match &mut credentials.pending_history_messages {
                    Some(list) if !list.is_empty() => {
                        list.clear();
                        true
                    }
                    _ => false,
                };
            }
            Self::Put(entry) => (entry.id().unwrap_or_default().to_owned(), Some(entry), None),
            Self::Remove(id) => (id, None, None),
            Self::Finish {
                id,
                remove,
                processed,
            } => {
                if !remove {
                    let Some(processed) = processed else {
                        return false;
                    };
                    credentials.processed_history_messages.push(processed);
                    return true;
                }
                (id, None, processed)
            }
        };
        let old = credentials
            .pending_history_messages
            .as_deref()
            .unwrap_or_default();
        let mut list: Vec<_> = old
            .iter()
            .filter(|other| other.id() != Some(id.as_str()))
            .cloned()
            .collect();
        let removed = list.len() != old.len();
        let changed = entry.is_some() || removed;
        if let Some(entry) = entry {
            list.push(entry);
        }
        if changed {
            credentials.pending_history_messages = Some(list);
        }
        if let Some(processed) = processed {
            credentials.processed_history_messages.push(processed);
            return true;
        }
        changed
    }
}

/// A history chunk whose publish is running on this socket (upstream's
/// `HistoryChunk`).
#[derive(Debug, Clone)]
pub(crate) struct Chunk {
    /// An earlier login started it: the caller has its notification, so no
    /// `messages.upsert` comes again.
    pub resumed: bool,
    /// Whether the caller wants it processed, asked once before the receipt.
    pub wanted: bool,
    /// Rust-only: a durable-inbox replay of a notification the credentials
    /// keep or recorded publishes the message without processing it.
    pub publish_only: bool,
    /// The history session it was started in.
    pub generation: u64,
    /// Set once its event went out: whether it was a conversation sync.
    pub reported: Option<bool>,
}

/// The kept entry of a notification; `None` when it is too large to keep.
fn entry(
    key: &proto::MessageKey,
    timestamp: Option<u64>,
    notification: &proto::message::HistorySyncNotification,
    starts: u32,
) -> Option<auth::PendingHistoryMessage> {
    let bytes = notification.encode_to_vec();
    (bytes.len() <= history::MAX_KEPT_NOTIFICATION_BYTES).then(|| auth::PendingHistoryMessage {
        key: Some(proto::MessageKey {
            remote_jid: key.remote_jid.as_deref().map(jid::normalized_user),
            from_me: Some(true),
            id: key.id.clone(),
            ..Default::default()
        }),
        message_timestamp: timestamp,
        notification: bytes,
        starts,
    })
}

impl Socket {
    fn history_generation(&self) -> u64 {
        self.inner.store.history_session().generation
    }
    /// Upstream's `isActive`: no logout ended the session the chunk started in.
    pub(super) fn history_active(&self, generation: u64) -> bool {
        self.history_generation() == generation
    }
    /// The chunk of a message whose publish is running, if it is one.
    pub(super) fn history_chunk(&self, message: &proto::WebMessageInfo) -> Option<Chunk> {
        let id = message.key.as_ref()?.id.as_deref()?;
        self.inner.history_chunks.lock().ok()?.get(id).cloned()
    }
    /// Upstream's `assertActive`: a chunk stops at its next step after a
    /// logout.
    pub(super) fn assert_history_active(&self, chunk: Option<&Chunk>) -> Result<(), Error> {
        match chunk {
            Some(chunk) if !self.history_active(chunk.generation) => Err(Error::Closed(401)),
            _ => Ok(()),
        }
    }
    /// Upstream's `onReported`: the chunk's event went out. `chunk` is the
    /// one the processing started with, so a publish that already ended (a
    /// first sync whose app state failed) still finishes it.
    pub(super) fn history_reported(
        &self,
        message: &proto::WebMessageInfo,
        chunk: Option<&Chunk>,
        conversation: bool,
    ) {
        let Some(chunk) = chunk else { return };
        if let Some(id) = message.key.as_ref().and_then(|k| k.id.as_deref())
            && let Ok(mut chunks) = self.inner.history_chunks.lock()
            && let Some(current) = chunks.get_mut(id)
        {
            current.reported = Some(conversation);
        }
        let generation = chunk.generation;
        {
            let mut session = self.inner.store.history_session();
            if session.generation == generation {
                session.reported |= conversation;
            }
        }
        // In the background, as nothing else depends on it.
        let socket = self.clone();
        let Some(key) = message.key.clone() else {
            return;
        };
        let timestamp = message.message_timestamp;
        super::supervisor::detach("history finish", async move {
            socket.when_events_sent().await;
            socket
                .finish_history(key, timestamp, generation, conversation)
                .await;
        });
    }
    /// Upstream's `whenEventSent`: until the buffer let the chunk's event go
    /// (it does within 30 seconds of starting).
    async fn when_events_sent(&self) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(35);
        while self.inner.events.holds_history() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    /// Whether a conversation chunk was reported in this session, for
    /// `isLatest` (upstream's `hasReported`).
    pub(super) fn history_has_reported(&self) -> bool {
        self.inner.store.history_session().reported
    }
    async fn update_pending_history(&self, update: Update) -> Result<(), Error> {
        let (reply, response) = oneshot::channel();
        self.inner
            .commands
            .send(Command::PendingHistory { update, reply })
            .await
            .map_err(|_| Error::Closed(428))?;
        response.await.map_err(|_| Error::Closed(428))?
    }
    /// Upstream's `PendingHistory.receive`, before the delivery receipt
    /// (after it the server doesn't send the notification again): asks the
    /// caller about a history notification of ours and keeps a wanted one.
    /// `None` for any other message.
    pub(super) async fn receive_history(&self, envelope: &messages::Envelope) -> Option<bool> {
        let message = &envelope.message;
        let key = message.key.as_ref()?;
        if key.from_me != Some(true) {
            return None;
        }
        let notification = history::notification(message.message.as_ref())?;
        if !self.inner.history_policy.should_process(&notification) {
            return Some(false);
        }
        let id = key.id.clone()?;
        if self.inner.store.history_session().open.contains(&id) {
            return Some(true);
        }
        let credentials = super::load_credentials(self.inner.store.clone())
            .await
            .ok()?;
        let starts = credentials
            .pending_history_messages
            .iter()
            .flatten()
            .find(|entry| entry.id() == Some(id.as_str()))
            .map_or(0, |entry| entry.starts)
            + 1;
        if let Some(entry) = entry(key, message.message_timestamp, &notification, starts)
            && let Err(error) = self.update_pending_history(Update::Put(entry)).await
        {
            tracing::warn!(?error, msg_id = id, "could not keep a history notification");
        }
        Some(true)
    }
    /// Mark a chunk the caller doesn't want, while its publish runs; the id.
    pub(super) fn unwanted_history(&self, message: &proto::WebMessageInfo) -> Option<String> {
        let id = message.key.as_ref()?.id.clone()?;
        self.inner.history_chunks.lock().ok()?.insert(
            id.clone(),
            Chunk {
                resumed: false,
                wanted: false,
                publish_only: false,
                generation: self.history_generation(),
                reported: None,
            },
        );
        Some(id)
    }
    /// Upstream's `PendingHistory.process`: publish a wanted chunk and finish
    /// it once its event went out. `deliver` publishes it (`Ok(false)`: a
    /// redelivered copy).
    pub(super) async fn process_history<F>(
        &self,
        message: &proto::WebMessageInfo,
        resumed: bool,
        deliver: F,
    ) -> Result<(), Error>
    where
        F: std::future::Future<Output = Result<bool, Error>>,
    {
        let Some(key) = message.key.clone() else {
            return deliver.await.map(|_| ());
        };
        let Some(id) = key.id.clone() else {
            return deliver.await.map(|_| ());
        };
        let (generation, was_open) = {
            let mut session = self.inner.store.history_session();
            let was_open = !session.open.insert(id.clone());
            (session.generation, was_open)
        };
        if let Ok(mut chunks) = self.inner.history_chunks.lock() {
            chunks.insert(
                id.clone(),
                Chunk {
                    resumed,
                    wanted: true,
                    publish_only: false,
                    generation,
                    reported: None,
                },
            );
        }
        let result = deliver.await;
        let reported = self
            .inner
            .history_chunks
            .lock()
            .ok()
            .and_then(|mut chunks| chunks.remove(&id))
            .and_then(|chunk| chunk.reported);
        let timestamp = message.message_timestamp;
        match (&result, reported) {
            // Reported: `history_reported` finishes it.
            (_, Some(_)) => (),
            // Upstream's `onDuplicate`: the first copy finishes it, or did
            // so already and the phone missed the receipt.
            (Ok(false), _) if !was_open => {
                self.finish_history(key, timestamp, generation, false).await;
            }
            // Upstream's `onFailed`: the next login starts it again.
            (Err(_), None) | (Ok(true), None) if !was_open => {
                self.inner.store.history_session().open.remove(&id);
            }
            _ => (),
        }
        result.map(|_| ())
    }
    /// Upstream's `PendingHistory.finish`: once the caller has the chunk's
    /// event, the phone gets the receipt; with it the entry goes. A
    /// conversation chunk is recorded as processed either way.
    async fn finish_history(
        &self,
        key: proto::MessageKey,
        timestamp: Option<u64>,
        generation: u64,
        conversation: bool,
    ) {
        if !self.history_active(generation) {
            return;
        }
        let Some(id) = key.id.clone() else { return };
        let logged_in = matches!(self.state(), ConnectionState::Open);
        let confirmed = logged_in && {
            let chat = jid::normalized_user(key.remote_jid.as_deref().unwrap_or_default());
            match self
                .send_receipt(
                    &chat,
                    None,
                    std::slice::from_ref(&id),
                    Some(crate::receipts::Type::HistorySync),
                )
                .await
            {
                Ok(()) => true,
                Err(error) => {
                    tracing::error!(?error, msg_id = id, "failed to send history sync receipt");
                    false
                }
            }
        };
        if !self.history_active(generation) {
            return;
        }
        self.inner.store.history_session().open.remove(&id);
        let processed = conversation.then_some(auth::MinimalMessage {
            key: Some(key),
            message_timestamp: timestamp,
        });
        // Without a receipt the entry stays, and the next login sends it.
        let update = Update::Finish {
            id: id.clone(),
            remove: confirmed,
            processed,
        };
        if let Err(error) = self.update_pending_history(update).await {
            tracing::warn!(?error, msg_id = id, "could not finish a history chunk");
            // The connection ended meanwhile: the next login records it
            // and sends the receipt, without processing it again.
            if conversation && self.history_active(generation) {
                self.inner.store.history_session().unrecorded.insert(id);
            }
        }
    }
    /// Upstream's `PendingHistory.resume`: after a login and the end of the
    /// catch-up, the kept chunks one at a time.
    async fn resume_history(&self) {
        let credentials = match super::load_credentials(self.inner.store.clone()).await {
            Ok(credentials) => credentials,
            Err(error) => {
                tracing::warn!(?error, "could not read the kept history chunks");
                return;
            }
        };
        let entries = credentials
            .pending_history_messages
            .clone()
            .unwrap_or_default();
        if entries.is_empty() {
            return;
        }
        let generation = self.history_generation();
        let me = credentials.me.as_ref();
        let own = |chat: &str| {
            let chat = jid::normalized_user(chat);
            me.is_some_and(|me| {
                chat == jid::normalized_user(&me.id)
                    || me
                        .lid
                        .as_deref()
                        .is_some_and(|lid| chat == jid::normalized_user(lid))
            })
        };
        for entry in entries {
            if !self.history_active(generation) || !matches!(self.state(), ConnectionState::Open) {
                return;
            }
            let Some(id) = entry.id().map(str::to_owned) else {
                continue;
            };
            let _serial = self.inner.message_lock.lock().await;
            // Finished or started again meanwhile.
            let current = match super::load_credentials(self.inner.store.clone()).await {
                Ok(current) => current,
                Err(_) => return,
            };
            if self.inner.store.history_session().open.contains(&id)
                || !current
                    .pending_history_messages
                    .iter()
                    .flatten()
                    .any(|other| *other == entry)
            {
                continue;
            }
            let key = entry.key.clone().unwrap_or_default();
            let dropped = |reason: &str| {
                tracing::warn!(msg_id = id, reason, "dropped a history notification");
            };
            if !own(key.remote_jid.as_deref().unwrap_or_default()) {
                dropped("it belongs to another account");
                let _ = self.update_pending_history(Update::Remove(id)).await;
                continue;
            }
            // Finished after the last connection ended: its record and
            // receipt are missing.
            if self.inner.store.history_session().unrecorded.remove(&id) {
                self.finish_history(key, entry.message_timestamp, generation, true)
                    .await;
                continue;
            }
            // Only the receipt for the phone is missing.
            if current
                .processed_history_messages
                .iter()
                .any(|other| other.key.as_ref().and_then(|k| k.id.as_deref()) == Some(id.as_str()))
            {
                self.finish_history(key, entry.message_timestamp, generation, false)
                    .await;
                continue;
            }
            if entry.starts >= history::MAX_STARTS {
                dropped("it was started too often");
                let _ = self.update_pending_history(Update::Remove(id)).await;
                continue;
            }
            let notification = match proto::message::HistorySyncNotification::decode(
                entry.notification.as_slice(),
            ) {
                Ok(notification) => notification,
                Err(_) => {
                    dropped("its notification is unreadable");
                    let _ = self.update_pending_history(Update::Remove(id)).await;
                    continue;
                }
            };
            let mut again = entry.clone();
            again.starts += 1;
            if let Err(error) = self.update_pending_history(Update::Put(again)).await {
                tracing::warn!(?error, msg_id = id, "could not count a history chunk start");
                return;
            }
            use proto::message::protocol_message::Type;
            let message = proto::WebMessageInfo {
                key: Some(key),
                message_timestamp: entry.message_timestamp,
                message: Some(proto::Message {
                    protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                        r#type: Some(Type::HistorySyncNotification as i32),
                        history_sync_notification: Some(notification),
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let socket = self.clone();
            let published = message.clone();
            let result = self
                .process_history(&message, true, async move {
                    socket
                        .publish_inbound_as(
                            &published,
                            None,
                            messages::own::UpsertKind::Append,
                            Default::default(),
                        )
                        .await
                })
                .await;
            if let Err(error) = result {
                tracing::error!(
                    ?error,
                    msg_id = id,
                    "failed to process a history chunk again"
                );
            }
        }
    }
}

/// Resume the kept chunks once this connection is open and caught up
/// (upstream's `onLogin` and `onCaughtUp`).
pub(super) fn spawn_resume(inner: &Arc<Inner>) {
    let weak = Arc::downgrade(inner);
    let mut state = inner.state.clone();
    let mut caught_up = inner.events.caught_up();
    caught_up.mark_unchanged();
    let commands = super::supervisor::commands(inner);
    super::supervisor::spawn(commands, "history resume", async move {
        loop {
            match state.borrow().clone() {
                ConnectionState::Closed { .. } => return,
                ConnectionState::Open => break,
                ConnectionState::Connecting => (),
            }
            if state.changed().await.is_err() {
                return;
            }
        }
        loop {
            tokio::select! {
                changed = caught_up.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    break;
                }
                changed = state.changed() => {
                    if changed.is_err()
                        || !matches!(*state.borrow(), ConnectionState::Open)
                    {
                        return;
                    }
                }
            }
        }
        let Some(inner) = weak.upgrade() else { return };
        Box::pin((Socket { inner }).resume_history()).await;
    });
}
